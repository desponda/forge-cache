//! Check the bounded JSONL protocol emitted by the pod traffic fixture.

use super::{Result, check, json};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::io::{BufRead, BufReader, Read, Write};

// Up to eleven rows per round: reconnect, two seed reads, recovery,
// pending readback (two), write (three), immediate readback (two).
// Allow four startup rows, a stop, three audit setup rows, one per
// acknowledgement batch, and the final summary.
const MAX_RECORDS: u64 = 4 + MAX_ROUNDS * 11 + 1 + 3 + MAX_WRITES.div_ceil(BATCH as u64) + 1;
const MAX_LINE: usize = 8192;
const MAX_WRITES: u64 = 128;
const MAX_ROUNDS: u64 = 180;
const OBJECT_BYTES: usize = 128 << 10;
const BATCH: usize = 16;
const TRAFFIC_OPS: [&str; 4] = ["connect", "seed_read", "write", "readback"];
const OUTCOME_BUCKETS: [&str; 3] = ["ok", "late", "failed"];

pub(super) fn ledger(
    mode: &str,
    first: u64,
    fence: u64,
    input: impl Read,
    mut output: impl Write,
) -> Result<()> {
    check(
        matches!(mode, "witness" | "final"),
        "unknown traffic ledger mode",
    )?;
    check(matches!(first, 1024 | 2048), "invalid first traffic index")?;
    check(fence <= MAX_RECORDS, "traffic fence exceeds record limit")?;

    let mut input = BufReader::new(input);
    let mut state = Ledger::default();
    let mut line = Vec::with_capacity(MAX_LINE + 2);
    for row in 1..=MAX_RECORDS + 1 {
        line.clear();
        // Limit each read before extending the buffer, even without a newline.
        if (&mut input)
            .take((MAX_LINE + 2) as u64)
            .read_until(b'\n', &mut line)?
            == 0
        {
            break;
        }
        check(
            row <= MAX_RECORDS,
            "traffic ledger exceeds the bounded producer schedule",
        )?;
        let record = line
            .strip_suffix(b"\n")
            .ok_or("incomplete traffic record")?;
        check(
            record.len() <= MAX_LINE && !record.contains(&b'\\'),
            "invalid traffic record envelope",
        )?;
        let parsed = json::parse(std::str::from_utf8(record)?)
            .and_then(|value| state.record(&value, first, row, fence));
        parsed.map_err(|error| format!("invalid traffic ledger at row {row}: {error}"))?;
    }
    let witness = state
        .witness
        .ok_or("no fenced seed sweep, timely acknowledgement and matching readback")?;
    if mode == "witness" {
        writeln!(output, "{witness}")?;
    } else {
        check(
            state.summarized && state.next.is_none(),
            "missing successful final summary",
        )?;
        writeln!(
            output,
            "{},{},{},{}",
            state.begins,
            state.acknowledged.len(),
            state.fenced_acks,
            state.uncertain
        )?;
        for write in state.acknowledged {
            writeln!(output, "{},{}", write.index, write.digest)?;
        }
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Ok,
    Late,
    Deadline,
    Transport,
    Pressure,
}

impl Outcome {
    fn parse(value: &Value) -> Result<Self> {
        let label = string(value, "outcome")?;
        let code = field(value, "grpc_code")?;
        match (label, code.as_u64()) {
            ("ok", None) if code.is_null() => Ok(Self::Ok),
            ("late", None) if code.is_null() => Ok(Self::Late),
            ("deadline", Some(4)) => Ok(Self::Deadline),
            ("transport", Some(1 | 4 | 14)) => Ok(Self::Transport),
            ("pressure", Some(8)) => Ok(Self::Pressure),
            _ => Err("invalid attempt outcome or gRPC code".into()),
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Late => "late",
            Self::Deadline => "deadline",
            Self::Transport => "transport",
            Self::Pressure => "pressure",
        }
    }

    fn acknowledged(self) -> bool {
        matches!(self, Self::Ok | Self::Late)
    }

    fn is_outage(self) -> bool {
        matches!(self, Self::Deadline | Self::Transport)
    }

    fn bucket(self) -> usize {
        match self {
            Self::Ok => 0,
            Self::Late => 1,
            _ => 2,
        }
    }
}

struct WriteReceipt {
    index: u64,
    digest: String,
    fenced: bool,
}

struct Readback {
    index: u64,
    qualifies: bool,
}

enum Next {
    SeedStart,
    SeedTail,
    Write(WriteReceipt),
    Receipt(WriteReceipt, Outcome),
    ReadbackAttempt,
    Readback,
}

impl Next {
    fn label(&self) -> &'static str {
        match self {
            Self::SeedStart | Self::SeedTail | Self::Write(_) | Self::ReadbackAttempt => "attempt",
            Self::Receipt(_, outcome) if outcome.acknowledged() => "ack",
            Self::Receipt(..) => "unacknowledged",
            Self::Readback => "readback",
        }
    }
}

#[derive(Default)]
struct Ledger {
    timestamp: u64,
    startup_steps: usize,
    ready: bool,
    connected: bool,
    rounds: u64,
    seed_sweeps: u64,
    rpc_counts: [[u64; 3]; 4],
    begins: u64,
    uncertain: u64,
    fenced_acks: u64,
    acknowledged: Vec<WriteReceipt>,
    next: Option<Next>,
    pending_readback: Option<Readback>,
    readbacks: u64,
    seed_head: Option<u64>,
    seed_sweep: Option<u64>,
    outage: bool,
    outages: u64,
    recoveries: u64,
    witness: Option<u64>,
    stopped: bool,
    audit_steps: usize,
    summarized: bool,
}

impl Ledger {
    fn record(&mut self, value: &Value, first: u64, row: u64, fence: u64) -> Result<()> {
        check(
            string(value, "schema")? == "forge-pod-traffic-v1",
            "invalid traffic schema",
        )?;
        let timestamp = number(value, "t_us")?;
        check(
            timestamp >= self.timestamp && !self.summarized,
            "misordered traffic record",
        )?;
        self.timestamp = timestamp;
        let event = string(value, "event")?;
        if let Some(next) = &self.next {
            check(
                event == next.label(),
                format_args!("expected immediate {}", next.label()),
            )?;
        }
        check(
            !self.stopped || matches!(event, "attempt" | "summary"),
            "unexpected event after traffic stopped",
        )?;
        if self.outage && self.seed_sweep.is_some() {
            check(
                event == "read_recovered",
                "missing immediate recovery after the seed sweep",
            )?;
        }
        match event {
            "ready" => {
                check(
                    self.startup_steps == 3
                        && !self.ready
                        && number(value, "port")? == 19000
                        && number(value, "seed_objects")? == 32
                        && number(value, "first_write")? == first
                        && number(value, "max_writes")? == MAX_WRITES,
                    "wrong ready record or incomplete startup",
                )?;
                self.ready = true;
                self.connected = true;
            }
            "attempt" => self.attempt(value, row)?,
            "write_begin" => self.begin(value, first, fence)?,
            "ack" | "unacknowledged" => self.receipt(value)?,
            "readback" => self.readback(value)?,
            "read_recovered" => {
                check(
                    self.outage
                        && self.seed_sweep.is_some()
                        && number(value, "number")? == self.recoveries + 1,
                    "unexpected recovery or incorrect recovery number",
                )?;
                number(value, "outage_us")?;
                self.outage = false;
                self.recoveries += 1;
                self.expect_pending_readback();
            }
            "traffic_stopped" => {
                check(
                    self.ready && string(value, "reason")? == "marker",
                    "missing stop-marker boundary",
                )?;
                self.stopped = true;
            }
            "summary" => self.summary(value)?,
            _ => return Err("unknown traffic event".into()),
        }
        Ok(())
    }

    fn attempt(&mut self, value: &Value, row: u64) -> Result<()> {
        let op = string(value, "op")?;
        let index = field(value, "index")?;
        number(value, "latency_us")?;
        let outcome = Outcome::parse(value)?;
        match string(value, "phase")? {
            "startup" if !self.ready => {
                check(
                    outcome == Outcome::Ok
                        && match self.startup_steps {
                            0 => op == "connect" && index.is_null(),
                            1 => op == "seed_read" && index.as_u64() == Some(0),
                            2 => op == "seed_read" && index.as_u64() == Some(16),
                            _ => false,
                        },
                    "startup must connect and verify both seed batches",
                )?;
                self.startup_steps += 1;
            }
            "traffic" if self.ready && !self.stopped => {
                self.foreground_attempt(value, op, outcome, row)?
            }
            "audit" if self.stopped => self.audit_attempt(op, index, outcome)?,
            _ => return Err("unexpected attempt phase".into()),
        }
        Ok(())
    }

    fn foreground_attempt(
        &mut self,
        value: &Value,
        op: &str,
        outcome: Outcome,
        row: u64,
    ) -> Result<()> {
        check(
            outcome != Outcome::Late || op == "write",
            "unexpected late outcome",
        )?;
        let index = TRAFFIC_OPS
            .iter()
            .position(|name| *name == op)
            .ok_or("unknown foreground RPC")?;
        self.rpc_counts[index][outcome.bucket()] += 1;
        check(
            match self.next.as_ref() {
                Some(Next::SeedStart) => op == "seed_read" && number(value, "index")? == 0,
                Some(Next::SeedTail) => op == "seed_read" && number(value, "index")? == 16,
                Some(Next::Write(_)) => op == "write",
                Some(Next::ReadbackAttempt) => op == "readback",
                None => matches!(op, "connect" | "seed_read"),
                _ => false,
            },
            "unexpected foreground RPC for this round",
        )?;
        check(
            self.connected == (op != "connect"),
            "expected foreground reconnect before using the channel",
        )?;
        if outcome.is_outage() {
            if !self.outage {
                self.outages += 1;
            }
            self.outage = true;
            self.connected = false;
        }
        match op {
            "seed_read" => {
                let seed = number(value, "index")?;
                check(matches!(seed, 0 | 16), "unexpected seed index")?;
                if seed == 0 && self.next.is_none() {
                    self.start_round()?;
                }
                let head = self.seed_head.take();
                check(
                    seed == 0 || head.is_some(),
                    "second seed RPC has no successful first RPC",
                )?;
                self.next = None;
                self.seed_sweep = None;
                if outcome == Outcome::Ok && seed == 0 {
                    self.seed_head = Some(row);
                    self.next = Some(Next::SeedTail);
                }
                if outcome == Outcome::Ok && seed == 16 {
                    self.seed_sweep = head;
                    self.seed_sweeps += 1;
                    if !self.outage {
                        self.expect_pending_readback();
                    }
                }
            }
            "write" => {
                let Some(Next::Write(write)) = self.next.take() else {
                    return Err("write RPC without a matching dispatch".into());
                };
                check(
                    number(value, "index")? == write.index,
                    "wrong write RPC index",
                )?;
                self.next = Some(Next::Receipt(write, outcome));
            }
            "readback" => {
                check(
                    self.pending_readback.as_ref().map(|read| read.index)
                        == Some(number(value, "index")?),
                    "wrong readback RPC index",
                )?;
                if outcome == Outcome::Ok {
                    self.next = Some(Next::Readback);
                } else {
                    self.next = None;
                    self.seed_head = None;
                    self.seed_sweep = None;
                }
            }
            "connect" => {
                check(
                    field(value, "index")?.is_null(),
                    "connect RPC must have null index",
                )?;
                check(outcome != Outcome::Pressure, "unexpected connect pressure")?;
                self.start_round()?;
                self.connected = outcome == Outcome::Ok;
                self.next = self.connected.then_some(Next::SeedStart);
                self.seed_head = None;
                self.seed_sweep = None;
            }
            _ => unreachable!("checked traffic operation"),
        }
        Ok(())
    }

    fn start_round(&mut self) -> Result<()> {
        self.rounds += 1;
        check(self.rounds <= MAX_ROUNDS, "too many foreground rounds")
    }

    fn expect_pending_readback(&mut self) {
        if self.pending_readback.is_some() {
            self.next = Some(Next::ReadbackAttempt);
        }
    }

    fn begin(&mut self, value: &Value, first: u64, fence: u64) -> Result<()> {
        let index = number(value, "index")?;
        check(
            self.ready
                && self.begins < MAX_WRITES
                && index == first + self.begins
                && self.pending_readback.is_none(),
            "unexpected write index or pending readback",
        )?;
        let sweep = self
            .seed_sweep
            .take()
            .ok_or("write has no successful seed sweep")?;
        let digest = fixture_digest(index);
        check(
            string(value, "sha256")? == digest,
            "write dispatch digest disagrees with fixture",
        )?;
        self.begins += 1;
        self.seed_head = None;
        self.next = Some(Next::Write(WriteReceipt {
            index,
            digest,
            fenced: sweep > fence,
        }));
        Ok(())
    }

    fn receipt(&mut self, value: &Value) -> Result<()> {
        let Some(Next::Receipt(write, outcome)) = self.next.take() else {
            return Err("write receipt without a matching attempt".into());
        };
        check(
            number(value, "index")? == write.index && string(value, "sha256")? == write.digest,
            "write receipt disagrees with the fixture or attempt",
        )?;
        if outcome.acknowledged() {
            check(
                number(value, "bytes")? == OBJECT_BYTES as u64,
                "wrong acknowledged size",
            )?;
            self.fenced_acks += u64::from(write.fenced);
            self.pending_readback = Some(Readback {
                index: write.index,
                qualifies: write.fenced && outcome == Outcome::Ok,
            });
            self.expect_pending_readback();
            self.acknowledged.push(write);
        } else {
            check(
                string(value, "outcome")? == outcome.label(),
                "unacknowledged outcome disagrees with attempt",
            )?;
            self.uncertain += 1;
        }
        Ok(())
    }

    fn readback(&mut self, value: &Value) -> Result<()> {
        check(
            matches!(self.next.take(), Some(Next::Readback)),
            "readback without successful RPC",
        )?;
        let read = self
            .pending_readback
            .take()
            .ok_or("readback without an acknowledgement")?;
        check(
            number(value, "index")? == read.index,
            "wrong readback index",
        )?;
        self.readbacks += 1;
        if read.qualifies {
            self.witness = Some(read.index);
        }
        Ok(())
    }

    fn audit_attempt(&mut self, op: &str, index: &Value, outcome: Outcome) -> Result<()> {
        let matches_step = match self.audit_steps {
            0 => op == "connect" && index.is_null(),
            1 | 2 => {
                op == "audit_seed"
                    && index.as_u64() == Some((BATCH * (self.audit_steps - 1)) as u64)
            }
            step => {
                op == "audit_ack"
                    && self
                        .acknowledged
                        .get(BATCH * (step - 3))
                        .is_some_and(|write| index.as_u64() == Some(write.index))
            }
        };
        check(
            matches_step && outcome == Outcome::Ok,
            "unsuccessful, missing or reordered audit RPC",
        )?;
        self.audit_steps += 1;
        Ok(())
    }

    fn summary(&mut self, value: &Value) -> Result<()> {
        let acks = self.acknowledged.len() as u64;
        check(
            self.stopped
                && self.audit_steps == 3 + self.acknowledged.len().div_ceil(BATCH)
                && field(value, "passed")?.as_bool() == Some(true)
                && field(value, "failure")?.is_null()
                && string(value, "stop")? == "marker"
                && self.begins == acks + self.uncertain,
            "incomplete final audit or inconsistent summary",
        )?;
        for (name, expected) in [
            ("rounds", self.rounds),
            ("foreground_seed_sweeps", self.seed_sweeps),
            ("writes_attempted", self.begins),
            ("writes_unacknowledged", self.uncertain),
            ("writes_acknowledged", acks),
            ("writes_read_back_in_traffic", self.readbacks),
            ("writes_verified_in_final_audit", acks),
            ("acknowledged_bytes", acks * OBJECT_BYTES as u64),
            ("outages", self.outages),
            ("read_recoveries", self.recoveries),
        ] {
            check(
                number(value, name)? == expected,
                format_args!("summary {name} disagrees with replay"),
            )?;
        }
        check(
            field(value, "outage_open_at_traffic_stop")?.as_bool() == Some(self.outage),
            "summary outage state disagrees with replay",
        )?;
        let rpc = field(value, "traffic_rpc_latency")?;
        for (op, counts) in TRAFFIC_OPS.into_iter().zip(self.rpc_counts) {
            let operation = field(rpc, op)?;
            for (bucket, expected) in OUTCOME_BUCKETS.into_iter().zip(counts) {
                check(
                    number(field(operation, bucket)?, "count")? == expected,
                    format_args!("summary RPC count for {op}/{bucket} disagrees with replay"),
                )?;
            }
        }
        self.summarized = true;
        Ok(())
    }
}

fn field<'a>(value: &'a Value, name: &str) -> Result<&'a Value> {
    value
        .get(name)
        .ok_or_else(|| format!("missing {name}").into())
}

fn string<'a>(value: &'a Value, name: &str) -> Result<&'a str> {
    field(value, name)?
        .as_str()
        .ok_or_else(|| format!("invalid {name}").into())
}

fn number(value: &Value, name: &str) -> Result<u64> {
    field(value, name)?
        .as_u64()
        .filter(|number| *number <= 9_999_999_999)
        .ok_or_else(|| format!("invalid {name}").into())
}

// Compute the guest-load-v1 corpus independently of both workload binaries.
// Only one 128 KiB payload is live, and ACK validation reuses the verified hash.
fn fixture_digest(index: u64) -> String {
    fn mix(word: u64) -> u64 {
        let word = (word ^ (word >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        let word = (word ^ (word >> 27)).wrapping_mul(0x94d049bb133111eb);
        word ^ (word >> 31)
    }

    let start = mix(index ^ 0x2ba3a77479e9b28d);
    let mut payload = Vec::with_capacity(OBJECT_BYTES);
    payload.extend_from_slice(&index.to_le_bytes());
    for word in 1..(OBJECT_BYTES as u64 / 8) {
        let state = start.wrapping_add(word.wrapping_mul(0x9e3779b97f4a7c15));
        payload.extend_from_slice(&mix(state).to_le_bytes());
    }
    format!("{:x}", Sha256::digest(payload))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const FIRST_HASH: &str = "463935080e6fac58b272167ebefe56f13551f59c3b96f4450e7d79d1db451aad";
    const LATE_HASH: &str = "677af1d06ac7f291064d996893b4fce34d14a401e01a2ebee3b563d5a9c8d761";

    fn attempt(
        phase: &str,
        op: &str,
        index: Option<u64>,
        outcome: &str,
        code: Option<u64>,
    ) -> Value {
        json!({
            "event":"attempt", "phase":phase, "op":op, "index":index, "outcome":outcome,
            "grpc_code":code, "latency_us":1,
        })
    }

    fn transcript() -> Vec<Value> {
        let connect = |phase| attempt(phase, "connect", None, "ok", None);
        let seed = |phase, op, index| attempt(phase, op, Some(index), "ok", None);
        let counts = |ok, late, failed| json!({"ok":{"count":ok}, "late":{"count":late}, "failed":{"count":failed}});
        vec![
            connect("startup"),
            seed("startup", "seed_read", 0),
            seed("startup", "seed_read", 16),
            json!({"event":"ready", "port":19000, "seed_objects":32, "first_write":1024, "max_writes":128}),
            seed("traffic", "seed_read", 0),
            seed("traffic", "seed_read", 16),
            json!({"event":"write_begin", "index":1024, "sha256":FIRST_HASH}),
            attempt("traffic", "write", Some(1024), "ok", None),
            json!({"event":"ack", "index":1024, "sha256":FIRST_HASH, "bytes":131072}),
            attempt("traffic", "readback", Some(1024), "ok", None),
            json!({"event":"readback", "index":1024}),
            seed("traffic", "seed_read", 0),
            seed("traffic", "seed_read", 16),
            json!({"event":"write_begin", "index":1025, "sha256":LATE_HASH}),
            attempt("traffic", "write", Some(1025), "late", None),
            json!({"event":"ack", "index":1025, "sha256":LATE_HASH, "bytes":131072}),
            attempt("traffic", "readback", Some(1025), "deadline", Some(4)),
            json!({"event":"traffic_stopped", "reason":"marker"}),
            connect("audit"),
            seed("audit", "audit_seed", 0),
            seed("audit", "audit_seed", 16),
            seed("audit", "audit_ack", 1024),
            json!({
                "event":"summary", "passed":true, "stop":"marker", "failure":null,
                "rounds":2, "foreground_seed_sweeps":2, "writes_attempted":2,
                "writes_unacknowledged":0, "writes_acknowledged":2,
                "writes_read_back_in_traffic":1, "writes_verified_in_final_audit":2,
                "acknowledged_bytes":262144, "outages":1, "read_recoveries":0,
                "outage_open_at_traffic_stop":true,
                "traffic_rpc_latency":{
                    "connect":counts(0,0,0), "seed_read":counts(4,0,0),
                    "write":counts(1,1,0), "readback":counts(1,0,1),
                },
            }),
        ]
    }

    fn encode(rows: &[Value]) -> String {
        let mut log = String::new();
        for (i, row) in rows.iter().enumerate() {
            let mut row = row.clone();
            row["schema"] = json!("forge-pod-traffic-v1");
            row["t_us"] = json!(i * 100);
            log += &format!("{row}\n");
        }
        log
    }

    fn verdict(mode: &str, fence: u64, rows: &[Value]) -> Result<String> {
        let mut output = Vec::new();
        ledger(mode, 1024, fence, encode(rows).as_bytes(), &mut output)?;
        Ok(String::from_utf8(output)?)
    }

    #[test]
    fn late_ack_is_audited_and_zero_uncertainty_is_numeric() {
        let rows = transcript();
        assert_eq!(verdict("witness", 4, &rows[..11]).unwrap(), "1024\n");
        assert!(verdict("witness", 5, &rows).is_err());
        assert!(verdict("final", 4, &rows[..11]).is_err());
        assert_eq!(
            verdict("final", 4, &rows).unwrap(),
            format!("2,2,2,0\n1024,{FIRST_HASH}\n1025,{LATE_HASH}\n")
        );
    }

    #[test]
    fn recovery_requires_a_failed_rpc_and_the_next_exact_seed_sweep() {
        let mut rows = transcript();
        // A failed seed read opens the outage, without contributing evidence.
        rows.insert(
            4,
            attempt("traffic", "seed_read", Some(0), "deadline", Some(4)),
        );
        rows.insert(5, attempt("traffic", "connect", None, "ok", None));
        let marker = json!({"event":"read_recovered", "number":1, "outage_us":120});
        assert!(verdict("final", 4, &rows).is_err());
        rows.insert(8, marker.clone());
        let summary = rows.last_mut().unwrap();
        summary["rounds"] = json!(3);
        summary["outages"] = json!(2);
        summary["read_recoveries"] = json!(1);
        summary["traffic_rpc_latency"]["connect"]["ok"]["count"] = json!(1);
        summary["traffic_rpc_latency"]["seed_read"]["failed"]["count"] = json!(1);
        assert!(verdict("final", 4, &rows).is_ok());
        rows[8]["number"] = json!(2);
        assert!(verdict("final", 4, &rows).is_err());

        let mut unsolicited = transcript();
        unsolicited.insert(6, marker);
        assert!(verdict("final", 4, &unsolicited).is_err());
    }

    #[test]
    fn repeated_forged_hash_and_missing_read_or_audit_cannot_pass() {
        let mut forged = transcript();
        forged[6]["sha256"] = json!(LATE_HASH);
        forged[8]["sha256"] = json!(LATE_HASH);
        assert!(verdict("final", 4, &forged).is_err());
        for row in [4, 9, 10, 16, 18, 21] {
            let mut omitted = transcript();
            omitted.remove(row);
            assert!(verdict("final", 4, &omitted).is_err());
        }
    }

    #[test]
    fn a_late_pending_readback_retries_only_after_reconnect_and_recovery() {
        let mut rows = transcript();
        rows.splice(
            17..17,
            [
                attempt("traffic", "connect", None, "ok", None),
                attempt("traffic", "seed_read", Some(0), "ok", None),
                attempt("traffic", "seed_read", Some(16), "ok", None),
                json!({"event":"read_recovered", "number":1, "outage_us":120}),
                attempt("traffic", "readback", Some(1025), "ok", None),
                json!({"event":"readback", "index":1025}),
            ],
        );
        let summary = rows.last_mut().unwrap();
        summary["rounds"] = json!(3);
        summary["foreground_seed_sweeps"] = json!(3);
        summary["writes_read_back_in_traffic"] = json!(2);
        summary["read_recoveries"] = json!(1);
        summary["outage_open_at_traffic_stop"] = json!(false);
        summary["traffic_rpc_latency"]["connect"]["ok"]["count"] = json!(1);
        summary["traffic_rpc_latency"]["seed_read"]["ok"]["count"] = json!(6);
        summary["traffic_rpc_latency"]["readback"]["ok"]["count"] = json!(2);
        assert!(verdict("final", 4, &rows).is_ok());
        assert_eq!(verdict("witness", 4, &rows).unwrap(), "1024\n");
        for row in [17, 18, 20, 21] {
            let mut omitted = rows.clone();
            omitted.remove(row);
            assert!(verdict("final", 4, &omitted).is_err());
        }
    }

    #[test]
    fn every_remaining_ack_can_reconnect_before_its_readback() {
        let base = transcript();
        let mut rows = base[..11].to_vec();
        // The first write was read back immediately. Every later write
        // loses its channel, then reads back after a fresh seed sweep.
        for index in 1025..1152 {
            if index > 1025 {
                rows.push(attempt("traffic", "connect", None, "ok", None));
            }
            rows.extend_from_slice(&base[4..6]);
            if index > 1025 {
                rows.extend([
                    json!({"event":"read_recovered", "number":index-1025, "outage_us":120}),
                    attempt("traffic", "readback", Some(index - 1), "ok", None),
                    json!({"event":"readback", "index":index-1}),
                ]);
            }
            let digest = fixture_digest(index);
            rows.extend([
                json!({"event":"write_begin", "index":index, "sha256":digest}),
                attempt("traffic", "write", Some(index), "ok", None),
                json!({"event":"ack", "index":index, "sha256":digest, "bytes":131072}),
                attempt("traffic", "readback", Some(index), "transport", Some(14)),
            ]);
        }
        rows.extend_from_slice(&base[17..21]);
        for i in (1024..1152).step_by(BATCH) {
            rows.push(attempt("audit", "audit_ack", Some(i), "ok", None));
        }
        let mut summary = base.last().unwrap().clone();
        for (name, count) in [
            ("rounds", 128),
            ("foreground_seed_sweeps", 128),
            ("writes_attempted", 128),
            ("writes_acknowledged", 128),
            ("writes_read_back_in_traffic", 127),
            ("writes_verified_in_final_audit", 128),
            ("acknowledged_bytes", 128 * 131072),
            ("outages", 127),
            ("read_recoveries", 126),
        ] {
            summary[name] = json!(count);
        }
        let rpc = &mut summary["traffic_rpc_latency"];
        rpc["connect"]["ok"]["count"] = json!(126);
        rpc["seed_read"]["ok"]["count"] = json!(256);
        rpc["write"]["ok"]["count"] = json!(128);
        rpc["write"]["late"]["count"] = json!(0);
        rpc["readback"]["ok"]["count"] = json!(127);
        rpc["readback"]["failed"]["count"] = json!(127);
        rows.push(summary);
        assert!(rows.len() > 1200);
        let csv = verdict("final", 0, &rows).unwrap();
        assert_eq!(csv.lines().count(), 129);
        assert!(csv.starts_with("128,128,128,0\n"));
    }

    #[test]
    fn rejects_truncated_duplicate_and_oversized_lines() {
        let rows = transcript();
        let complete = encode(&rows);
        let duplicate = complete.replacen("\"port\":19000", "\"port\":19000,\"port\":19000", 1);
        let oversized = format!("{}\n{complete}", " ".repeat(MAX_LINE + 1));
        for invalid in [&complete[..complete.len() - 1], &duplicate, &oversized] {
            let mut output = Vec::new();
            assert!(ledger("final", 1024, 0, invalid.as_bytes(), &mut output).is_err());
            assert!(output.is_empty());
        }
    }

    #[test]
    fn witness_also_enforces_the_producer_round_cap() {
        let rows = transcript();
        let mut prefix = rows[..11].to_vec();
        prefix.resize(
            10 + MAX_ROUNDS as usize,
            attempt("traffic", "seed_read", Some(0), "pressure", Some(8)),
        );
        assert_eq!(verdict("witness", 0, &prefix).unwrap(), "1024\n");
        prefix.push(attempt(
            "traffic",
            "seed_read",
            Some(0),
            "pressure",
            Some(8),
        ));
        assert!(verdict("witness", 0, &prefix).is_err());
    }

    #[test]
    fn summary_rejects_bad_or_missing_event_counts() {
        let rows = transcript();
        assert!(verdict("final", 4, &rows).is_ok());
        for key in [
            "rounds",
            "foreground_seed_sweeps",
            "acknowledged_bytes",
            "outages",
            "read_recoveries",
            "outage_open_at_traffic_stop",
            "failure",
            "traffic_rpc_latency",
        ] {
            let mut bad = rows.clone();
            bad.last_mut().unwrap().as_object_mut().unwrap().remove(key);
            assert!(verdict("final", 4, &bad).is_err(), "{key}");
        }
        for key in [
            "rounds",
            "foreground_seed_sweeps",
            "acknowledged_bytes",
            "outages",
            "read_recoveries",
        ] {
            let mut bad = rows.clone();
            let counter = &mut bad.last_mut().unwrap()[key];
            *counter = json!(counter.as_u64().unwrap() + 1);
            assert!(verdict("final", 4, &bad).is_err(), "{key}");
        }
        let mut bad = rows;
        bad.last_mut().unwrap()["traffic_rpc_latency"]["readback"]["failed"]["count"] = json!(0);
        assert!(verdict("final", 4, &bad).is_err());
    }
}

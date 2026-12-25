use super::{
    Blob, Client, Result, check, cli_process, describe, distribution, elapsed,
    fixture::{Fixture, Node, Profile, stop_all},
    nanos, remaining, run_capped,
    shake::{PAYLOAD_BYTES, fixture},
    wire_client::{NOT_FOUND, OK, Outcome, RPC, transient},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
    process::Command,
    time::{Duration, Instant},
};
use tokio::time::sleep;

const GROUPS: usize = 4;
const MEMBERS: usize = 3;
const RESTART: [usize; GROUPS] = [0, 1, 2, 0];
const STATES: [&str; 3] = ["online", "offline", "returning"];
const CASE: Duration = Duration::from_secs(75);
const HEAL: Duration = Duration::from_secs(12);
const POLL: Duration = Duration::from_millis(125);
const AUDIT_BATCH: usize = 16;
const MAX_POLLS: usize = 64;

fn pairs(wave: usize) -> [[usize; 2]; 2] {
    if wave % 2 == 1 {
        [[2, 3], [0, 1]]
    } else {
        [[0, 1], [2, 3]]
    }
}

struct Sample {
    group: usize,
    wave: usize,
    stage: &'static str,
    state: &'static str,
    kind: &'static str,
    outcome: Outcome,
    ms: f64,
    finished: Instant,
}

impl Sample {
    fn raw(&self) -> Value {
        json!({
            "wave": self.wave, "stage": self.stage, "state": self.state, "kind": self.kind,
            "code": self.outcome.code, "source": self.outcome.source, "ms": self.ms
        })
    }

    fn validate(&self, acks: usize) -> Result<()> {
        let code = self.outcome.code;
        check!(
            code == OK || transient(code) || (self.kind == "read" && code == NOT_FOUND),
            "unexpected {} status {code} in group {}",
            self.kind,
            self.group
        );
        check!(
            self.kind != "write" || self.state != "offline" || acks != 3 || code != OK,
            "strict router acknowledged a write with its owner stopped"
        );
        Ok(())
    }
}

fn statistics(samples: &[&Sample]) -> Value {
    fn latency(rows: &[&Sample]) -> Value {
        let [p50, p95, p99] = distribution(rows.iter().map(|row| nanos(row.ms)).collect());
        let to_ms = |ns: Option<u64>| ns.map(|ns| ns as f64 / 1e6);
        json!({"count": rows.len(), "p50": to_ms(p50), "p95": to_ms(p95), "p99": to_ms(p99)})
    }
    let mut hits = Vec::new();
    let mut failures = BTreeMap::new();
    for &sample in samples {
        if sample.outcome.code == OK {
            hits.push(sample);
        } else {
            *failures
                .entry(format!("{}_{}", sample.outcome.source, sample.outcome.code))
                .or_insert(0usize) += 1;
        }
    }
    let success_rate = if samples.is_empty() {
        None
    } else {
        Some(hits.len() as f64 / samples.len() as f64)
    };
    json!({
        "attempted": samples.len(), "succeeded": hits.len(), "failures": failures, "successRate": success_rate,
        "latencyMs": {"all": latency(samples), "successful": latency(&hits)}
    })
}

#[derive(Default)]
struct Group {
    samples: Vec<Sample>,
    ledger: Vec<Blob>,
    outage: Vec<Blob>,
    audit: Option<usize>,
}

struct Case<'a> {
    fixture: Fixture<'a>,
    started: Instant,
    acks: usize,
    waves: usize,
    owners: [[Option<Node>; MEMBERS]; GROUPS],
    stopped_ports: [u16; GROUPS],
    router: Option<Node>,
    state: [&'static str; GROUPS],
    groups: [Group; GROUPS],
    hot: [Blob; GROUPS],
    known: HashSet<String>,
    wave_id: usize,
    report: &'a mut Value,
}

impl<'a> Case<'a> {
    fn new(
        binary: &'a Path,
        started: Instant,
        acks: usize,
        waves: usize,
        report: &'a mut Value,
    ) -> Result<Self> {
        let hot = [
            fixture(0, "hot")?,
            fixture(1, "hot")?,
            fixture(2, "hot")?,
            fixture(3, "hot")?,
        ];
        let known = hot.iter().map(|item| item.id.hash.clone()).collect();
        report["events"] = json!([]);
        report["restarts"] = json!([]);
        Ok(Self {
            fixture: Fixture::new(binary, started + CASE)?,
            acks,
            started,
            waves,
            hot,
            known,
            report,
            owners: std::array::from_fn(|_| [None, None, None]),
            stopped_ports: [0; GROUPS],
            router: None,
            groups: std::array::from_fn(|_| Group::default()),
            state: ["online"; GROUPS],
            wave_id: 0,
        })
    }

    fn client(&self) -> &Client {
        &self.router.as_ref().expect("router started").client
    }

    fn owner(&self, group: usize, member: usize) -> &Node {
        self.owners[group][member]
            .as_ref()
            .expect("fixture owner started")
    }

    async fn exercise(&mut self) -> Result<()> {
        for group in 0..GROUPS {
            for member in 0..MEMBERS {
                self.owners[group][member] = Some(
                    self.fixture
                        .start(
                            &format!("owner-{group}-{member}"),
                            0,
                            &[],
                            Profile::Stagger(self.acks),
                        )
                        .await?,
                );
            }
        }
        let ports = self
            .owners
            .each_ref()
            .map(|members| members.each_ref().map(|node| node.as_ref().unwrap().port));
        self.router = Some(
            self.fixture
                .start("router", 0, &ports, Profile::Stagger(self.acks))
                .await?,
        );
        for group in 0..GROUPS {
            let blob = &self.hot[group];
            let codes = self
                .client()
                .write(std::slice::from_ref(blob), self.fixture.until)
                .await?;
            check!(codes[0].code == OK, "hot seed refused in group {group}");
            self.groups[group].ledger.push(blob.clone());
            let until = self.fixture.until;
            let items = std::slice::from_ref(blob);
            let checked = tokio::join!(
                read_codes(&self.owner(group, 0).client, items, PROBE, until),
                read_codes(&self.owner(group, 1).client, items, PROBE, until),
                read_codes(&self.owner(group, 2).client, items, PROBE, until),
            );
            for codes in [checked.0, checked.1, checked.2] {
                check!(
                    codes? == [OK],
                    "hot seed missing from an owner in group {group}"
                );
            }
        }
        self.block("baseline").await?;
        self.stop_owner(0).await?;
        self.block("outage").await?;
        for group in 0..GROUPS {
            if group + 1 < GROUPS {
                self.stop_owner(group + 1).await?;
            }
            self.block("outage").await?;
            if group == 0 {
                let expected = self.groups.each_ref().map(|g| g.outage.len());
                self.report["overlapDebt"] = self.repair_status(expected, false).await?;
            }
            self.rejoin(group).await?;
        }
        self.block("steady").await?;
        self.report["drainedDebt"] = self.repair_status([0; GROUPS], true).await?;
        self.final_audit().await?;
        for (group, record) in self.groups.iter().enumerate() {
            for state in STATES {
                check!(
                    record.samples.iter().any(|sample| sample.state == state
                        && sample.kind == "read"
                        && sample.outcome.code == OK),
                    "no verified reads in group {group} while {state}"
                );
            }
        }
        self.report["complete"] = json!(true);
        Ok(())
    }

    async fn block(&mut self, stage: &'static str) -> Result<()> {
        for _ in 0..self.waves {
            let outcome = self.wave(stage).await?;
            if stage == "baseline" || stage == "steady" {
                check!(outcome.all_ok, "{stage} control had a failed RPC");
            }
        }
        Ok(())
    }

    async fn wave(&mut self, stage: &'static str) -> Result<Wave> {
        self.wave_id += 1;
        let wave = self.wave_id;
        let mut outcome = Wave {
            all_ok: true,
            written: [false; GROUPS],
        };
        for [first, second] in pairs(wave) {
            let [first_write, second_write] = [
                fixture(first, &format!("write/{wave}"))?,
                fixture(second, &format!("write/{wave}"))?,
            ];
            for item in [&first_write, &second_write] {
                check!(
                    self.known.insert(item.id.hash.clone()),
                    "workload repeated an immutable write"
                );
            }
            let request = WaveRequest {
                client: self.client(),
                wave,
                stage,
                states: self.state,
                until: self.fixture.until,
            };
            let target = |group: usize| {
                if wave % 2 == 1 {
                    &self.hot[group]
                } else {
                    self.groups[group].ledger.last().expect("seed exists")
                }
            };
            let completed = tokio::join!(
                request.sample(first, "read", target(first)),
                request.sample(first, "write", &first_write),
                request.sample(second, "read", target(second)),
                request.sample(second, "write", &second_write),
            );
            let mut replies = Vec::with_capacity(4);
            let mut first_error = None;
            for result in [completed.0, completed.1, completed.2, completed.3] {
                match result {
                    Ok(result) => replies.push(result),
                    Err(error) => {
                        first_error.get_or_insert(error);
                    }
                }
            }
            replies.sort_by_key(|sample| sample.finished);
            for sample in replies {
                let group = sample.group;
                let ok = sample.outcome.code == OK;
                outcome.all_ok &= ok;
                if sample.kind == "write" && ok {
                    let blob = if group == first {
                        &first_write
                    } else {
                        &second_write
                    };
                    self.groups[group].ledger.push(blob.clone());
                    if sample.state == "offline" {
                        self.groups[group].outage.push(blob.clone());
                    }
                    outcome.written[group] = true;
                }
                let validation = sample.validate(self.acks);
                self.groups[group].samples.push(sample);
                if let Err(error) = validation {
                    first_error.get_or_insert(error);
                }
            }
            if let Some(error) = first_error {
                return Err(error);
            }
        }
        Ok(outcome)
    }

    fn down(&self, except: usize) -> Vec<usize> {
        (0..GROUPS)
            .filter(|&group| group != except && self.state[group] == "offline")
            .collect()
    }

    fn event(&mut self, event: &str, group: usize, member: usize, ms: f64, down: &[usize]) {
        self.report["events"].as_array_mut().unwrap().push(json!({
            "event": event, "group": group, "member": member, "ms": ms, "down": down
        }));
    }

    async fn stop_owner(&mut self, group: usize) -> Result<()> {
        let member = RESTART[group];
        check!(
            self.state[group] == "online",
            "group {group} is not online before stop"
        );
        let node = self.owners[group][member]
            .take()
            .ok_or("expected a live owner")?;
        self.stopped_ports[group] = node.port;
        node.stop().await?;
        self.state[group] = "offline";
        self.event(
            "stopped",
            group,
            member,
            elapsed(self.started),
            &self.down(GROUPS),
        );
        Ok(())
    }

    async fn rejoin(&mut self, group: usize) -> Result<()> {
        let member = RESTART[group];
        let port = self.stopped_ports[group];
        check!(port != 0, "missing enrolled owner port");
        let name = format!("owner-{group}-{member}");
        let cohort = &self.groups[group].outage;
        check!(
            (!cohort.is_empty()) == (self.acks == 2),
            "unexpected outage acknowledgements in group {group}"
        );
        let [first, second] = [(member + 1) % MEMBERS, (member + 2) % MEMBERS];
        let (one, two) = tokio::join!(
            read_codes(
                &self.owner(group, first).client,
                cohort,
                PROBE,
                self.fixture.until
            ),
            read_codes(
                &self.owner(group, second).client,
                cohort,
                PROBE,
                self.fixture.until
            )
        );
        for codes in [one?, two?] {
            check!(
                codes.into_iter().all(|code| code == OK),
                "survivor lost an outage acknowledgement"
            );
        }
        let mut pending = self.groups[group].ledger.clone();
        let other_offline = self.down(group);
        self.state[group] = "returning";
        let began = Instant::now();
        let started_ms = elapsed(self.started);
        let deadline = began + HEAL;
        let rows = self.report["restarts"].as_array_mut().unwrap();
        let index = rows.len();
        rows.push(json!({
            "group": group, "member": member, "outageAcknowledged": cohort.len(), "checkpoint": pending.len(),
            "survivorCopies": 2 * cohort.len(), "otherOffline": other_offline, "startedMs": started_ms, "polls": 0
        }));
        self.event("restart", group, member, started_ms, &other_offline);

        let fixture = Fixture {
            root: self.fixture.root.clone(),
            binary: self.fixture.binary,
            until: self.fixture.until,
        };
        let profile = Profile::Stagger(self.acks);
        let start = self.started;
        let boot = async {
            let node = fixture.start(&name, port, &[], profile).await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>((node, elapsed(start)))
        };
        let (boot, traffic) = tokio::join!(boot, self.wave("restart-start"));
        let (node, listening_ms) = boot?;
        let direct = node.client.clone();
        self.owners[group][member] = Some(node);
        self.report["restarts"][index]["listeningMs"] = json!(listening_ms);
        traffic?;

        let mut verified = false;
        let mut rejoined = false;
        for round in 1..=MAX_POLLS {
            check!(Instant::now() < deadline, "group {group} did not recover");
            let until = self.fixture.until;
            let probe = async {
                let codes = read_codes(&direct, &pending, PROBE, until).await?;
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((codes, elapsed(start)))
            };
            let (probe, traffic) = tokio::join!(probe, self.wave("restart-probe"));
            let (codes, observed_ms) = probe?;
            let traffic = traffic?;
            self.report["restarts"][index]["polls"] = json!(round);
            check!(
                codes
                    .iter()
                    .all(|&code| code == OK || code == NOT_FOUND || transient(code)),
                "invalid recovery read status"
            );
            pending = pending
                .into_iter()
                .zip(codes)
                .filter_map(|(item, code)| (code != OK).then_some(item))
                .collect();
            check!(
                Instant::now() <= deadline,
                "group {group} exceeded its recovery budget"
            );
            if pending.is_empty() {
                if !verified {
                    verified = true;
                    self.report["restarts"][index]["checkpointVerifiedMs"] = json!(observed_ms);
                }
                if traffic.written[group] {
                    rejoined = true;
                    break;
                }
            }
            sleep(POLL.min(deadline.saturating_duration_since(Instant::now()))).await;
        }
        check!(rejoined, "group {group} did not recover");
        self.state[group] = "online";
        let finished = elapsed(self.started);
        self.report["restarts"][index]["rejoinedMs"] = json!(finished);
        self.event("rejoined", group, member, finished, &other_offline);
        Ok(())
    }

    async fn final_audit(&mut self) -> Result<()> {
        let complete: Vec<_> = self
            .groups
            .iter()
            .flat_map(|g| g.ledger.iter().cloned())
            .collect();
        let offsets = std::array::from_fn::<_, GROUPS, _>(|i| {
            self.groups[..i]
                .iter()
                .map(|g| g.ledger.len())
                .sum::<usize>()
        });
        for (group, offset) in offsets.into_iter().enumerate() {
            let assigned = self.groups[group].ledger.len();
            for member in 0..MEMBERS {
                let observed = read_codes(
                    &self.owner(group, member).client,
                    &complete,
                    Duration::from_secs(5),
                    self.fixture.until,
                )
                .await?;
                check!(
                    observed.iter().enumerate().all(|(i, &code)| code
                        == if (offset..offset + assigned).contains(&i) {
                            OK
                        } else {
                            NOT_FOUND
                        }),
                    "owner {group}/{member} returned an incorrect final placement"
                );
            }
            self.groups[group].audit = Some(complete.len());
        }
        Ok(())
    }

    async fn repair_status(&self, expected: [usize; GROUPS], drain: bool) -> Result<Value> {
        let until = (Instant::now() + Duration::from_secs(6)).min(self.fixture.until);
        let binary = self.fixture.binary.to_path_buf();
        let root = self.fixture.root.clone();
        loop {
            let budget =
                remaining(until).map_err(|_| "repair status did not reach expected state")?;
            let child_root = root.clone();
            let binary = binary.clone();
            let output = tokio::task::spawn_blocking(move || {
                cli_process::output(
                    Command::new(binary)
                        .env_clear()
                        .arg("repair-status")
                        .arg(child_root.0.join("router")),
                    Duration::from_millis(2500).min(budget),
                    8192,
                )
            })
            .await??;
            if output.status.success() {
                check!(
                    output.stderr.is_empty(),
                    "repair-status wrote unexpected stderr"
                );
                let observed: Value = serde_json::from_slice(&output.stdout)?;
                let limits = self.groups.each_ref().map(|group| group.ledger.len());
                if let Some((entries, bytes)) = debt(&observed, expected, limits, drain)? {
                    return Ok(json!({
                        "observedMs": elapsed(self.started), "entries": entries,
                        "logicalBytes": bytes, "groups": observed["groups"]
                    }));
                }
            } else {
                let stderr = std::str::from_utf8(&output.stderr)?;
                check!(
                    output.status.code() == Some(1)
                        && output.stdout.is_empty()
                        && [
                            "repair status busy",
                            "action store busy or unavailable",
                            "cannot contact the live action authority"
                        ]
                        .iter()
                        .any(|kind| stderr.contains(kind)),
                    "repair-status failed: {stderr}"
                );
            }
            sleep(POLL.min(remaining(until)?)).await;
        }
    }

    fn summarize(&mut self) {
        let groups: Vec<_> = self.groups.iter().enumerate().map(|(id, group)| {
            let mut by_state = json!({});
            for state in STATES {
                for kind in ["read", "write"] {
                    let samples: Vec<_> = group.samples.iter().filter(|sample| sample.state == state && sample.kind == kind).collect();
                    by_state[state][kind] = statistics(&samples);
                }
            }
            let mut row = json!({"group": id, "samples": group.samples.iter().map(Sample::raw).collect::<Vec<_>>(), "byState": by_state});
            if let Some(audited) = group.audit {
                row["acknowledged"] = json!(group.ledger.len());
                row["verifiedCopies"] = json!(MEMBERS * group.ledger.len());
                row["verifiedOffPlacementMisses"] = json!(MEMBERS * (audited - group.ledger.len()));
            }
            row
        }).collect();
        self.report["groups"] = json!(groups);
        self.report["elapsedMs"] = json!(elapsed(self.started));
    }

    async fn cleanup(&mut self) -> Result<()> {
        let owners = self.owners.iter_mut().flatten().filter_map(Option::take);
        stop_all(owners.chain(self.router.take())).await
    }
}

const PROBE: Duration = Duration::from_millis(1500);

struct Wave {
    all_ok: bool,
    written: [bool; GROUPS],
}

struct WaveRequest<'a> {
    client: &'a Client,
    wave: usize,
    stage: &'static str,
    states: [&'static str; GROUPS],
    until: Instant,
}

impl WaveRequest<'_> {
    async fn sample(&self, group: usize, kind: &'static str, item: &Blob) -> Result<Sample> {
        let sent = Instant::now();
        let items = std::slice::from_ref(item);
        let result = if kind == "read" {
            self.client.read(items, RPC, self.until).await?
        } else {
            self.client.write(items, self.until).await?
        };
        let finished = Instant::now();
        Ok(Sample {
            group,
            wave: self.wave,
            stage: self.stage,
            state: self.states[group],
            kind,
            outcome: result[0],
            ms: super::millis(finished - sent),
            finished,
        })
    }
}

async fn read_codes(
    client: &Client,
    items: &[Blob],
    limit: Duration,
    until: Instant,
) -> Result<Vec<i32>> {
    let mut codes = Vec::with_capacity(items.len());
    for chunk in items.chunks(AUDIT_BATCH) {
        codes.extend(
            client
                .read(chunk, limit, until)
                .await?
                .into_iter()
                .map(|outcome| outcome.code),
        );
    }
    Ok(codes)
}

fn debt(
    observed: &Value,
    expected: [usize; GROUPS],
    limits: [usize; GROUPS],
    drain: bool,
) -> Result<Option<(usize, usize)>> {
    check!(
        observed["version"] == 1 && observed["generation"] == "1" && observed["capacity"] == 65536,
        "invalid repair-status header: {observed}"
    );
    let rows = observed["groups"]
        .as_array()
        .ok_or("missing repair-status groups")?;
    check!(rows.len() == GROUPS, "wrong repair-status group count");
    let mut entries = 0;
    let mut bytes = 0;
    for (group, row) in rows.iter().enumerate() {
        check!(row["group"] == group, "wrong repair-status group order");
        let count = row["entries"]
            .as_u64()
            .and_then(|count| usize::try_from(count).ok())
            .ok_or("invalid repair entry count")?;
        check!(
            count <= limits[group],
            "repair debt exceeds the acknowledged ledger"
        );
        let size = count * PAYLOAD_BYTES;
        check!(
            row["logical_bytes"] == size,
            "repair byte count differs from the ledger"
        );
        entries += count;
        bytes += size;
    }
    check!(
        observed["entries"] == entries && observed["logical_bytes"] == bytes,
        "repair-status totals do not match groups"
    );
    if drain && entries != 0 {
        return Ok(None);
    }
    let exact = expected
        .into_iter()
        .enumerate()
        .map(|(group, count)| {
            json!({
                "group": group, "entries": count, "logical_bytes": count * PAYLOAD_BYTES
            })
        })
        .collect::<Vec<_>>();
    check!(
        *rows == exact,
        "repair-status groups differ from expected debt: {observed}"
    );
    Ok(Some((entries, bytes)))
}

pub(super) async fn run(binary: &Path, requested: &Path, waves: usize) -> (Value, Result<()>) {
    let mut report = describe("forge-stagger-v1", requested);
    report["node"] = Value::Null;
    report["wavesPerBlock"] = json!(waves);
    report["payloadBytes"] = json!(PAYLOAD_BYTES);
    report["caseBudgetMs"] = json!(CASE.as_millis() as u64);
    report["healBudgetMs"] = json!(HEAL.as_millis() as u64);
    report["cases"] = json!([]);
    for acks in [3, 2] {
        let started = Instant::now();
        let mut row = json!({"requiredAcks": acks});
        let result = case(binary, started, acks, waves, &mut row).await;
        if let Err(error) = &result
            && row.get("error").is_none()
            && row.get("cleanupError").is_none()
        {
            row["error"] = json!(error.to_string());
        }
        report["cases"].as_array_mut().unwrap().push(row);
        if let Err(error) = result {
            return (report, Err(error));
        }
    }
    (report, Ok(()))
}

async fn case(
    binary: &Path,
    start: Instant,
    acks: usize,
    waves: usize,
    row: &mut Value,
) -> Result<()> {
    let mut case = Case::new(binary, start, acks, waves, row)?;
    let work = run_capped(case.fixture.until, "Stagger case", case.exercise()).await;
    if let Err(error) = &work {
        case.report["error"] = json!(error.to_string());
    }
    let cleanup = case.cleanup().await;
    if let Err(error) = &cleanup {
        case.report["cleanupError"] = json!(error.to_string());
    }
    case.summarize();
    cleanup.and(work)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn phase_pairs_and_member_selection_are_fixed() {
        assert_eq!(pairs(1), [[2, 3], [0, 1]]);
        assert_eq!(pairs(2), [[0, 1], [2, 3]]);
        assert_eq!(RESTART, [0, 1, 2, 0]);
    }

    #[test]
    fn exact_debt_and_drain_refuse_bad_totals_and_group_order() {
        let mut report = json!({
            "version": 1, "generation": "1", "capacity": 65536,
            "entries": 1, "logical_bytes": 4096, "groups": [
                {"group":0,"entries":1,"logical_bytes":4096}, {"group":1,"entries":0,"logical_bytes":0},
                {"group":2,"entries":0,"logical_bytes":0}, {"group":3,"entries":0,"logical_bytes":0}
            ]
        });
        assert_eq!(
            debt(&report, [1, 0, 0, 0], [1; 4], false).unwrap(),
            Some((1, 4096))
        );
        assert_eq!(debt(&report, [0; 4], [1; 4], true).unwrap(), None);
        assert!(debt(&report, [0; 4], [0; 4], true).is_err());
        report["logical_bytes"] = json!(0);
        assert!(debt(&report, [1, 0, 0, 0], [1; 4], false).is_err());
        report["logical_bytes"] = json!(4096);
        report["groups"][0]["group"] = json!(1);
        assert!(debt(&report, [1, 0, 0, 0], [1; 4], false).is_err());
    }
}

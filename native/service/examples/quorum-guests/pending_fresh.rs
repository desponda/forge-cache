//! Validate the fresh pending-loss control body. The caller checks the boot,
//! role logs and network receipts, then binds the returned placement to cold.

use crate::{Result, evidence, lower_hex, require};
use serde_json::{Value, json};

const SOURCE: [u16; 3] = [19101, 19102, 19103];
const TARGET: [u16; 3] = [19104, 19105, 19106];
const ROUTERS: [u16; 2] = [19000, 19001];
pub(super) const BYTES: usize = 128 << 10;
const TIMELINE: &[&str] = &[
    "router_ready role=router-a-initial port=19000",
    "router_ready role=router-b-initial port=19001",
    "pending_loss_start order=$mode",
    "probe_complete role=seed mode=seed first=255 count=1",
    "fault_voter_fence stage=before voters=3",
    "fault_request stage=offline",
    "fault_voter_fence stage=disconnected voters=2",
    "fault_pair_disconnected owner=6 voter=3",
    "pending_loss order=$mode phase=trigger",
    "pending_loss order=$mode phase=continue",
    "stopped role=router-a-initial signal=KILL status=137",
    "stopped role=router-b-initial signal=KILL status=137",
    "router_ready role=router-a-restored port=19000",
    "router_ready role=router-b-restored port=19001",
    "pending_loss order=$mode phase=audit",
    "fault_request stage=owner",
    "fault_owner_rejoined owner=6 role=guest-owner-6 port=19106",
    "fault_voter_fence stage=owner-rejoined voters=2",
    "direct_complete role=direct-all first=255 count=7 moved=7 copies=21",
    "probe_complete role=verify-seed mode=verify first=255 count=1",
    "pending_loss order=$mode phase=final",
    "fault_voter_fence stage=committed voters=2",
    "pending_loss_verified source=21 destination=21 routes=14 write_statuses=14 voters=2",
    "fault_request stage=voter",
    "fault_voter_fence stage=rejoined voters=3",
    "fault_voter_rejoined voter=3 role=guest-voter-3 port=19203",
    "stopped role=router-a-restored signal=TERM status=0",
    "stopped role=router-b-restored signal=TERM status=0",
    "pending_loss_complete order=$mode objects=7 source=21 destination=21 generation=2",
];

pub(super) struct Fresh {
    pub(super) mode: &'static str,
    protocol: &'static str,
    pub(super) bootstrap_sha256: String,
    pub(super) route_sha256: String,
    pub(super) pending_revision: i64,
    pub(super) revision: i64,
    pub(super) owner_ids: [String; 6],
}

impl Fresh {
    pub(super) fn committed_status(&self) -> Value {
        active(self.revision, 7, true)
    }

    pub(super) fn routed_receipt(&self, ports: [u16; 2]) -> Value {
        json!({
            "schema":"forge-quorum-growth-probe-v1", "event":"summary", "mode":"pending-loss",
            "phase":"final", "first_protocol":self.protocol, "router_ports":ports,
            "pending_revision":self.pending_revision, "committed_revision":self.revision,
            "first":255, "count":7, "verified_routes":14, "verified_bytes":14 * BYTES,
            "verified_write_statuses":14, "passed":true,
        })
    }

    pub(super) fn direct_receipt(&self, elapsed: u64) -> Value {
        let (old, new) = self.owner_ids.split_at(3);
        json!({
            "schema":"forge-quorum-growth-probe-v1", "event":"summary", "mode":"guest-direct",
            "first":255, "last":261, "count":7, "weight":1, "old_ports":SOURCE, "new_ports":TARGET,
            "old_owner_ids":old, "new_owner_ids":new, "verified_items":7, "verified_copies":21,
            "verified_bytes":21 * BYTES, "moved_items":7, "elapsed_us":elapsed, "passed":true,
        })
    }
}

fn event(line: &str) -> Result<((u64, u8), &str)> {
    let (stamp, message) = line
        .strip_prefix("QUORUM_GROWTH ")
        .and_then(|rest| rest.split_once(' '))
        .ok_or("expected a timed pending-loss event")?;
    let (seconds, fraction) = stamp.split_once('.').ok_or("invalid guest uptime")?;
    require(
        !seconds.is_empty()
            && seconds.bytes().all(|byte| byte.is_ascii_digit())
            && fraction.len() == 2
            && fraction.bytes().all(|byte| byte.is_ascii_digit()),
        "invalid guest uptime",
    )?;
    Ok((
        (
            seconds.parse().map_err(|_| "invalid uptime seconds")?,
            fraction.parse().map_err(|_| "invalid uptime fraction")?,
        ),
        message,
    ))
}

fn fingerprint(row: &str, path: &str) -> Result<String> {
    let (hash, file) = row.split_once("  ").ok_or("missing sha256sum receipt")?;
    require(
        file == path && hash.len() == 64 && hash.bytes().all(lower_hex),
        "wrong sha256sum path or digest",
    )?;
    Ok(hash.to_owned())
}

pub(super) fn parse(row: &str, label: &str) -> Result<Value> {
    require(row.len() <= 4096, "pending-loss JSON exceeds 4 KiB")?;
    evidence::parse(row).map_err(|error| format!("invalid {label} JSON: {error}"))
}

fn revision(row: &Value) -> Result<i64> {
    row["revision"]
        .as_i64()
        .filter(|&value| value > 0)
        .ok_or("invalid positive CONFIG revision".into())
}

pub(super) fn exact(actual: &Value, expected: Value, label: &str) -> Result<()> {
    require(actual == &expected, &format!("unexpected {label} receipt"))
}

pub(super) fn elapsed(receipt: &Value) -> Result<u64> {
    receipt["elapsed_us"]
        .as_u64()
        // The launcher caps each cold verification probe at 90 seconds.
        .filter(|time| (1..=90_000_000).contains(time))
        .ok_or("expected receipt duration within 90 seconds".into())
}

fn active(revision: i64, objects: usize, committed: bool) -> Value {
    let (generation, groups) = if committed {
        (2, vec![SOURCE, TARGET])
    } else {
        (1, vec![SOURCE])
    };
    json!({
        "state":"active", "revision":revision, "generation":generation, "groups":groups,
        "aborts":1, "destination":null, "weight":null, "worker_revision":null,
        "repairs":0, "acks":2, "objects":objects, "actions":1,
    })
}

fn transfer(protocol: &str, pending: i64, aborted: Option<i64>, ids: &[u64]) -> Value {
    json!({
        "schema":"forge-quorum-growth-probe-v1", "event":"summary", "mode":"pending-loss",
        "phase": if aborted.is_some() { "continue" } else { "trigger" },
        "router_ports":ROUTERS, "first_protocol":protocol, "pending_revision":pending,
        "active_revision":aborted, "acknowledged_ids":ids, "acknowledged":ids.len(),
        "acknowledged_bytes":ids.len() * BYTES, "passed":true,
    })
}

fn pins(value: &Value) -> Result<[String; 3]> {
    let [first, second, third] = value
        .as_array()
        .map(Vec::as_slice)
        .ok_or("expected ordered owner pins")?
    else {
        return Err("expected three owner pins".into());
    };
    let ids = [first, second, third].map(|value| value.as_str().unwrap_or_default());
    require(
        ids.iter().all(|id| {
            id.len() == 64 && id.bytes().all(lower_hex) && id.bytes().any(|byte| byte != b'0')
        }),
        "invalid owner pin",
    )?;
    Ok(ids.map(str::to_owned))
}

/// Expects only the lines strictly between fresh readiness and completion.
/// The final twelve lines are the two named hashes and ten saved JSON rows.
pub(super) fn check(events: &[&str]) -> Result<Fresh> {
    let (timeline, tail) = events
        .split_at_checked(TIMELINE.len())
        .ok_or("incomplete pending-loss control timeline")?;
    let [
        bootstrap,
        route,
        before,
        trigger,
        trigger_status,
        continued,
        written,
        reopened,
        audit,
        final_status,
        final_probe,
        direct,
    ] = tail
    else {
        return Err("expected the two hashes and ten pending-loss receipt rows".into());
    };
    let (mode, protocol, first_id) = match event(timeline[2])?.1 {
        "pending_loss_start order=guest-batch-first" => ("guest-batch-first", "batch", 256),
        "pending_loss_start order=guest-stream-first" => ("guest-stream-first", "stream", 257),
        _ => return Err("wrong fresh pending-loss mode".into()),
    };
    let mut last = (0, 0);
    for (line, expected) in timeline.iter().zip(TIMELINE) {
        let (stamp, message) = event(line)?;
        require(stamp >= last, "pending-loss guest uptime regressed")?;
        require(
            message == expected.replace("$mode", mode),
            &format!("expected fresh event {expected}"),
        )?;
        last = stamp;
    }

    let bootstrap_sha256 = fingerprint(bootstrap, "/data/catalog.conf")?;
    let route_sha256 = fingerprint(route, "/data/evidence/route-committed.bin")?;
    require(
        bootstrap_sha256 != route_sha256,
        "bootstrap and route hashes coincide",
    )?;

    let before = parse(before, "prepared status")?;
    let pending = revision(&before)?;
    exact(
        &before,
        json!({
            "state":"copying", "revision":pending, "generation":1, "groups":[SOURCE],
            "aborts":0, "destination":TARGET, "weight":1, "worker_revision":null,
            "repairs":0, "acks":2, "objects":1, "actions":1,
        }),
        "prepared status",
    )?;
    exact(
        &parse(trigger, "trigger")?,
        transfer(protocol, pending, None, &[first_id]),
        "trigger",
    )?;
    let trigger_status = parse(trigger_status, "abort status")?;
    let aborted = revision(&trigger_status)?;
    require(aborted > pending, "abort did not advance CONFIG")?;
    exact(&trigger_status, active(aborted, 2, false), "abort status")?;
    let remaining: Vec<_> = (256..=261).filter(|&id| id != first_id).collect();
    exact(
        &parse(continued, "continue")?,
        transfer(protocol, pending, Some(aborted), &remaining),
        "continue",
    )?;
    for (row, label) in [(*written, "written status"), (*reopened, "reopened status")] {
        exact(&parse(row, label)?, active(aborted, 7, false), label)?;
    }

    let audit = parse(audit, "source audit")?;
    let old = pins(&audit["source_owner_ids"])?;
    exact(
        &audit,
        json!({
            "schema":"forge-quorum-growth-probe-v1", "event":"summary", "mode":"pending-loss",
            "phase":"audit", "first_protocol":protocol, "router_ports":ROUTERS,
            "source_audit":"guest-direct", "pending_revision":pending, "active_revision":aborted,
            "generation":1, "aborts":1, "acks":2, "repairs":0, "source_ports":SOURCE,
            "source_owner_ids":old, "first":255, "count":7, "source_copies":21,
            "secondary_verified_bytes":7 * BYTES, "passed":true,
        }),
        "source audit",
    )?;
    let final_status = parse(final_status, "committed status")?;
    let committed = revision(&final_status)?;
    require(
        committed > aborted,
        "cutover did not advance CONFIG after abort",
    )?;
    let direct = parse(direct, "destination audit")?;
    let new = pins(&direct["new_owner_ids"])?;
    let owner_ids: [String; 6] = [old, new]
        .concat()
        .try_into()
        .map_err(|_| "expected six pins")?;
    for (index, pin) in owner_ids.iter().enumerate() {
        require(
            !owner_ids[..index].contains(pin),
            "duplicate owner identity",
        )?;
    }

    let fresh = Fresh {
        mode,
        protocol,
        bootstrap_sha256,
        route_sha256,
        pending_revision: pending,
        revision: committed,
        owner_ids,
    };
    exact(&final_status, fresh.committed_status(), "committed status")?;
    exact(
        &parse(final_probe, "final routed probe")?,
        fresh.routed_receipt(ROUTERS),
        "final routed probe",
    )?;
    exact(
        &direct,
        fresh.direct_receipt(elapsed(&direct)?),
        "destination audit",
    )?;
    Ok(fresh)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    const BEFORE: usize = TIMELINE.len() + 2;
    const TRIGGER: usize = BEFORE + 1;
    const REOPENED: usize = BEFORE + 5;
    const FINAL: usize = BEFORE + 8;
    const DIRECT: usize = BEFORE + 9;

    pub(crate) fn fixture(batch: bool) -> Vec<String> {
        let (mode, protocol, id, remaining) = if batch {
            (
                "guest-batch-first",
                "batch",
                256,
                vec![257, 258, 259, 260, 261],
            )
        } else {
            (
                "guest-stream-first",
                "stream",
                257,
                vec![256, 258, 259, 260, 261],
            )
        };
        let old = ["1".repeat(64), "2".repeat(64), "3".repeat(64)];
        let new = ["4".repeat(64), "5".repeat(64), "6".repeat(64)];
        let mut rows: Vec<_> = TIMELINE
            .iter()
            .enumerate()
            .map(|(index, event)| {
                format!(
                    "QUORUM_GROWTH {}.00 {}",
                    1 + index,
                    event.replace("$mode", mode)
                )
            })
            .collect();
        rows.push(format!("{}  /data/catalog.conf", "0a".repeat(32)));
        rows.push(format!(
            "{}  /data/evidence/route-committed.bin",
            "0b".repeat(32)
        ));
        rows.extend([
            json!({
                "state":"copying", "revision":9, "generation":1, "groups":[[19101,19102,19103]],
                "aborts":0, "destination":[19104,19105,19106], "weight":1, "worker_revision":null,
                "repairs":0, "acks":2, "objects":1, "actions":1,
            }),
            transfer(protocol, 9, None, &[id]),
            active(12, 2, false),
            transfer(protocol, 9, Some(12), &remaining),
            active(12, 7, false),
            active(12, 7, false),
            json!({
                "schema":"forge-quorum-growth-probe-v1", "event":"summary", "mode":"pending-loss",
                "phase":"audit", "first_protocol":protocol, "router_ports":[19000,19001],
                "source_audit":"guest-direct", "pending_revision":9, "active_revision":12,
                "generation":1, "aborts":1, "acks":2, "repairs":0, "source_ports":[19101,19102,19103],
                "source_owner_ids":old, "first":255, "count":7, "source_copies":21,
                "secondary_verified_bytes":917504, "passed":true,
            }),
            active(30, 7, true),
            json!({
                "schema":"forge-quorum-growth-probe-v1", "event":"summary", "mode":"pending-loss",
                "phase":"final", "first_protocol":protocol, "router_ports":[19000,19001],
                "pending_revision":9, "committed_revision":30, "first":255, "count":7,
                "verified_routes":14, "verified_bytes":1835008, "verified_write_statuses":14, "passed":true,
            }),
            json!({
                "schema":"forge-quorum-growth-probe-v1", "event":"summary", "mode":"guest-direct",
                "first":255, "last":261, "count":7, "weight":1, "old_ports":[19101,19102,19103],
                "new_ports":[19104,19105,19106], "old_owner_ids":old, "new_owner_ids":new,
                "verified_items":7, "verified_copies":21, "verified_bytes":2752512, "moved_items":7,
                "elapsed_us":831, "passed":true,
            }),
        ].into_iter().map(|row| row.to_string()));
        rows
    }

    fn verify(lines: &[String]) -> Result<Fresh> {
        check(&lines.iter().map(String::as_str).collect::<Vec<_>>())
    }

    fn change(lines: &mut [String], index: usize, edit: impl FnOnce(&mut Value)) {
        let mut row = evidence::parse(&lines[index]).unwrap();
        edit(&mut row);
        lines[index] = row.to_string();
    }

    #[test]
    fn accepts_and_returns_cold_bindings_for_both_guest_modes() {
        for (batch, expected) in [(true, "guest-batch-first"), (false, "guest-stream-first")] {
            let receipt = verify(&fixture(batch)).unwrap();
            assert_eq!(receipt.mode, expected);
            assert_eq!(receipt.bootstrap_sha256, "0a".repeat(32));
            assert_eq!(receipt.route_sha256, "0b".repeat(32));
            assert_eq!(receipt.pending_revision, 9);
            assert_eq!(receipt.revision, 30);
            assert_eq!(
                receipt.owner_ids,
                ['1', '2', '3', '4', '5', '6'].map(|id| id.to_string().repeat(64))
            );
        }
    }

    #[test]
    fn rejects_role_order_timestamp_or_extra_evidence() {
        let mut lines = fixture(true);
        lines.swap(21, 25);
        assert!(verify(&lines).is_err()); // Voter rejoin before the majority-only audit.
        let mut lines = fixture(true);
        lines[6] = lines[6].replacen("7.00", "5.99", 1);
        assert!(verify(&lines).is_err());
        let mut lines = fixture(false);
        lines.push(lines[FINAL].clone());
        assert!(verify(&lines).is_err());
    }

    #[test]
    fn rejects_incomplete_or_contradictory_catalog_and_copy_receipts() {
        for (index, key, value) in [
            (TRIGGER, "acknowledged_ids", json!([257])),
            (REOPENED, "revision", json!(13)),
            (FINAL, "committed_revision", json!(31)),
            (FINAL, "verified_write_statuses", json!(13)),
            (DIRECT, "new_ports", json!([19106, 19105, 19104])),
            (DIRECT, "verified_bytes", json!(2752511)),
            (DIRECT, "elapsed_us", json!(0)),
        ] {
            let mut lines = fixture(true);
            change(&mut lines, index, |row| row[key] = value);
            assert!(verify(&lines).is_err(), "accepted wrong {key}");
        }
        let mut lines = fixture(true);
        change(&mut lines, DIRECT, |row| {
            let duplicate = row["old_owner_ids"][0].clone();
            row["new_owner_ids"][0] = duplicate;
        });
        assert!(verify(&lines).is_err());
        let mut lines = fixture(true);
        lines[TRIGGER].insert_str(1, "\"passed\":true,");
        assert!(verify(&lines).is_err());
    }
}

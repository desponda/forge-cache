//! Fail closed when an inner result does not prove the claimed outer phase.
use super::{
    ACKS, DOWN, OWNERS, ROUTERS, Run,
    corpus::{self, BYTES, VERSION},
};
use crate::evidence::Result;
use serde_json::{Value, json};
use std::collections::BTreeSet;

#[path = "receipts/timing.rs"]
mod timing;

fn require(condition: bool, message: &str) -> Result<()> {
    condition.then_some(()).ok_or_else(|| message.to_owned())
}

fn active(value: &Value, revision: Option<i64>) -> Result<i64> {
    let observed = value["revision"]
        .as_i64()
        .filter(|&n| n > 0)
        .ok_or("invalid placement revision")?;
    require(
        value["state"] == "active"
            && value["generation"] == 1
            && value["acks"] == ACKS
            && value.get("destination").is_some_and(Value::is_null)
            && revision.is_none_or(|expected| expected == observed),
        "catalog did not retain active generation 1 and the enrolled ACK policy",
    )?;
    Ok(observed)
}

pub(super) fn status(value: &Value, count: usize, revision: Option<i64>) -> Result<(i64, u64)> {
    let revision = active(value, revision)?;
    let repairs = value["repairs"].as_u64().ok_or("invalid repair count")?;
    require(
        value["groups"] == json!(OWNERS)
            && value["objects"] == count
            && value["actions"] == 0
            && value["aborts"] == 0
            && value.get("worker_revision").is_some_and(Value::is_null)
            && value.get("weight").is_some_and(Value::is_null)
            && ["receipt_serial", "marked_receipts", "rebuilding_slot"]
                .into_iter()
                .all(|field| value.get(field).is_none())
            && repairs <= count as u64,
        "unexpected roster, object/action/repair accounting or maintenance state in quorum-status",
    )?;
    Ok((revision, repairs))
}

// This workload starts empty and inserts far fewer than 8,192
// receipts, so no lane can need to borrow capacity.
pub(super) fn accounting(
    report: &Value,
    striped: bool,
    first: u64,
    count: usize,
    origin: i64,
) -> Result<()> {
    if !striped {
        return require(
            report.get("receipt_lanes").is_none(),
            "unexpected striped catalog",
        );
    }
    let rows = report["receipt_lanes"]
        .as_array()
        .filter(|rows| rows.len() == 8)
        .ok_or("missing striped accounting")?;
    let mut expected = [0u64; 8];
    for offset in 0..count {
        let id = first.checked_add(offset as u64).ok_or("corpus overflow")?;
        let key = corpus::digest(&corpus::payload(id));
        expected[usize::from(key[0] & 7)] += 1;
    }
    for (lane, row) in rows.iter().enumerate() {
        let revision = row["mod_revision"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or("invalid lane revision")?;
        let used = expected[lane];
        require(
            row["lane"] == lane
                && row["used"] == used
                && row["limit"] == 8192
                && (if used == 0 {
                    revision == origin
                } else {
                    revision > origin
                }),
            "receipt lane diverges from timed corpus",
        )?;
    }
    Ok(())
}

pub(super) fn health(value: &Value, offline: bool, revision: i64, debt: u64) -> Result<()> {
    active(value, Some(revision))?;
    let groups = value["groups"]
        .as_array()
        .filter(|groups| groups.len() == OWNERS.len())
        .ok_or("invalid health groups")?;
    require(
        value["schema"] == "forge-quorum-health-v1" && value["repairs"] == debt,
        "invalid health schema or repair count",
    )?;
    for (index, (group, ports)) in groups.iter().zip(OWNERS).enumerate() {
        let expected_down = offline && ports.contains(&DOWN);
        let owners = group["owners"]
            .as_array()
            .filter(|owners| owners.len() == ports.len())
            .ok_or("invalid owner health rows")?;
        require(
            group["group"] == index
                && group["weight"] == 1
                && group["buckets"] == 32768
                && group["ports"] == json!(ports)
                && group["responding_members"] == if expected_down { 2 } else { 3 }
                && group["status"]
                    == if expected_down {
                        "one_unavailable"
                    } else {
                        "full"
                    },
            "unexpected group health",
        )?;
        for (owner, port) in owners.iter().zip(ports) {
            let matches = match owner["status"].as_str() {
                Some("transport_error" | "timeout") => offline && port == DOWN,
                Some("ok") => !offline || port != DOWN,
                _ => false,
            };
            require(
                owner["port"] == port && owner["elapsed_ms"].as_u64().is_some() && matches,
                "unexpected owner health or pin refusal",
            )?;
        }
    }
    Ok(())
}

pub(super) fn owner_pin(value: &Value, revision: i64) -> Result<&str> {
    active(value, Some(revision))?;
    let group = &value["groups"][0];
    let owner = &group["owners"][0];
    require(
        value["schema"] == "forge-quorum-capacity-v1"
            && value["complete"] == true
            && group["group"] == 0
            && group["ports"] == json!(OWNERS[0])
            && group["weight"] == 1
            && owner["port"] == DOWN
            && owner["status"] == "ok",
        "could not identify the original pinned owner",
    )?;
    owner["expected_member"]
        .as_str()
        .filter(|pin| {
            pin.len() == 64 && pin.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
        .ok_or_else(|| "invalid original owner pin".into())
}

pub(super) fn restored_owner(run: &Run, value: &Value) -> Result<()> {
    require(
        !run.affected_ids.is_empty()
            && *value
                == json!({
                    "schema": "forge-quorum-restored-owner-v1",
                    "corpus": VERSION,
                    "port": DOWN,
                    "group": 0,
                    "first": run.first,
                    "count": run.count,
                    "verified_ids": run.affected_ids,
                    "verified_items": run.affected_ids.len(),
                    "verified_bytes": run.affected_ids.len() * BYTES,
                    "passed": true,
                }),
        "direct owner receipt does not cover the exact affected ID set",
    )
}

fn reported_pressure(run: &Run, value: &Value) -> Option<String> {
    for (phase, offset) in [("write", 0), ("cross_read", 1)] {
        let Some(lanes) = value[phase]["clients"]
            .as_array()
            .filter(|lanes| lanes.len() == run.clients)
        else {
            continue;
        };
        for (lane, entry) in lanes.iter().enumerate() {
            let port = ROUTERS[(lane + offset) % ROUTERS.len()];
            let rpc = &entry["rpc"];
            if entry["client"] != lane || rpc["port"] != port {
                continue;
            }
            for (field, level) in [("rpc_statuses", "RPC"), ("item_statuses", "item")] {
                for code in [
                    "RESOURCE_EXHAUSTED",
                    "UNAVAILABLE",
                    "DEADLINE_EXCEEDED",
                    "ABORTED",
                ] {
                    if let Some(count) = rpc[field][code].as_u64().filter(|&count| count > 0) {
                        return Some(format!(
                            "{phase} lane {lane} router {port} reported {count} {level} {code}; see load.out"
                        ));
                    }
                }
            }
        }
    }
    None
}

pub(super) fn load(run: &Run, value: &Value, code: Option<i32>, revision: i64) -> Result<u64> {
    let (workload, batch) = if run.mode == "singletons" {
        ("forge-quorum-singletons-v1", 1)
    } else {
        ("forge-quorum-receipts-v1", 16)
    };
    require(
        value["workload"] == workload
            && value["corpus"] == VERSION
            && value["ports"] == json!(ROUTERS)
            && value["acks"] == ACKS
            && value["first"] == run.first
            && value["count"] == run.count
            && value["clients"] == run.clients
            && value["blob_bytes"] == BYTES
            && value["batch_items"] == batch,
        "load receipt workload or dimensions do not match the invocation",
    )?;
    require(
        value["timing_evidence"] == json!({"schema": "forge-quorum-rpc-timing-v1"}),
        "load receipt lacks supported timing evidence (expected forge-quorum-rpc-timing-v1); use a matching quorum-load",
    )?;
    let offered: Vec<_> = (0..run.count).map(|i| run.first + i as u64).collect();
    let write = timing::phase(run, &value["write"], true, batch, &offered)?;
    let catalog = &value["catalog"];
    // The timed reader includes known commits even when the writer lost
    // its reply. Its plan must match that exact union before reconciliation.
    let mut accepted = write.confirmed.clone();
    if !catalog.is_null() {
        let extra = catalog["committed_without_ack"]
            .as_array()
            .filter(|ids| ids.len() <= run.count - accepted.len())
            .ok_or("invalid committed-without-ack readback plan")?;
        for id in extra {
            let id = id
                .as_u64()
                .filter(|id| offered.binary_search(id).is_ok())
                .ok_or("committed-without-ack ID outside the offered plan")?;
            require(accepted.insert(id), "duplicate committed-without-ack ID")?;
        }
    }
    let accepted: Vec<_> = accepted.into_iter().collect();
    let read = timing::phase(run, &value["cross_read"], false, 16, &accepted)?;
    require(
        value["acknowledged_items"] == write.confirmed.len()
            && value["verified_items"] == read.confirmed.len()
            && write
                .elapsed
                .checked_add(read.elapsed)
                .zip(value["wall_ns"].as_u64())
                .is_some_and(|(waves, wall)| waves <= wall),
        "reported totals or wall time disagree with the ordered RPC evidence",
    )?;
    if let Some(refusal) = reported_pressure(run, value) {
        return Err(refusal);
    }
    let cut = catalog["before_cut"]
        .as_i64()
        .zip(catalog["after_cut"].as_i64());
    require(
        write.clean
            && read.clean
            && write.confirmed.len() == run.count
            && read.confirmed.len() == run.count
            && value.get("catalog_error").is_some_and(Value::is_null)
            && catalog["generation"] == 1
            && catalog["placement_revision"] == revision
            && catalog["committed_items"] == run.count
            && cut.is_some_and(|(before, after)| revision <= before && before < after)
            && [
                "acked_without_receipt",
                "committed_without_ack",
                "committed_without_verified_bytes",
            ]
            .iter()
            .all(|&key| catalog[key] == json!([]))
            && [
                "offered_items",
                "attempted_items",
                "not_attempted_items",
                "rpc_calls",
                "verified_items",
            ]
            .into_iter()
            .all(|key| value["reconciliation"][key] == 0)
            && value["reconciliation"]["unreconciled_keys"] == json!([])
            && value["reconciliation"]["clients"] == json!([]),
        "load lacked complete measured acknowledgement, receipt inventory or opposite-router readback",
    )?;
    let expected_rate = (run.count * BYTES) as f64 * 1e9 / write.elapsed as f64;
    require(
        catalog["acknowledged_commit_bytes_per_second"]
            .as_f64()
            .is_some_and(|rate| (rate - expected_rate).abs() <= expected_rate * 1e-12),
        "acknowledged byte rate disagrees with the timed write wave",
    )?;
    let clients = catalog["clients"]
        .as_array()
        .filter(|clients| clients.len() == run.clients)
        .ok_or("invalid catalog client ledger")?;
    for (i, client) in clients.iter().enumerate() {
        let from = run.count * i / run.clients;
        let count = run.count * (i + 1) / run.clients - from;
        require(
            client["client"] == i
                && client["first"] == run.first + from as u64
                && client["port"] == ROUTERS[i % ROUTERS.len()]
                && client["offered_items"] == count
                && client["committed_items"] == count
                && client["verified_items"] == count,
            "catalog client totals disagree with the timed acknowledgements",
        )?;
    }
    let debt = catalog["repairs"]
        .as_u64()
        .ok_or("missing load repair count")?;
    if run.outage {
        let affected = run.affected_ids.len() as u64;
        require(
            affected != 0,
            "outage corpus has no keys assigned to the missing owner",
        )?;
        if debt != affected {
            return Err(format!(
                "outage repair debt: expected {affected}, observed {debt}"
            ));
        }
        require(
            code == Some(1) && value["passed"] == false,
            "outage load must retain its original failed healthy verdict",
        )?;
    } else {
        require(
            debt == 0 && code == Some(0) && value["passed"] == true,
            "healthy load failed",
        )?;
    }
    Ok(debt)
}

pub(super) struct Inventory {
    remaining: BTreeSet<String>,
    cursor: String,
    cut: Option<i64>,
}

impl Inventory {
    pub(super) fn new(run: &Run) -> Self {
        Self {
            remaining: (0..run.count)
                .map(|i| {
                    format!(
                        "{:x}",
                        corpus::digest(&corpus::payload(run.first + i as u64))
                    )
                })
                .collect(),
            cursor: "-".into(),
            cut: None,
        }
    }

    pub(super) fn cursor(&self) -> &str {
        &self.cursor
    }

    pub(super) fn observe(&mut self, page: &Value, revision: i64) -> Result<Option<i64>> {
        let cut = page["revision"]
            .as_i64()
            .filter(|&cut| cut >= revision && self.cut.is_none_or(|old| old == cut))
            .ok_or("final inventory cut drifted")?;
        self.cut = Some(cut);
        require(
            page["schema"] == "forge-quorum-inventory-v1"
                && page["kind"] == "receipts"
                && page["generation"] == 1
                && page["placement_revision"] == revision,
            "invalid final inventory identity",
        )?;
        let rows = page["entries"]
            .as_array()
            .filter(|rows| rows.len() == self.remaining.len().min(64))
            .ok_or("final inventory page size mismatch")?;
        for row in rows {
            let expected = self.remaining.pop_first().ok_or("unexpected extra row")?;
            require(
                row["sha256"] == expected
                    && row["size"] == "4096"
                    && row["mod_revision"]
                        .as_str()
                        .and_then(|value| value.parse::<i64>().ok())
                        .is_some_and(|row| revision < row && row <= cut),
                "final catalog has a missing, foreign, duplicate or invalid receipt",
            )?;
        }
        require(
            page["remaining"] == self.remaining.len(),
            "final inventory remaining count mismatch",
        )?;
        if self.remaining.is_empty() {
            require(
                page.get("next_cursor").is_some_and(Value::is_null),
                "unexpected final inventory continuation",
            )?;
            return Ok(Some(cut));
        }
        self.cursor = page["next_cursor"]
            .as_str()
            .filter(|cursor| !cursor.is_empty() && *cursor != self.cursor)
            .ok_or("missing final inventory continuation")?
            .to_owned();
        Ok(None)
    }
}

#[cfg(test)]
#[path = "receipts/tests.rs"]
mod tests;

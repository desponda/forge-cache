//! Audit the exact outputs and fixed pinned roster of the one-action Bazel trial.
use super::{File, Path, Result, Value, bounded, evidence_json, json};
use std::collections::BTreeMap;

const LIMIT: usize = 32 << 10;
const ROWS: usize = 16;
const PORTS: [u16; 3] = [19101, 19102, 19103];
const ARTIFACT: (&str, u64) = (
    "bbb10cc5eeae8eb20b4cf6474af9a94c4c1304b87d17eb23a611960db85df43c",
    134_217_728,
);
const COMPANION: (&str, u64) = (
    "3b37dfc249b1f6a13a981414097b13e374ab17df591eecb8f0b71d595e3dcfa5",
    31,
);
const OUTPUTS: &str = "aa0ef08b1df642848494537387880fe5634774e42f70bd01a3728e930e2a91f3";
const OUTPUTS_AND_EMPTY_LOG: &str =
    "01ba45c084a4499c3a05bbabd9a7cbe59b58b1e15edd3384a900b9ce5b99ef3a";
const ACTION_ROW_LIMIT: u64 = 1 << 20;
const AUX_LIMIT: u64 = 4 << 10;

#[derive(Clone, Copy)]
pub(super) enum Phase {
    Empty,
    Seeded,
}

pub(super) fn document(path: &Path) -> Result<Value> {
    let metadata = path.symlink_metadata().map_err(|error| error.to_string())?;
    if !metadata.is_file() || metadata.len() > LIMIT as u64 {
        return Err("expected a regular report of at most 32 KiB".into());
    }
    let bytes = bounded(File::open(path).map_err(|error| error.to_string())?, LIMIT)?;
    parse(&bytes)
}

fn parse(bytes: &[u8]) -> Result<Value> {
    let text = std::str::from_utf8(bytes).map_err(|error| error.to_string())?;
    evidence_json::parse(text).map_err(|error| error.to_string())
}

fn require(ok: bool, message: &'static str) -> Result<()> {
    ok.then_some(()).ok_or_else(|| message.into())
}

fn placement(row: &Value) -> Result<i64> {
    require(
        row["state"] == "active"
            && row["generation"] == 1
            && row["acks"] == 2
            && row["repairs"] == 0
            && row.get("destination") == Some(&Value::Null),
        "expected an active generation-one two-ack catalog with no repairs or destination",
    )?;
    row["revision"]
        .as_i64()
        .filter(|&revision| revision > 0)
        .ok_or_else(|| "expected a positive placement revision".into())
}

pub(super) fn health(report: &Value) -> Result<()> {
    let revision = placement(report)?;
    let rows = report
        .pointer("/groups/0/owners")
        .and_then(Value::as_array)
        .filter(|owners| owners.len() == PORTS.len())
        .ok_or("expected three pinned owner probes")?;
    let owners = PORTS
        .iter()
        .zip(rows)
        .map(|(port, row)| {
            let elapsed = row["elapsed_ms"]
                .as_u64()
                .filter(|&elapsed| elapsed <= 20_000)
                .ok_or("invalid owner probe time")?;
            Ok(json!({"port": port, "elapsed_ms": elapsed, "status": "ok"}))
        })
        .collect::<Result<Vec<_>>>()?;
    // Each ok comes from quorum-health's typed, pinned capability probe.
    // There are no owner identity fields in the public health report.
    require(
        *report
            == json!({
                "schema": "forge-quorum-health-v1",
                "state": "active",
                "revision": revision,
                "generation": 1,
                "acks": 2,
                "repairs": 0,
                "groups": [{
                    "group": 0,
                    "ports": PORTS,
                    "weight": 1,
                    "buckets": 65536,
                    "owners": owners,
                    "responding_members": 3,
                    "status": "full",
                }],
                "destination": null,
            }),
        "health does not confirm the exact ordered pinned owner roster",
    )
}

fn decimal(row: &Value, field: &str) -> Result<u64> {
    let text = row[field]
        .as_str()
        .ok_or_else(|| format!("missing {field}"))?;
    text.parse::<u64>()
        .ok()
        .filter(|value| value.to_string() == text)
        .ok_or_else(|| format!("invalid canonical decimal {field}"))
}

fn page<'a>(value: &'a Value, kind: &str, placement: i64) -> Result<(i64, &'a [Value])> {
    require(
        value["schema"] == "forge-quorum-inventory-v1"
            && value["kind"] == kind
            && value["generation"] == 1
            && value["placement_revision"].as_i64() == Some(placement)
            && value["remaining"] == 0
            && value.get("next_cursor") == Some(&Value::Null),
        "expected a complete inventory for the same placement",
    )?;
    let cut = value["revision"]
        .as_i64()
        .filter(|&cut| cut >= placement)
        .ok_or("inventory revision precedes placement")?;
    let entries = value["entries"]
        .as_array()
        .filter(|entries| entries.len() <= ROWS)
        .ok_or("expected a bounded inventory row list")?;
    Ok((cut, entries))
}

fn identity(value: &Value, origin: u64, cut: u64) -> Result<(&str, u64, u64)> {
    let hash = value["sha256"]
        .as_str()
        .filter(|hash| {
            hash.len() == 64
                && hash
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        })
        .ok_or("invalid inventory SHA-256")?;
    let revision = decimal(value, "mod_revision")?;
    require(
        (origin + 1..=cut).contains(&revision),
        "row revision outside the inventory cut",
    )?;
    Ok((hash, decimal(value, "size")?, revision))
}

fn closure(row: &Value) -> Result<()> {
    let result = decimal(row, "result_bytes")?;
    let charged = decimal(row, "charged_bytes")?;
    require(
        result > 0
            && result == charged
            && charged <= ACTION_ROW_LIMIT
            && decimal(row, "record_bytes")? == charged + 33,
        "expected the bounded flat action row",
    )?;
    let shape = (
        row["dependency_count"].as_u64(),
        row["closure_sha256"].as_str(),
    );
    require(
        decimal(row, "dependency_bytes")? == ARTIFACT.1 + COMPANION.1
            && matches!(
                shape,
                (Some(2), Some(OUTPUTS)) | (Some(3), Some(OUTPUTS_AND_EMPTY_LOG))
            ),
        "action closure does not bind the exact fixture outputs",
    )
}

pub(super) fn action(
    phase: Phase,
    status: &Value,
    receipts: &Value,
    actions: &Value,
) -> Result<Value> {
    let revision = placement(status)?;
    require(
        status["groups"] == json!([PORTS]),
        "wrong catalog owner roster",
    )?;
    require(
        status["aborts"] == 0
            && status.get("weight") == Some(&Value::Null)
            && status.get("worker_revision") == Some(&Value::Null)
            && status.get("rebuilding_slot").is_none()
            && status.get("receipt_serial").is_none()
            && status.get("marked_receipts").is_none(),
        "unexpected catalog maintenance state",
    )?;
    let (cut, cas) = page(receipts, "receipts", revision)?;
    let (ac_cut, ac) = page(actions, "actions", revision)?;
    require(cut == ac_cut, "receipt and action inventory cuts differ")?;
    require(
        status["objects"].as_u64() == Some(cas.len() as u64)
            && status["actions"].as_u64() == Some(ac.len() as u64),
        "catalog rows differ from usage",
    )?;
    let mut blobs = BTreeMap::new();
    for row in cas {
        let (hash, size, published) = identity(row, revision as u64, cut as u64)?;
        require(size > 0 && size <= ARTIFACT.1, "invalid receipt size")?;
        require(
            blobs.insert(hash, (size, published)).is_none(),
            "duplicate receipt digest",
        )?;
    }
    match phase {
        Phase::Empty => require(
            blobs.is_empty() && ac.is_empty(),
            "catalog was already populated",
        )?,
        Phase::Seeded => {
            let (artifact_size, artifact_revision) =
                blobs.remove(ARTIFACT.0).ok_or("missing artifact receipt")?;
            let (companion_size, companion_revision) = blobs
                .remove(COMPANION.0)
                .ok_or("missing companion receipt")?;
            require(
                artifact_size == ARTIFACT.1 && companion_size == COMPANION.1,
                "expected both exact output receipt sizes",
            )?;
            let [row] = ac else {
                return Err("expected exactly one action row".into());
            };
            let (hash, size, published) = identity(row, revision as u64, cut as u64)?;
            require(size <= i64::MAX as u64, "invalid action digest size")?;
            closure(row)?;
            // The fixed catalog cannot replace a dependency receipt.
            // Publish can only follow observation of both receipts.
            require(
                artifact_revision.max(companion_revision) < published,
                "action was published before both output receipts",
            )?;
            if !blobs.is_empty() {
                // Bazel may upload the Action and Command protos in addition
                // to the outputs. Inventory binds the Action blob to the AC
                // key. It exposes no Command digest, so permit at most one
                // small auxiliary record alongside that exact Action.
                require(
                    (1..=AUX_LIMIT).contains(&size)
                        && blobs.remove(hash).is_some_and(|(bytes, _)| bytes == size)
                        && blobs.len() <= 1
                        && blobs.values().all(|&(bytes, _)| bytes <= AUX_LIMIT),
                    "unexpected auxiliary receipts outside the single Bazel action",
                )?;
            }
        }
    }
    Ok(json!({"placement_revision": revision, "receipts": cas, "actions": ac}))
}

#[cfg(test)]
#[path = "large/tests.rs"]
mod tests;

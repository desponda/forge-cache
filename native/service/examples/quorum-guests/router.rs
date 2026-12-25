use super::{Phase, Result, lower_hex, require};
use serde_json::{Value, json};

const A: u64 = 19_000;
const B: u64 = 19_001;
const COMPANION: u64 = 1 << 31;

pub(super) struct Audit {
    pub config: String,
    pub revision: u64,
    pub race: Option<Value>,
}

fn json_row(line: &str) -> Result<Value> {
    serde_json::from_str(line).map_err(|_| "expected a complete JSON receipt".into())
}

fn take<'a>(remaining: &mut std::slice::Iter<'_, &'a str>) -> Result<&'a str> {
    remaining
        .next()
        .copied()
        .ok_or_else(|| "missing router evidence".into())
}

fn marker(remaining: &mut std::slice::Iter<'_, &str>, expected: &str) -> Result<()> {
    require(
        take(remaining)? == expected,
        &format!("expected {expected}"),
    )
}

fn logical_bytes(first: u64, count: u64) -> u64 {
    // The published v1 probe counts distinct file, stdout and stderr bytes.
    (first..first + count)
        .map(|id| 64 + (id % 9) * 4093 + (128 << 10) + 17 + (id % 7) * 8191 + 73 + (id % 5) * 131)
        .sum()
}

pub(super) fn probe(
    remaining: &mut std::slice::Iter<'_, &str>,
    mode: &str,
    port: u64,
    first: u64,
    count: u64,
) -> Result<()> {
    let mut row = json_row(take(remaining)?)?;
    let retryable = row
        .as_object_mut()
        .and_then(|object| object.remove("retryable_presence_probes"))
        .and_then(|value| value.as_u64())
        .ok_or("missing retryable presence count")?;
    let (verified, missing, refused, reads, retry_limit) = match mode {
        "seed" | "verify" => (count, 0, None, 0, 0),
        "missing" => (0, count, None, 0, 0),
        "unavailable" => (0, 0, Some(first), count, 0),
        "read-only" => (count, 0, Some(COMPANION + first), 0, 4 * count),
        _ => unreachable!(),
    };
    let writes = if refused.is_some() { count } else { 0 };
    require(
        retryable <= retry_limit,
        "unexpected retryable presence count",
    )?;
    require(
        row == json!({
            "schema": "forge-quorum-probe-v1",
            "mode": mode,
            "port": port,
            "first": first,
            "count": count,
            "verified_records": verified,
            "verified_bytes": logical_bytes(first, verified),
            "missing_records": missing,
            "refused_first": refused,
            "refused_blob_writes": 3 * writes,
            "refused_action_updates": writes,
            "refused_action_reads": reads,
        }),
        &format!("incorrect {mode} receipt on port {port} for {first}+{count}"),
    )
}

pub(super) fn owner_audit(line: &str, first: u64) -> Result<String> {
    let row = json_row(line)?;
    let identity = row["owner_identity"]
        .as_str()
        .filter(|identity| {
            identity.len() == 64
                && identity.bytes().all(lower_hex)
                && identity.bytes().any(|byte| byte != b'0')
        })
        .ok_or("missing or invalid direct owner pin")?;
    require(
        row == json!({
            "schema": "forge-quorum-probe-v1",
            "mode": "owner-audit",
            "port": 19_090,
            "owner_identity": identity,
            "first": first,
            "count": 24,
            "verified_records": 24,
            "verified_blobs": 72,
            "verified_bytes": logical_bytes(first, 24),
            "missing_actions": 24,
        }),
        "incorrect direct physical owner audit",
    )?;
    Ok(identity.to_owned())
}

fn audit(remaining: &mut std::slice::Iter<'_, &str>) -> Result<u64> {
    let row = json_row(take(remaining)?)?;
    let revision = row["revision"]
        .as_u64()
        .filter(|&value| value != 0)
        .ok_or("missing catalog audit revision")?;
    require(
        row == json!({
            "revision": revision,
            "records": 24,
            "blob_keys": 72,
            "action_keys": 24,
            "action_bytes": 5620,
        }),
        "incorrect pre-race catalog audit",
    )?;
    Ok(revision)
}

fn race(remaining: &mut std::slice::Iter<'_, &str>) -> Result<Value> {
    let row = json_row(take(remaining)?)?;
    let first = row["first_router_action_wins"]
        .as_u64()
        .ok_or("missing first router wins")?;
    let second = row["second_router_action_wins"]
        .as_u64()
        .ok_or("missing second router wins")?;
    let retries = row["contention_retries"]
        .as_u64()
        .ok_or("missing race retry count")?;
    // Four three-RPC publications, one initial overwrite and two final
    // overwrites allow at most two contention retries per RPC per round.
    require(
        first.checked_add(second) == Some(8) && retries <= 8 * 15 * 2,
        "invalid race totals",
    )?;
    require(
        row == json!({
            "schema": "forge-quorum-probe-v1",
            "mode": "race",
            "port": A,
            "second_port": B,
            "count": 8,
            "record_starts": [10_000, 20_000, 30_000],
            "verified_records": 24,
            "agreed_actions": 8,
            "first_router_action_wins": first,
            "second_router_action_wins": second,
            "contention_retries": retries,
        }),
        "incorrect reopened router race receipt",
    )?;
    Ok(row)
}

pub(super) fn check(events: &[&str], phase: Phase) -> Result<Audit> {
    let mut config = None;
    let mut before_probe = true;
    let mut ordinary = Vec::new();
    for &line in events {
        if let Some(hash) = line.strip_prefix("CONFIG_SHA256=") {
            require(
                before_probe
                    && config.is_none()
                    && hash.len() == 64
                    && hash.bytes().all(lower_hex)
                    && hash.bytes().any(|value| value != b'0'),
                "invalid, late or duplicate configuration fingerprint",
            )?;
            config = Some(hash.to_owned());
        } else {
            before_probe &= !line.starts_with('{');
            ordinary.push(line);
        }
    }
    let config = config.ok_or("missing configuration fingerprint")?;
    let mut evidence = ordinary.iter();
    marker(&mut evidence, "ROUTER_READY port=19000")?;
    marker(&mut evidence, "ROUTER_READY port=19001")?;
    if phase.fresh() {
        probe(&mut evidence, "seed", A, 0, 12)?;
        probe(&mut evidence, "verify", B, 0, 12)?;
        marker(&mut evidence, "REQUEST_DOWN1")?;
        probe(&mut evidence, "seed", A, 12, 12)?;
        probe(&mut evidence, "verify", B, 0, 24)?;
        marker(&mut evidence, "ROUTER_READY port=19000")?;
        probe(&mut evidence, "verify", A, 0, 24)?;
        marker(&mut evidence, "REQUEST_DOWN2")?;
        probe(&mut evidence, "unavailable", A, 24, 4)?;
        marker(&mut evidence, "REQUEST_RESTORE")?;
        probe(&mut evidence, "missing", B, 24, 4)?;
        probe(&mut evidence, "verify", B, 0, 24)?;
        marker(&mut evidence, "REQUEST_OWNER_STOP")?;
        probe(&mut evidence, "read-only", A, 0, 24)?;
        marker(&mut evidence, "REQUEST_OWNER_RESTORE")?;
    }
    for port in [A, B] {
        probe(&mut evidence, "verify", port, 0, 24)?;
        probe(&mut evidence, "missing", port, 24, 4)?;
        probe(&mut evidence, "missing", port, COMPANION, 24)?;
    }
    let revision = audit(&mut evidence)?;
    let race = if phase.fresh() {
        None
    } else {
        Some(race(&mut evidence)?)
    };
    marker(
        &mut evidence,
        &format!("ROUTER_COMPLETE phase={}", phase.name()),
    )?;
    require(evidence.next().is_none(), "extra router evidence")?;
    Ok(Audit {
        config,
        revision,
        race,
    })
}

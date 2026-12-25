use super::{Phase, Result, lower_hex, require};
use serde_json::{Value, json};

const A: u64 = 19_000;
const B: u64 = 19_001;
const COMPANION: u64 = 1 << 31;
pub(super) const RACE_STARTS: [u64; 3] = [10_000, 20_000, 30_000];
pub(super) const RACE_ROUNDS: u64 = 8;
const RACE_WRITES_PER_ROUND: u64 = 12;
const ROUTER_PORTS: [u64; 2] = [A, B];

pub(super) struct Audit {
    pub config: String,
    pub revision: u64,
    pub pins: [String; 3],
    pub race: Option<Value>,
    pub post_race: Option<Value>,
}

fn json_row(line: &str) -> Result<Value> {
    super::evidence::parse(line).map_err(|e| format!("expected a complete JSON receipt: {e}"))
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

fn pin(value: &Value) -> Result<&str> {
    value
        .as_str()
        .filter(|pin| {
            pin.len() == 64 && pin.bytes().all(lower_hex) && pin.bytes().any(|byte| byte != b'0')
        })
        .ok_or_else(|| "missing or invalid owner pin".into())
}

pub(super) fn owner_audit(line: &str, first: u64, count: u64) -> Result<String> {
    let row = json_row(line)?;
    let identity = pin(&row["owner_identity"])?;
    require(
        row == json!({
            "schema": "forge-quorum-probe-v1",
            "mode": "owner-audit",
            "port": 19_090,
            "owner_identity": identity,
            "first": first,
            "count": count,
            "verified_records": count,
            "verified_blobs": 3 * count,
            "verified_bytes": logical_bytes(first, count),
            "missing_actions": count,
        }),
        "incorrect direct physical owner audit",
    )?;
    Ok(identity.to_owned())
}

fn audit(remaining: &mut std::slice::Iter<'_, &str>, config: &str) -> Result<(u64, [String; 3])> {
    let row = json_row(take(remaining)?)?;
    let revision = row["revision"]
        .as_u64()
        .filter(|&value| value != 0)
        .ok_or("missing catalog audit revision")?;
    let pins = row["owner_pins"]
        .as_array()
        .ok_or("missing configured owner pins")?;
    let [a, b, c] = pins.as_slice() else {
        return Err("expected three configured owner pins".into());
    };
    let pins = [pin(a)?, pin(b)?, pin(c)?];
    require(
        pins[0] != pins[1] && pins[1] != pins[2] && pins[0] != pins[2],
        "duplicate configured owner pin",
    )?;
    require(
        row == json!({
            "revision": revision,
            "records": 24,
            "blob_keys": 72,
            "action_keys": 24,
            "action_bytes": 5620,
            "config_sha256": config,
            "owner_pins": pins,
        }),
        "incorrect pre-race catalog audit",
    )?;
    Ok((revision, pins.map(str::to_owned)))
}

fn audit_after_race(
    remaining: &mut std::slice::Iter<'_, &str>,
    config: &str,
    pins: &[String; 3],
    previous: u64,
    race: &Value,
) -> Result<Value> {
    let row = json_row(take(remaining)?)?;
    let winner_rows = row["race_winners"]
        .as_array()
        .ok_or("missing catalog race winners")?;
    require(
        winner_rows.len() == RACE_ROUNDS as usize,
        "wrong number of catalog race winners",
    )?;
    for (index, port) in ROUTER_PORTS.into_iter().enumerate() {
        require(
            race["router_winners"][index].as_array() == Some(winner_rows),
            &format!("router {port} winners disagree with catalog round order"),
        )?;
    }
    let mut action_bytes = 5620;
    for (round, winner) in winner_rows.iter().enumerate() {
        let index = match winner.as_u64() {
            Some(1) => 0,
            Some(2) => 1,
            _ => return Err("catalog race winner must be router 1 or 2".into()),
        };
        let id = RACE_STARTS[index] + round as u64;
        // All other protobuf fields and lengths contribute a fixed 230 bytes.
        let varint_bytes = |n: u64| u64::from(n.ilog2() / 7) + 1;
        action_bytes +=
            230 + varint_bytes(64 + (id % 9) * 4093) + varint_bytes(73 + (id % 5) * 131);
    }
    // Each round adds nine unique blob publications and three action mutations.
    let revision = previous
        .checked_add(RACE_ROUNDS * RACE_WRITES_PER_ROUND)
        .ok_or("post-race catalog revision overflow")?;
    require(
        row == json!({
            "revision": revision,
            "records": 48,
            "blob_keys": 144,
            "action_keys": 32,
            "action_bytes": action_bytes,
            "config_sha256": config,
            "owner_pins": pins,
            "race_winners": winner_rows,
        }),
        "incorrect post-race catalog audit",
    )?;
    Ok(row)
}

fn winner_totals(sequence: &Value) -> Result<[u64; 2]> {
    let winners = sequence
        .as_array()
        .ok_or("expected an ordered winner sequence")?;
    require(
        winners.len() == RACE_ROUNDS as usize,
        "wrong number of routed race winners",
    )?;
    let mut counts = [0; 2];
    for value in winners {
        match value.as_u64() {
            Some(1) => counts[0] += 1,
            Some(2) => counts[1] += 1,
            _ => return Err("routed race winner must be router 1 or 2".into()),
        }
    }
    Ok(counts)
}

fn race(remaining: &mut std::slice::Iter<'_, &str>) -> Result<Value> {
    let row = json_row(take(remaining)?)?;
    let observed = row["router_winners"]
        .as_array()
        .ok_or("missing ordered router winners")?;
    let [first, second] = observed.as_slice() else {
        return Err("expected winner sequences for two routers".into());
    };
    let totals = winner_totals(first)?;
    let retries = row["contention_retries"]
        .as_u64()
        .ok_or("missing race retry count")?;
    // Four three-RPC publications, one initial overwrite and two final
    // overwrites allow at most two contention retries per RPC per round.
    require(
        totals == winner_totals(second)? && retries <= RACE_ROUNDS * 15 * 2,
        "invalid race totals",
    )?;
    require(
        row == json!({
            "schema": "forge-quorum-probe-v1",
            "mode": "race",
            "port": A,
            "second_port": B,
            "count": RACE_ROUNDS,
            "record_starts": RACE_STARTS,
            "verified_records": 3 * RACE_ROUNDS,
            "agreed_actions": RACE_ROUNDS,
            "first_router_action_wins": totals[0],
            "second_router_action_wins": totals[1],
            "router_winners": observed,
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
    for port in ROUTER_PORTS {
        probe(&mut evidence, "verify", port, 0, 24)?;
        probe(&mut evidence, "missing", port, 24, 4)?;
        probe(&mut evidence, "missing", port, COMPANION, 24)?;
    }
    let (revision, pins) = audit(&mut evidence, &config)?;
    let (race, post_race) = if phase.fresh() {
        (None, None)
    } else {
        let race = race(&mut evidence)?;
        let post_race = audit_after_race(&mut evidence, &config, &pins, revision, &race)?;
        (Some(race), Some(post_race))
    };
    marker(
        &mut evidence,
        &format!("ROUTER_COMPLETE phase={}", phase.name()),
    )?;
    require(evidence.next().is_none(), "extra router evidence")?;
    Ok(Audit {
        config,
        revision,
        pins,
        race,
        post_race,
    })
}

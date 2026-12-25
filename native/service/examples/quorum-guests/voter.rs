use super::{Phase, Result, require};
use serde_json::{Value, json};

fn centiseconds(field: &str, prefix: &str) -> Result<u64> {
    let text = field
        .strip_prefix(prefix)
        .ok_or("missing voter exit timestamp")?;
    let (seconds, fraction) = text.split_once('.').ok_or("invalid voter uptime format")?;
    require(
        !seconds.is_empty()
            && (seconds == "0" || !seconds.starts_with('0'))
            && seconds.bytes().all(|value| value.is_ascii_digit())
            && fraction.len() == 2
            && fraction.bytes().all(|value| value.is_ascii_digit()),
        "invalid voter uptime format",
    )?;
    let seconds: u64 = seconds.parse().map_err(|_| "voter uptime out of range")?;
    let fraction: u64 = fraction.parse().map_err(|_| "voter uptime out of range")?;
    seconds
        .checked_mul(100)
        .and_then(|ticks| ticks.checked_add(fraction))
        .ok_or_else(|| "voter uptime out of range".into())
}

fn exit(line: &str, slot: usize, kill: bool, previous: u64) -> Result<(u64, Value)> {
    let mut words = line.split(' ');
    let [
        Some("VOTER_EXIT"),
        Some(voter),
        Some(signal),
        Some(status),
        Some(start),
        Some(end),
        None,
    ] = std::array::from_fn(|_| words.next())
    else {
        return Err("missing or malformed VOTER_EXIT row".into());
    };
    require(voter == format!("slot={slot}"), "voter exit slot mismatch")?;
    let (expected, accepted, limit) = if kill {
        ("KILL", &["status=137"][..], 500)
    } else {
        ("TERM", &["status=0", "status=143"][..], 1800)
    };
    require(
        signal.strip_prefix("signal=") == Some(expected),
        "unexpected voter exit signal",
    )?;
    require(accepted.contains(&status), "unexpected voter exit status")?;
    let status: u64 = status["status=".len()..].parse().expect("validated status");
    let start = centiseconds(start, "start=")?;
    let end = centiseconds(end, "end=")?;
    require(
        start >= previous && end >= start,
        "voter exit uptime regressed",
    )?;
    let elapsed = end - start;
    require(elapsed <= limit, "voter exit exceeded its signal budget")?;
    Ok((
        end,
        json!({
            "slot": slot, "signal": expected, "status": status,
            "start_centiseconds": start, "end_centiseconds": end, "elapsed_ms": elapsed * 10,
        }),
    ))
}

pub(super) fn check(events: &[&str], phase: Phase, slot: usize) -> Result<Vec<Value>> {
    let ready = format!("VOTER_READY slot={slot}");
    let finished = format!("VOTER_FINISHED slot={slot}");
    let events = events
        .strip_prefix(&[ready.as_str()])
        .ok_or("missing voter readiness")?;
    let mut stops = Vec::with_capacity(2);
    let (term, last, previous) = if phase.fresh() && slot < 3 {
        let [kill, down, rejoined, term, last] = events else {
            return Err("unexpected voter transition; expected KILL and TERM exit receipts".into());
        };
        let (end, evidence) = exit(kill, slot, true, 0)?;
        require(
            *down == format!("VOTER_DOWN slot={slot}")
                && *rejoined == format!("VOTER_REJOINED slot={slot}"),
            "unexpected voter loss or rejoin marker",
        )?;
        stops.push(evidence);
        (*term, *last, end)
    } else {
        let [term, last] = events else {
            return Err("unexpected voter transition; expected TERM exit receipt".into());
        };
        (*term, *last, 0)
    };
    let (_, evidence) = exit(term, slot, false, previous)?;
    require(last == finished, "missing voter completion")?;
    stops.push(evidence);
    Ok(stops)
}

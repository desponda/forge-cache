//! Human-readable view of an already fenced capacity observation.
use super::Observation;
use crate::frontend::cluster::placement::MAX_GROUPS;
use serde_json::Value;
use std::{fmt::Write, io};

const MAX_REPORT: usize = 16 << 10;

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid quorum capacity observation",
    )
}

fn number(value: &Value) -> io::Result<u64> {
    value.as_u64().ok_or_else(invalid)
}

fn decimal(value: &Value) -> io::Result<u64> {
    value
        .as_str()
        .and_then(|s| s.parse().ok())
        .ok_or_else(invalid)
}

fn optional_decimal(value: &Value) -> io::Result<Option<u64>> {
    if value.is_null() {
        Ok(None)
    } else {
        decimal(value).map(Some)
    }
}

fn sample(value: Option<u64>) -> String {
    value.map_or_else(|| "unknown".into(), |n| format!("{n} B"))
}

struct Quota {
    used: u64,
    limit: u64,
    remaining: u64,
}

impl Quota {
    fn read(value: &Value) -> io::Result<Self> {
        let used = decimal(&value["used"])?;
        let limit = decimal(&value["limit"])?;
        let remaining = decimal(&value["remaining"])?;
        if limit.checked_sub(used) != Some(remaining) {
            return Err(invalid());
        }
        Ok(Self {
            used,
            limit,
            remaining,
        })
    }
}

#[derive(Default)]
struct Findings {
    exhausted: bool,
    pin_mismatch: bool,
}

fn group(
    text: &mut String,
    group: &Value,
    index: usize,
    role: &str,
    findings: &mut Findings,
) -> io::Result<()> {
    let owners = group["owners"].as_array().ok_or_else(invalid)?;
    let [first, second, third] = owners.as_slice() else {
        return Err(invalid());
    };
    if number(&group["group"])? != index as u64 {
        return Err(invalid());
    }
    let weight = number(&group["weight"])?;
    let buckets = number(&group["buckets"])?;
    writeln!(
        text,
        "Group {index} ({role}), weight {weight}, buckets {buckets}:"
    )
    .unwrap();

    let quotas = &group["quota_headroom"];
    if quotas.is_null() {
        writeln!(text, "  Group quota minima: unknown").unwrap();
    } else {
        writeln!(
            text,
            "  Group quota minima: {} B, {} objects, {} parts",
            decimal(&quotas["bytes"])?,
            decimal(&quotas["objects"])?,
            decimal(&quotas["parts"])?,
        )
        .unwrap();
    }
    let filesystem = &group["filesystem_available_bytes"];
    if filesystem.is_null() {
        writeln!(text, "  Group filesystem samples: incomplete").unwrap();
    } else {
        writeln!(
            text,
            "  Group filesystem minima: payload {} B, index {} B",
            decimal(&filesystem["payload"])?,
            decimal(&filesystem["index"])?,
        )
        .unwrap();
    }

    for owner in [first, second, third] {
        let port = u16::try_from(number(&owner["port"])?).map_err(|_| invalid())?;
        let capacity = &owner["capacity"];
        let status = match owner["status"].as_str() {
            Some("ok") => "pinned sample",
            Some("identity_mismatch") => {
                findings.pin_mismatch = true;
                "identity mismatch"
            }
            Some("transport_error") => "transport error",
            Some("timeout") => "probe timeout",
            Some("busy") => "owner busy",
            Some("unsupported") => "capacity probe unsupported",
            Some("invalid_response") => "invalid capacity reply",
            Some("rpc_error") => "capacity RPC error",
            _ => return Err(invalid()),
        };
        if capacity.is_null() {
            if owner["status"] == "ok" {
                return Err(invalid());
            }
            writeln!(text, "  Port {port}: {status}; capacity unknown").unwrap();
            continue;
        }
        if owner["status"] != "ok" {
            return Err(invalid());
        }
        let bytes = Quota::read(&capacity["bytes"])?.remaining;
        let objects = Quota::read(&capacity["objects"])?.remaining;
        let parts = Quota::read(&capacity["parts"])?.remaining;
        let writable = capacity["segment_writable"].as_bool().ok_or_else(invalid)?;
        let payload = optional_decimal(&capacity["payload_filesystem_available_bytes"])?;
        let index = optional_decimal(&capacity["index_filesystem_available_bytes"])?;
        findings.exhausted |=
            [bytes, objects, parts].contains(&0) || payload == Some(0) || index == Some(0);
        let fence = if writable {
            ""
        } else {
            "; payload write-fenced"
        };
        writeln!(
            text,
            "  Port {port}: {status}{fence}; quota {bytes} B, {objects} objects, {parts} parts; filesystem payload {}, index {}",
            sample(payload), sample(index),
        ).unwrap();
    }
    Ok(())
}

pub(super) fn render(observation: &Observation) -> io::Result<String> {
    let report = &observation.report;
    let state = match report["state"].as_str() {
        Some(state @ ("active" | "copying" | "rebuilding")) => state,
        _ => return Err(invalid()),
    };
    let acks = number(&report["acks"])?;
    let active = report["groups"].as_array().ok_or_else(invalid)?;
    let destination = (!report["destination"].is_null()).then_some(&report["destination"]);
    if !matches!(acks, 2 | 3)
        || active.is_empty()
        || active.len() + usize::from(destination.is_some()) > MAX_GROUPS
        || (state == "copying") != destination.is_some()
        || (state == "rebuilding") != observation.rebuilding.is_some()
    {
        return Err(invalid());
    }
    let complete = if observation.complete {
        "complete"
    } else {
        "incomplete"
    };
    let mut text = String::new();
    writeln!(
        text,
        "Quorum: {state} | generation {} | CONFIG revision {} | required ACKs: {acks}",
        number(&report["generation"])?,
        number(&report["revision"])?,
    )
    .unwrap();
    writeln!(
        text,
        "Capacity observation: {complete} (owner probes, no router request)"
    )
    .unwrap();
    if let Some((slot, port)) = observation.rebuilding {
        writeln!(
            text,
            "Rebuilding owner: group {}, slot {slot}, port {port}",
            slot / 3
        )
        .unwrap();
    }

    let catalog = &report["catalog"];
    let receipts = Quota::read(&catalog["receipts"])?;
    let actions = Quota::read(&catalog["actions"])?;
    let action_bytes = Quota::read(&catalog["action_bytes"])?;
    writeln!(
        text,
        "Catalog headroom: {} receipts | {} actions | {} action B",
        receipts.remaining, actions.remaining, action_bytes.remaining,
    )
    .unwrap();
    let mut findings = Findings {
        exhausted: [
            receipts.remaining,
            actions.remaining,
            action_bytes.remaining,
        ]
        .contains(&0),
        ..Findings::default()
    };
    let (repairs, replacements_full) = if acks == 2 {
        let repairs = Quota::read(&catalog["repairs"])?;
        let replacements = Quota::read(&report["replacement_history"])?;
        let admission = if report["repair_admission"].as_bool().ok_or_else(invalid)? {
            "admission enabled"
        } else {
            "admission paused"
        };
        writeln!(
            text,
            "Pending repairs: {} / {} ({admission})",
            repairs.used, repairs.limit
        )
        .unwrap();
        writeln!(
            text,
            "Replacement history: {} / {} used ({} slots remaining)",
            replacements.used, replacements.limit, replacements.remaining
        )
        .unwrap();
        findings.exhausted |= repairs.remaining == 0;
        (repairs.used, replacements.remaining == 0)
    } else {
        writeln!(
            text,
            "Pending repairs and replacement slots: disabled in three-ACK mode"
        )
        .unwrap();
        (0, false)
    };
    for (index, active) in active.iter().enumerate() {
        group(&mut text, active, index, "active", &mut findings)?;
    }
    if let Some(destination) = destination {
        group(
            &mut text,
            destination,
            active.len(),
            "prepared destination",
            &mut findings,
        )?;
    }

    let next = if findings.pin_mismatch {
        "Verify the enrolled owner and its original volume before retrying."
    } else if !observation.complete {
        "Inspect the listed owner failures, write fences or missing filesystem samples; retry the summary."
    } else if findings.exhausted {
        "Check exhausted quotas or filesystem space before admitting more work."
    } else if state == "copying" {
        "Check live growth progress and recheck after the placement changes."
    } else if state == "rebuilding" {
        "Check rebuild progress for the recorded owner slot."
    } else if repairs != 0 {
        "Restore unavailable replicas and monitor the repair count."
    } else if replacements_full {
        "Replacement history is full; review capacity and recovery options before replacing an owner."
    } else {
        "Monitor these limits and verify service through the intended router endpoint."
    };
    writeln!(text, "Next: {next}").unwrap();
    if text.len() > MAX_REPORT {
        return Err(invalid());
    }
    Ok(text)
}

#[cfg(test)]
mod tests;

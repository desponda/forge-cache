//! Receipts for the combined Bazel replacement and weighted append replay.
use super::placement::{CopyFloor, GROWTH, REPLACEMENT, STATIONARY_OBJECTS};
use crate::evidence::Result;
use forge_service::store::{OBJECT_LIMIT, RepairSnapshot};
use serde_json::{Value, json};
use std::collections::BTreeSet;

const MAX_REPORT: usize = 4096;
const OWNER_OBJECTS: u64 = 65_536;
const ACTIONS: u64 = 8;

fn bounded(out: &str) -> Result<&str> {
    if out.len() > MAX_REPORT {
        return Err("recovery receipt exceeds 4 KiB".into());
    }
    Ok(out.trim_ascii())
}

fn fields<'a, const N: usize>(out: &'a str, keys: [&str; N]) -> Result<[&'a str; N]> {
    let out = bounded(out)?;
    if out.lines().count() != 1 {
        return Err("expected one recovery receipt line".into());
    }
    let mut values = [""; N];
    for field in out.split_ascii_whitespace() {
        let (key, value) = field.split_once('=').ok_or("malformed recovery field")?;
        let index = keys
            .iter()
            .position(|&name| name == key)
            .ok_or_else(|| format!("unexpected recovery field {key}"))?;
        if value.is_empty() || !values[index].is_empty() {
            return Err(format!("empty or duplicate recovery field {key}"));
        }
        values[index] = value;
    }
    if let Some(index) = values.iter().position(|value| value.is_empty()) {
        return Err(format!("missing recovery field {}", keys[index]));
    }
    Ok(values)
}

fn count(value: &str) -> Result<u64> {
    if !value.bytes().all(|byte| byte.is_ascii_digit()) || value.len() > 1 && value.starts_with('0')
    {
        return Err("noncanonical recovery count".into());
    }
    value.parse().map_err(|_| "invalid recovery count".into())
}

pub(super) fn begin(out: &str) -> Result<String> {
    let [op, generation, state] = fields(out, ["operation", "generation", "state"])?;
    if count(op)? == 0 || generation != "1" || state != "masked" {
        return Err("expected a masked replacement at generation 1".into());
    }
    Ok(op.to_owned())
}

pub(super) fn committed(out: &str, op: &str) -> Result<()> {
    let [
        operation,
        generation,
        state,
        scanned,
        objects,
        writes,
        bytes,
        survivor_copies,
        debt,
        debt_copies,
        actions,
    ] = fields(
        out,
        [
            "operation",
            "generation",
            "state",
            "scanned",
            "objects",
            "writes",
            "bytes",
            "survivor_copies",
            "debt",
            "debt_copies",
            "actions",
        ],
    )?;
    if count(operation)? == 0
        || operation != op
        || generation != "2"
        || state != "committed"
        || count(actions)? != ACTIONS
    {
        return Err(
            "expected the same replacement committed at generation 2 with eight audited actions"
                .into(),
        );
    }
    let (scanned, objects, writes) = (count(scanned)?, count(objects)?, count(writes)?);
    let debt = count(debt)?;
    if !(REPLACEMENT.objects..=objects).contains(&writes)
        || objects > OWNER_OBJECTS
        || !(objects..=2 * OWNER_OBJECTS).contains(&scanned)
        || count(survivor_copies)? > objects
        || debt > RepairSnapshot::CAPACITY
        || count(debt_copies)? > 2 * debt
    {
        return Err("inconsistent replacement object, copy or debt counts".into());
    }
    if !copy_bytes(writes, count(bytes)?, REPLACEMENT) {
        return Err("inconsistent replacement copy bytes".into());
    }
    Ok(())
}

pub(super) fn debt(out: &str, generation: u64, groups: usize) -> Result<u64> {
    if generation == 0 || !(1..=8).contains(&groups) {
        return Err("invalid expected repair layout".into());
    }
    let out = bounded(out)?;
    let report: Value =
        serde_json::from_str(out).map_err(|err| format!("invalid repair status: {err}"))?;
    // The CLI emits compact JSON. Require that representation so a repeated
    // key cannot disappear while decoding into a Value.
    if serde_json::to_string(&report).map_err(|e| e.to_string())? != out {
        return Err("expected canonical repair status JSON with unique fields".into());
    }
    let entries = report["entries"]
        .as_u64()
        .ok_or("invalid repair entry total")?;
    let bytes = report["logical_bytes"]
        .as_u64()
        .ok_or("invalid repair byte total")?;
    let capacity = RepairSnapshot::CAPACITY;
    // At most one row can name the canonical empty object.
    if entries > capacity
        || !(entries.saturating_sub(1)..=entries * OBJECT_LIMIT as u64).contains(&bytes)
    {
        return Err("repair byte or entry total exceeds the ledger bounds".into());
    }
    let expected_groups: Vec<_> = (0..groups)
        .map(|group| {
            let (entries, bytes) = if group == 0 { (entries, bytes) } else { (0, 0) };
            json!({ "group": group, "entries": entries, "logical_bytes": bytes })
        })
        .collect();
    let expected = json!({
        "version": 1, "generation": generation.to_string(), "capacity": capacity,
        "entries": entries, "logical_bytes": bytes, "groups": expected_groups,
    });
    if report != expected {
        return Err(
            "repair status differs from the expected generation, layout or group-zero debt".into(),
        );
    }
    Ok(entries)
}

pub(super) fn growth(out: &str, inspect: &str, ports: [u16; 9]) -> Result<()> {
    let [generation, scanned, moved, bytes, writes, actions] = fields(
        out,
        [
            "generation",
            "scanned",
            "moved",
            "bytes",
            "writes",
            "actions",
        ],
    )?;
    if generation != "3" || count(actions)? != ACTIONS {
        return Err("expected live growth to publish generation 3 and audit eight actions".into());
    }
    let (scanned, moved) = (count(scanned)?, count(moved)?);
    // This replay starts an empty incoming triple and finishes all build
    // uploads before growth. Each moved object requires three owner writes.
    if !(GROWTH.objects..=OWNER_OBJECTS).contains(&moved)
        || !(moved + STATIONARY_OBJECTS..=6 * OWNER_OBJECTS).contains(&scanned)
        || count(writes)? != 3 * moved
        || !copy_bytes(moved, count(bytes)?, GROWTH)
    {
        return Err(
            "inconsistent live growth objects, bytes or copies to the three new owners".into(),
        );
    }
    if ports.contains(&0) || ports.into_iter().collect::<BTreeSet<_>>().len() != ports.len() {
        return Err("expected nine distinct nonzero owner ports".into());
    }
    let mut lines = bounded(inspect)?.lines();
    if lines.next() != Some("generation=3") {
        return Err("inspection did not report generation 3".into());
    }
    for (group, ([a, b, c], weight)) in ports.as_chunks::<3>().0.iter().zip([1, 1, 2]).enumerate() {
        let buckets = 16_384 * weight;
        let expected = format!("group={group} ports={a},{b},{c} weight={weight} buckets={buckets}");
        if lines.next() != Some(expected.as_str()) {
            return Err(format!("inspection differs from {expected}"));
        }
    }
    if lines.next().is_some() {
        return Err("unexpected additional cluster inspection row".into());
    }
    Ok(())
}

fn copy_bytes(objects: u64, bytes: u64, floor: CopyFloor) -> bool {
    // Callers have already bounded objects. An object may span many chunks;
    // the receipt accounts for logical CAS bytes and acknowledged copies.
    let extra = objects - floor.objects;
    // Distinct extra digests can contribute one canonical zero-byte object.
    (floor.bytes + extra.saturating_sub(1)..=floor.bytes + extra * OBJECT_LIMIT as u64)
        .contains(&bytes)
}

#[cfg(test)]
#[path = "checks/tests.rs"]
mod tests;

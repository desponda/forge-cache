//! Validate saved owner upload receipts and compare matched device observations.
mod device_cost;
use crate::{Result, block::Snapshot, sample::IO, workload::FRAGMENTS};
pub(super) use device_cost::run as cost;
use rustix::fs::{Mode, OFlags, open};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{ffi::OsString, fs::File, io::Read, path::Path};

const LIMIT: u64 = 512 << 10;
const COUNT: usize = 3200;
const OBJECT: u64 = 131_072;
const BYTES: u64 = COUNT as u64 * OBJECT;
const WINDOW: usize = 128;
const USAGE: &str =
    "audit-fresh BASE_JSON BASE_OWNER_SHA256 CANDIDATE_JSON CANDIDATE_OWNER_SHA256 KERNEL";

fn check(condition: bool, error: &'static str) -> Result<()> {
    if condition { Ok(()) } else { Err(error.into()) }
}

fn sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn number(value: &Value, field: &str) -> Result<u64> {
    value[field]
        .as_u64()
        .ok_or_else(|| format!("expected unsigned {field}").into())
}

fn array<'a>(value: &'a Value, len: usize, field: &str) -> Result<&'a [Value]> {
    value[field]
        .as_array()
        .filter(|rows| rows.len() == len)
        .map(Vec::as_slice)
        .ok_or_else(|| format!("expected {len} entries in {field}").into())
}

// serde_json keeps the last value of a repeated key. Count lexical members
// after syntax validation to catch duplicates even in ignored nested fields.
fn lexical_members(input: &[u8]) -> usize {
    let mut input = input.iter().copied().peekable();
    let mut count = 0;
    while let Some(byte) = input.next() {
        if byte != b'"' {
            continue;
        }
        while let Some(byte) = input.next() {
            match byte {
                b'\\' => {
                    input.next();
                }
                b'"' => break,
                _ => {}
            }
        }
        while input.peek().is_some_and(u8::is_ascii_whitespace) {
            input.next();
        }
        count += usize::from(input.peek() == Some(&b':'));
    }
    count
}

fn parsed_members(value: &Value) -> usize {
    match value {
        Value::Object(object) => object.len() + object.values().map(parsed_members).sum::<usize>(),
        Value::Array(array) => array.iter().map(parsed_members).sum(),
        _ => 0,
    }
}

fn parse(input: &[u8]) -> Result<Value> {
    check(input.len() as u64 <= LIMIT, "fresh receipt exceeds 512 KiB")?;
    let value = serde_json::from_slice(input)?;
    check(
        lexical_members(input) == parsed_members(&value),
        "repeated JSON object member",
    )?;
    Ok(value)
}

fn load(path: &Path) -> Result<(Value, String)> {
    let file = File::from(open(
        path,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::empty(),
    )?);
    check(
        file.metadata()?.is_file(),
        "expected a regular receipt file",
    )?;
    let mut bytes = Vec::new();
    file.take(LIMIT + 1).read_to_end(&mut bytes)?;
    let value = parse(&bytes)?;
    Ok((value, format!("{:x}", Sha256::digest(bytes))))
}

fn timing(row: &Value) -> Result<()> {
    let timing = &row["timing"];
    let windows = array(timing, COUNT / WINDOW, "windows")?;
    let mut upload = 0u64;
    let mut prepared = 0u64;
    for (index, window) in windows.iter().enumerate() {
        let elapsed = number(window, "upload_ns")?;
        check(
            window["start_object"] == index * WINDOW
                && window["attempted"] == WINDOW
                && elapsed > 0,
            "invalid upload window",
        )?;
        upload = upload.checked_add(elapsed).ok_or("upload time overflow")?;
        prepared = prepared
            .checked_add(number(window, "prepared_ns")?)
            .ok_or("preparation time overflow")?;
    }
    check(
        timing["upload_windows_ns"] == upload
            && number(timing, "upload_phase_ns")?
                >= upload
                    .checked_add(prepared)
                    .ok_or("upload phase time overflow")?,
        "upload windows and phase disagree",
    )?;
    for key in [
        "preflight_ns",
        "owner_ready_ns",
        "client_connect_ns",
        "initial_sync_ns",
        "post_upload_sync_ns",
    ] {
        check(number(timing, key)? > 0, "missing or zero setup/drain time")?;
    }
    let mut times = Vec::with_capacity(COUNT);
    for (id, attempt) in array(row, COUNT, "attempts")?.iter().enumerate() {
        let elapsed = number(attempt, "elapsed_ns")?;
        check(
            attempt["object"] == id
                && attempt["outcome"] == "acknowledged"
                && attempt["rpc_code"] == 0
                && elapsed > 0
                && elapsed <= number(&windows[id / WINDOW], "upload_ns")?,
            "invalid ordered acknowledgement or per-attempt duration",
        )?;
        times.push(elapsed);
    }
    times.sort_unstable();
    let expected = json!({"count": COUNT, "p50_ns": times[1599], "p99_ns": times[3167]});
    check(
        timing["all_attempts"] == expected && timing["acknowledged_attempts"] == expected,
        "attempt latency percentiles disagree",
    )?;
    let rate = row["acknowledged_calls_per_second"]
        .as_f64()
        .ok_or("missing acknowledged call rate")?;
    let expected = COUNT as f64 * 1e9 / upload as f64;
    check(
        (rate / expected - 1.0).abs() <= 1e-12,
        "acknowledged call rate disagrees",
    )
}

fn accounting(row: &Value) -> Result<()> {
    let process = &row["owner_during_upload_phase"];
    number(process, "user_ticks")?
        .checked_add(number(process, "system_ticks")?)
        .ok_or("owner CPU tick sum overflow")?;
    let io = process["proc_io_delta"]
        .as_object()
        .ok_or("missing process I/O counters")?;
    check(
        io.len() == IO.len()
            && IO
                .iter()
                .all(|key| io.get(*key).and_then(Value::as_u64).is_some()),
        "invalid process I/O counters",
    )?;
    let raw = &row["guest_device_through_post_upload_sync"];
    check(
        raw["device"]
            .as_str()
            .is_some_and(|name| !name.is_empty() && name.len() <= 64)
            && raw["major_minor"]
                .as_str()
                .and_then(|id| id.split_once(':'))
                .is_some_and(|(major, minor)| {
                    [major, minor]
                        .iter()
                        .all(|v| v.parse::<u32>().is_ok() && v.bytes().all(|b| b.is_ascii_digit()))
                }),
        "invalid block device identity",
    )?;
    let expected =
        Snapshot::from_json(&raw["after"])?.since(Snapshot::from_json(&raw["before"])?)?;
    check(
        ["read_bytes", "write_bytes", "flushes_completed", "flush_ms"]
            .iter()
            .all(|key| raw[*key] == expected[*key])
            && number(raw, "write_bytes")? > 0,
        "guest block deltas disagree or contain no fresh writes",
    )
}

fn validate(row: &Value, owner: &str, kernel: &str) -> Result<()> {
    check(
        row["workload"]["version"] == "owner-stream-fresh-v1"
            && row["environment"]["arch"] == "aarch64"
            && row["environment"]["filesystem_type"] == 0xef53,
        "expected ARM64 ext4 fresh workload",
    )?;
    validate_receipt(row, owner, kernel)
}

fn validate_receipt(row: &Value, owner: &str, kernel: &str) -> Result<()> {
    let workload = &row["workload"];
    check(
        matches!(
            workload["version"].as_str(),
            Some("owner-stream-fresh-v1" | "owner-stream-mixed-v1"),
        ) && workload["objects"] == COUNT
            && workload["object_bytes"] == OBJECT
            && workload["logical_bytes"] == BYTES
            && workload["capacity_bytes"] == (1u64 << 30)
            && workload["window_objects"] == WINDOW
            && workload["frame_pattern_bytes"] == json!(FRAGMENTS)
            && matches!(workload["lanes"].as_u64(), Some(1 | 4 | 8))
            && workload["ordered_sha256"].as_str().is_some_and(sha256)
            && (COUNT as u64..=8 * COUNT as u64).contains(&number(workload, "unique_chunks")?),
        "unexpected fresh workload identity",
    )?;
    let env = &row["environment"];
    check(
        sha256(owner) && env["owner_sha256"] == owner && env["kernel"] == kernel,
        "owner SHA, kernel, architecture, or filesystem differs from expected",
    )?;
    check(
        row["passed"] == true
            && row["attempted_objects"] == COUNT
            && row["acknowledged_objects"] == COUNT
            && row["unattempted_objects"] == 0
            && row["acknowledged_bytes"] == BYTES
            && row["segment_after_sync_bytes"] == BYTES,
        "incomplete fresh upload",
    )?;
    let audit = &row["strict_reopen"];
    check(
        audit["verified_objects"] == COUNT
            && audit["verified_bytes"] == BYTES
            && audit["reopen_segment_bytes"] == BYTES
            && audit["unchecked_objects"] == 0
            && audit["failures"].as_array().is_some_and(Vec::is_empty)
            && audit.get("error") == Some(&Value::Null)
            && number(audit, "elapsed_ns")? > 0,
        "incomplete strict reopen verification",
    )?;
    timing(row)?;
    accounting(row)
}

pub(super) fn run(args: impl Iterator<Item = OsString>) -> Result<()> {
    let args: Vec<_> = args.take(6).collect();
    let [base, base_sha, candidate, candidate_sha, kernel] = args.as_slice() else {
        return Err(USAGE.into());
    };
    let (base_sha, candidate_sha, kernel) = (
        base_sha.to_str().ok_or(USAGE)?,
        candidate_sha.to_str().ok_or(USAGE)?,
        kernel.to_str().ok_or(USAGE)?,
    );
    check(
        base_sha != candidate_sha && !kernel.is_empty(),
        "expected distinct owner SHAs and a kernel release",
    )?;
    let (baseline, baseline_digest) = load(Path::new(base))?;
    let (candidate, candidate_digest) = load(Path::new(candidate))?;
    validate(&baseline, base_sha, kernel).map_err(|error| format!("baseline receipt: {error}"))?;
    validate(&candidate, candidate_sha, kernel)
        .map_err(|error| format!("candidate receipt: {error}"))?;
    check(
        baseline["workload"] == candidate["workload"],
        "paired workload metadata differs",
    )?;
    let summary = |row: &Value, digest: &str| {
        json!({
            "receipt_sha256": digest, "environment": row["environment"],
            "timing": row["timing"], "calls_per_second": row["acknowledged_calls_per_second"],
            "owner_during_upload_phase": row["owner_during_upload_phase"],
            "guest_device_through_post_upload_sync": row["guest_device_through_post_upload_sync"],
            "strict_reopen": row["strict_reopen"],
        })
    };
    println!(
        "{}",
        json!({
            "version": "owner-stream-fresh-audit-v1", "passed": true,
            "workload": baseline["workload"],
            "lifecycle_evidence": "driver_reported_post_upload_sync_then_process_kill_and_strict_reopen",
            "no_sync_crash_verified": false,
            "baseline": summary(&baseline, &baseline_digest),
            "candidate": summary(&candidate, &candidate_digest),
        })
    );
    Ok(())
}

#[cfg(test)]
mod tests;

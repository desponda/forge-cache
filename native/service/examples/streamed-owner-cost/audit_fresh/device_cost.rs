//! Reconcile the arithmetic of two matched, caller-identified upload receipts.
//! Device counters span upload and post-upload sync. Throughput uses RPC
//! windows only. Neither is proof of power-loss durability or host media I/O.
use super::{BYTES, COUNT, LIMIT, WINDOW, array, check, load, number, sha256, validate_receipt};
use crate::Result;
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

const USAGE: &str =
    "cache-device-cost BASE_JSON BASE_OWNER_SHA256 CANDIDATE_JSON CANDIDATE_OWNER_SHA256 PAIR_ID";
const DISK: &str = "guest_device_through_post_upload_sync";
const MAX_RPC_NS: u64 = 35_000_000_000;
const EXT4_MAGIC: u64 = 0xef53;

pub(super) struct Arm<'a> {
    pub(super) row: &'a Value,
    pub(super) digest: &'a str,
    pub(super) expected_owner: &'a str,
}

fn text<'a>(row: &'a Value, key: &str, limit: usize) -> Result<&'a str> {
    row[key]
        .as_str()
        .filter(|value| !value.is_empty() && value.len() <= limit && value.is_ascii())
        .ok_or_else(|| format!("invalid {key}").into())
}

fn verify_window_budget(row: &Value) -> Result<()> {
    let lanes = number(&row["workload"], "lanes")?;
    let windows = array(&row["timing"], COUNT / WINDOW, "windows")?;
    let attempts = array(row, COUNT, "attempts")?;
    for (window, attempts) in windows.iter().zip(attempts.chunks_exact(WINDOW)) {
        let budget = lanes
            .checked_mul(number(window, "upload_ns")?)
            .ok_or("window lane-time budget overflow")?;
        let occupied = attempts
            .iter()
            .try_fold(0u64, |sum, attempt| -> Result<u64> {
                sum.checked_add(number(attempt, "elapsed_ns")?)
                    .ok_or_else(|| "window attempt time overflow".into())
            })?;
        check(
            occupied <= budget,
            "attempt durations exceed window lane-time budget",
        )?;
    }
    Ok(())
}

fn verify_attempts(row: &Value, mixed: bool) -> Result<()> {
    let mut times: [Vec<u64>; 2] = std::array::from_fn(|_| Vec::with_capacity(COUNT / 2));
    for (id, attempt) in array(row, COUNT, "attempts")?.iter().enumerate() {
        let elapsed = number(attempt, "elapsed_ns")?;
        check(
            elapsed <= MAX_RPC_NS,
            "acknowledgement exceeded RPC deadline",
        )?;
        if mixed {
            let kind = if id % 2 == 0 {
                "bytestream"
            } else {
                "batch_update_blobs"
            };
            check(attempt["rpc_kind"] == kind, "wrong mixed RPC kind")?;
            times[id % 2].push(elapsed);
        } else {
            check(
                attempt.get("rpc_kind").is_none(),
                "RPC kind present in fresh receipt",
            )?;
        }
    }
    if !mixed {
        return check(
            row.get("by_rpc").is_none(),
            "mixed results in fresh receipt",
        );
    }
    let mut expected = serde_json::Map::new();
    for (kind, times) in ["bytestream", "batch_update_blobs"]
        .into_iter()
        .zip(&mut times)
    {
        times.sort_unstable();
        let n = COUNT / 2;
        let tails = json!({
            "count": n,
            "p50_ns": times[(n * 50).div_ceil(100) - 1],
            "p99_ns": times[(n * 99).div_ceil(100) - 1],
        });
        expected.insert(
            kind.into(),
            json!({
                "offered": n, "attempted": n, "acknowledged": n, "unattempted": 0,
                "rpc_errors_by_code": {}, "item_errors_by_code": {},
                "invalid_acknowledgements": 0, "client_timeouts": 0,
                "all_attempts": tails, "acknowledged_attempts": tails,
            }),
        );
    }
    check(
        row["by_rpc"] == Value::Object(expected),
        "mixed RPC accounting disagrees",
    )
}

fn verify_owner_counters(row: &Value, mixed: bool) -> Result<()> {
    let (Some(counters), Some(reconciled)) =
        (row.get("owner_uploads"), row.get("counters_reconciled"))
    else {
        return check(
            row.get("owner_uploads").is_none() && row.get("counters_reconciled").is_none(),
            "partial owner upload counters",
        );
    };
    check(
        reconciled == &Value::Bool(true),
        "owner upload counters did not reconcile",
    )?;
    let calls = (if mixed { COUNT / 2 } else { COUNT }) as u64;
    let flushes = number(counters, "upload_flushes_total")?;
    let direct = number(counters, "upload_direct_calls_total")?;
    let queued = number(counters, "upload_queued_calls_total")?;
    check(
        direct.checked_add(queued) == Some(calls)
            && (1..=calls).contains(&flushes)
            && number(counters, "upload_failed_flushes_total")? == 0,
        "owner write counts disagree with acknowledged stream calls",
    )?;
    number(counters, "upload_queue_wait_nanoseconds_total")?;
    number(counters, "upload_service_nanoseconds_total")?;
    let valid = match (
        counters.get("mixed_upload_flushes_total"),
        counters.get("mixed_upload_stream_calls_total"),
    ) {
        (Some(Value::Null), Some(Value::Null)) => true,
        (Some(groups), Some(streamed)) => match (groups.as_u64(), streamed.as_u64()) {
            (Some(groups), Some(streamed)) => {
                groups <= flushes
                    && groups <= streamed
                    && streamed <= calls
                    && (groups != 0 || streamed == 0)
                    && (mixed || groups == 0)
            }
            _ => false,
        },
        _ => false,
    };
    check(valid, "invalid mixed owner upload counters")
}

fn summarize(arm: &Arm<'_>) -> Result<Value> {
    let row = arm.row;
    let env = &row["environment"];
    let kernel = text(env, "kernel", 128)?;
    text(env, "arch", 32)?;
    check(
        env["filesystem_type"] == EXT4_MAGIC,
        "device arithmetic requires the ext4 fixture",
    )?;
    validate_receipt(row, arm.expected_owner, kernel)?;
    verify_window_budget(row)?;
    let mixed = row["workload"]["version"] == "owner-stream-mixed-v1";
    verify_attempts(row, mixed)?;
    verify_owner_counters(row, mixed)?;

    let raw = &row[DISK];
    let name = text(raw, "device", 64)?;
    let id = text(raw, "major_minor", 21)?;
    check(
        name.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
            && id.split_once(':').is_some_and(|(major, minor)| {
                [major, minor]
                    .iter()
                    .all(|part| part.parse::<u32>().is_ok_and(|n| n.to_string() == *part))
            }),
        "noncanonical device identity",
    )?;

    // Shared validation already checks all cumulative raw counters and
    // recomputes the sector-to-byte and flush deltas with checked arithmetic.
    let before = array(raw, 17, "before")?;
    let after = array(raw, 17, "after")?;
    check(
        before[8] == 0 && after[8] == 0,
        "device sample endpoints were not drained",
    )?;
    let delta = |index: usize| -> Result<u64> {
        let start = before[index].as_u64().ok_or("invalid start counter")?;
        let end = after[index].as_u64().ok_or("invalid end counter")?;
        end.checked_sub(start)
            .ok_or_else(|| "device counter decreased".into())
    };
    let writes = delta(4)?;
    let written_bytes = number(raw, "write_bytes")?;
    // The fixture appends every unique payload byte on ext4 after the
    // initial sync. A smaller whole-device delta cannot cover that append.
    check(
        writes > 0 && written_bytes >= BYTES,
        "device delta cannot cover the fresh ext4 payload",
    )?;
    // Counters are taken around the entire upload phase and drain. Their
    // samples have no timestamps, so do not divide them by the RPC duration.
    let ns = number(&row["timing"], "upload_windows_ns")?;
    Ok(json!({
        "receipt_sha256": arm.digest,
        "owner_sha256": arm.expected_owner,
        "write_completions": writes,
        "written_bytes": written_bytes,
        "flush_completions": raw["flushes_completed"],
        "busy_ms": delta(9)?,
        "upload_windows_ns": ns,
        "acknowledged_calls_per_second": COUNT as f64 * 1e9 / ns as f64,
        "p99_ns": row["timing"]["acknowledged_attempts"]["p99_ns"],
        "strict_reopen_verified_bytes": BYTES,
    }))
}

pub(super) fn compare(pair_id: &str, baseline: Arm<'_>, candidate: Arm<'_>) -> Result<Value> {
    check(
        (1..=64).contains(&pair_id.len())
            && pair_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b)),
        "expected a nonempty ASCII pair ID (up to 64 letters, digits, or ._-)",
    )?;
    check(
        sha256(baseline.expected_owner)
            && sha256(candidate.expected_owner)
            && baseline.expected_owner != candidate.expected_owner,
        "expected distinct canonical owner SHA-256 values",
    )?;
    check(
        baseline.digest != candidate.digest,
        "identical input receipts",
    )?;
    let base = summarize(&baseline).map_err(|e| format!("baseline: {e}"))?;
    let cand = summarize(&candidate).map_err(|e| format!("candidate: {e}"))?;
    let baseline = baseline.row;
    let candidate = candidate.row;
    check(
        baseline["workload"] == candidate["workload"],
        "paired workload differs",
    )?;
    let env = &baseline["environment"];
    let device = &baseline[DISK];
    check(
        ["arch", "kernel", "filesystem_type"]
            .iter()
            .all(|key| env[*key] == candidate["environment"][*key])
            && ["device", "major_minor"]
                .iter()
                .all(|key| device[*key] == candidate[DISK][*key])
            && baseline.get("owner_uploads").is_some() == candidate.get("owner_uploads").is_some(),
        "paired environments, block device identities, or instrumentation differ",
    )?;
    Ok(json!({
        "schema": "forge-cache-device-cost-v1",
        "pair_id": pair_id,
        "evidence_scope": "numeric_consistency_of_saved_receipts",
        "workload": baseline["workload"],
        "device": {
            "name": device["device"], "major_minor": device["major_minor"],
            "arch": env["arch"], "kernel": env["kernel"], "filesystem_type": env["filesystem_type"],
        },
        "acknowledged_calls_per_arm": COUNT,
        "logical_bytes_per_arm": BYTES,
        "reported_device_window": "guest_whole_device_upload_through_post_upload_sync",
        "baseline": base,
        "candidate": cand,
    }))
}

pub(crate) fn run(args: impl Iterator<Item = OsString>) -> Result<()> {
    let args: Vec<_> = args.take(6).collect();
    let [base, base_owner, candidate, cand_owner, pair_id] = args.as_slice() else {
        return Err(
            format!("usage: {USAGE}; provide two JSON files (at most {LIMIT} bytes each)").into(),
        );
    };
    let (base_owner, cand_owner, pair_id) = (
        base_owner.to_str().ok_or(USAGE)?,
        cand_owner.to_str().ok_or(USAGE)?,
        pair_id.to_str().ok_or(USAGE)?,
    );
    let (baseline, base_hash) = load(Path::new(base)).map_err(|e| format!("baseline: {e}"))?;
    let (candidate, cand_hash) =
        load(Path::new(candidate)).map_err(|e| format!("candidate: {e}"))?;
    println!(
        "{}",
        compare(
            pair_id,
            Arm {
                row: &baseline,
                digest: &base_hash,
                expected_owner: base_owner
            },
            Arm {
                row: &candidate,
                digest: &cand_hash,
                expected_owner: cand_owner
            },
        )?
    );
    Ok(())
}

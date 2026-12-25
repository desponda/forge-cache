//! Validate and summarize paired rolling-restart JSONL trials.
//!
//! Usage: cargo run --locked --example restart-summary -- /path/to/trials.jsonl

use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    env,
    fs::File,
    io::{BufRead, BufReader},
    path::Path,
};

const MAX_LOG_BYTES: u64 = 16 << 20;
const MAX_TRIALS: usize = 64;
const BASELINE: &str = "service-mx-base";
const CANDIDATE: &str = "service-fair";

type Result<T> = std::result::Result<T, String>;

#[derive(Clone)]
struct Trial {
    mode: String,
    exit: i32,
    schedule: Value,
    mixed: Value,
    storage: Value,
    restart: Value,
}

fn field<'a>(value: &'a Value, key: &str) -> Result<&'a Value> {
    value.get(key).ok_or_else(|| format!("missing field {key}"))
}

fn number(value: &Value, path: &str) -> Result<f64> {
    value
        .as_f64()
        .filter(|n| n.is_finite())
        .ok_or_else(|| format!("{path} must be a finite number"))
}

fn integer(value: &Value, path: &str) -> Result<u64> {
    value
        .as_u64()
        .ok_or_else(|| format!("{path} must be a nonnegative integer"))
}

fn bool_field(value: &Value, path: &str) -> Result<bool> {
    value
        .as_bool()
        .ok_or_else(|| format!("{path} must be boolean"))
}

fn parse_log(path: &Path) -> Result<Vec<Trial>> {
    let size = std::fs::metadata(path)
        .map_err(|e| format!("read {} metadata: {e}", path.display()))?
        .len();
    if size == 0 || size > MAX_LOG_BYTES {
        return Err(format!(
            "log size {size} is outside 1..={MAX_LOG_BYTES} bytes"
        ));
    }
    let input = BufReader::new(File::open(path).map_err(|e| e.to_string())?);
    let mut trials = Vec::new();
    let mut active: Option<(String, [Option<Value>; 4])> = None;
    for (line_no, line) in input.lines().enumerate() {
        let line = line.map_err(|e| format!("line {}: {e}", line_no + 1))?;
        if line.len() > 1 << 20 {
            return Err(format!("line {} exceeds 1 MiB", line_no + 1));
        }
        if let Some(label) = line.strip_prefix("start ") {
            if active.is_some() {
                return Err(format!("nested trial at line {}", line_no + 1));
            }
            if label != BASELINE && label != CANDIDATE {
                return Err(format!("unknown mode {label:?} at line {}", line_no + 1));
            }
            active = Some((label.to_owned(), [const { None }; 4]));
            continue;
        }
        if let Some(rest) = line.strip_prefix("end ") {
            let (label, code) = rest
                .rsplit_once(' ')
                .ok_or_else(|| format!("malformed trial end at line {}", line_no + 1))?;
            let code: i32 = code
                .parse()
                .map_err(|_| format!("invalid exit code at line {}", line_no + 1))?;
            let Some((mode, [schedule, mixed, storage, restart])) = active.take() else {
                return Err(format!("trial end without start at line {}", line_no + 1));
            };
            if label != mode {
                return Err(format!("trial label mismatch at line {}", line_no + 1));
            }
            trials.push(Trial {
                mode,
                exit: code,
                schedule: schedule.ok_or_else(|| "trial missing restart_schedule".to_owned())?,
                mixed: mixed.ok_or_else(|| "trial missing mixed result".to_owned())?,
                storage: storage.ok_or_else(|| "trial missing storage verdict".to_owned())?,
                restart: restart.ok_or_else(|| "trial missing restart result".to_owned())?,
            });
            if trials.len() > MAX_TRIALS {
                return Err(format!("more than {MAX_TRIALS} trials"));
            }
            continue;
        }
        if line.starts_with("FORGE_VM_EXIT=") && line != "FORGE_VM_EXIT=0" {
            return Err("unsuccessful VM exit".into());
        }
        if !line.starts_with('{') {
            continue;
        }
        let value: Value = serde_json::from_str(&line)
            .map_err(|e| format!("invalid JSON on line {}: {e}", line_no + 1))?;
        let Some((_, [schedule, mixed, storage, restart])) = active.as_mut() else {
            continue;
        };
        match value.get("type").and_then(Value::as_str) {
            Some("restart_schedule") => set_once(schedule, value, "schedule")?,
            Some("mixed") => set_once(mixed, value, "mixed")?,
            Some("restart_storage_verdict") => set_once(storage, value, "storage verdict")?,
            Some("restart") => set_once(restart, value, "restart")?,
            _ => {}
        }
    }
    if active.is_some() {
        return Err("log ended inside a trial".into());
    }
    if trials.is_empty() {
        return Err("log has no complete trials".into());
    }
    Ok(trials)
}

fn set_once(slot: &mut Option<Value>, value: Value, label: &str) -> Result<()> {
    if slot.replace(value).is_some() {
        return Err(format!("duplicate {label} record in trial"));
    }
    Ok(())
}

fn settings(trial: &Trial) -> Value {
    let schedule = &trial.schedule;
    let mixed = &trial.mixed["result"];
    json!({
        "host": schedule["host"], "quick": schedule["quick"],
        "parallel": schedule["parallel"], "groups": schedule["groups"],
        "membersPerGroup": schedule["membersPerGroup"],
        "replicaAcks": schedule["replicaAcks"],
        "returningGroup": schedule["returningGroup"],
        "returningMember": schedule["returningMember"],
        "sentinelBytes": schedule["sentinelBytes"],
        "workload": mixed["workload"], "traceSha256": mixed["traceSha256"],
        "blobBytes": mixed["blobBytes"], "callsPerClient": mixed["callsPerClient"],
        "readClients": mixed["readClients"], "writeClients": mixed["writeClients"],
        "readItemsPerCall": mixed["readItemsPerCall"],
        "writeItemsPerCall": mixed["writeItemsPerCall"],
    })
}

fn validate_trial(trial: &Trial) -> Result<()> {
    let mixed = &trial.mixed["result"];
    let reads = field(mixed, "reads")?;
    let writes = field(mixed, "writes")?;
    let expected_candidates = integer(field(mixed, "callsPerClient")?, "callsPerClient")?
        .checked_mul(integer(field(mixed, "writeClients")?, "writeClients")?)
        .and_then(|n| {
            n.checked_mul(integer(&mixed["writeItemsPerCall"], "writeItemsPerCall").ok()?)
        })
        .ok_or_else(|| "candidate write count overflow or malformed field".to_owned())?;
    let attempted = integer(field(writes, "attemptedCalls")?, "write attemptedCalls")?;
    let expected_write_calls = integer(field(mixed, "callsPerClient")?, "callsPerClient")?
        .checked_mul(integer(field(mixed, "writeClients")?, "writeClients")?)
        .ok_or_else(|| "write call count overflow".to_owned())?;
    let acked_calls = integer(field(writes, "acknowledgedCalls")?, "acknowledgedCalls")?;
    let acked_items = integer(field(writes, "acknowledgedItems")?, "acknowledgedItems")?;
    let post_verified = integer(
        field(writes, "postWriteVerifiedItems")?,
        "postWriteVerifiedItems",
    )?;
    if attempted != expected_write_calls
        || acked_calls > attempted
        || acked_items > expected_candidates
        || post_verified > acked_items
    {
        return Err("mixed write counts are inconsistent".into());
    }
    let expected_read_calls = integer(field(mixed, "callsPerClient")?, "callsPerClient")?
        .checked_mul(integer(field(mixed, "readClients")?, "readClients")?)
        .ok_or_else(|| "read call count overflow".to_owned())?;
    let expected_read_items = expected_read_calls
        .checked_mul(integer(
            field(mixed, "readItemsPerCall")?,
            "readItemsPerCall",
        )?)
        .ok_or_else(|| "read item count overflow".to_owned())?;
    if integer(field(reads, "attemptedCalls")?, "read attemptedCalls")? != expected_read_calls
        || integer(field(reads, "verifiedItems")?, "verifiedItems")? > expected_read_items
        || (trial.mode == CANDIDATE
            && (integer(field(reads, "verifiedItems")?, "verifiedItems")? != expected_read_items
                || integer(field(reads, "verifiedCalls")?, "verifiedCalls")?
                    != expected_read_calls))
    {
        return Err("mixed read totals do not match the configured workload".into());
    }
    let storage = &trial.storage;
    let full = integer(field(storage, "fullCandidateKeys")?, "fullCandidateKeys")?;
    let partial = integer(
        field(storage, "partialCandidateKeys")?,
        "partialCandidateKeys",
    )?;
    let absent = integer(
        field(storage, "absentCandidateKeys")?,
        "absentCandidateKeys",
    )?;
    if full + partial + absent != expected_candidates
        || integer(field(storage, "acknowledgedWrites")?, "acknowledgedWrites")? != acked_items
        || integer(field(storage, "seedCopies")?, "seedCopies")? != 96
        || integer(field(storage, "sentinelCopies")?, "sentinelCopies")? != 3
        || integer(field(storage, "owners")?, "owners")? != 12
        || !bool_field(
            field(storage, "allOwnerSummariesMatchIndependentContents")?,
            "summary match",
        )?
    {
        return Err(
            "storage verdict disagrees with mixed write counts or expected replica set".into(),
        );
    }
    let debt = field(&trial.restart, "finalDebtByGroup")?
        .as_array()
        .ok_or_else(|| "finalDebtByGroup must be an array".to_owned())?;
    if debt.len() != 4 || debt.iter().any(|v| v.as_u64() != Some(0)) {
        return Err("final repair debt did not drain to zero in all four groups".into());
    }
    let memory = field(&trial.restart, "memoryAfterDrain")?;
    let processes = field(memory, "processes")?
        .as_object()
        .ok_or_else(|| "memory process map missing".to_owned())?;
    if processes.len() != 14 {
        return Err("memory report must contain client, router and twelve owners".into());
    }
    for required in ["client".to_owned(), "router".to_owned()]
        .into_iter()
        .chain((0..4).flat_map(|group| (0..3).map(move |member| format!("owner-{group}-{member}"))))
    {
        if !processes.contains_key(&required) {
            return Err(format!("memory report is missing {required}"));
        }
    }
    let mut rss_sum = 0u64;
    let mut hwm_sum = 0u64;
    for process in processes.values() {
        rss_sum += integer(field(process, "rssKiB")?, "rssKiB")?;
        hwm_sum += integer(field(process, "lifetimeHwmKiB")?, "lifetimeHwmKiB")?;
    }
    if rss_sum != integer(field(memory, "rssTotalKiB")?, "rssTotalKiB")? || hwm_sum < rss_sum {
        return Err("reported process RSS/HWM totals do not reconcile".into());
    }

    let mixed_pass = bool_field(field(mixed, "passed")?, "mixed passed")?;
    let restart_pass = bool_field(field(&trial.restart, "passed")?, "restart passed")?;
    if trial.mode == CANDIDATE {
        if trial.exit != 0
            || !mixed_pass
            || !restart_pass
            || acked_items != expected_candidates
            || acked_calls != attempted
            || post_verified != expected_candidates
            || full != expected_candidates
            || partial != 0
            || absent != 0
            || number(
                field(&trial.restart, "verifiedReadWriteStartupOverlapMs")?,
                "startup overlap",
            )? <= 0.0
        {
            return Err(
                "candidate trial did not pass complete mixed and restart verification".into(),
            );
        }
    } else if !mixed_pass || !restart_pass || trial.exit != 0 {
        let refusals = field(writes, "refusalReasons")?
            .as_object()
            .ok_or_else(|| "refusalReasons must be an object".to_owned())?;
        let refusal_failure = integer(field(writes, "refusedCalls")?, "refusedCalls")? > 0
            && !refusals.is_empty()
            && refusals
                .keys()
                .all(|reason| reason.contains("ResourceExhausted"))
            && field(writes, "errorReasons")?
                .as_object()
                .is_some_and(|m| m.is_empty())
            && field(reads, "errorReasons")?
                .as_object()
                .is_some_and(|m| m.is_empty())
            && field(reads, "refusalReasons")?
                .as_object()
                .is_some_and(|m| m.is_empty())
            && integer(field(reads, "refusedCalls")?, "refusedCalls")? == 0
            && integer(field(reads, "verifiedItems")?, "verifiedItems")? == expected_read_items;
        let overlap_failure = mixed_pass
            && acked_calls == attempted
            && integer(field(writes, "refusedCalls")?, "refusedCalls")? == 0
            && field(writes, "errorReasons")?
                .as_object()
                .is_some_and(|m| m.is_empty())
            && post_verified == expected_candidates
            && integer(field(reads, "verifiedItems")?, "verifiedItems")? == expected_read_items
            && (number(
                field(writes, "successfulCallsOverlappingOtherTraffic")?,
                "successful write overlap",
            )? == 0.0
                || number(
                    field(&trial.restart, "verifiedReadWriteStartupOverlapMs")?,
                    "startup overlap",
                )? == 0.0);
        if trial.exit != 1 || (!refusal_failure && !overlap_failure) {
            return Err("baseline failure is not attributable to explicit admission refusal or missing overlap".into());
        }
    }
    let _ = reads;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trial(mode: &str, pass: bool) -> Trial {
        let candidate = mode == CANDIDATE;
        let (acked, refused, successful_write_overlap) = if candidate {
            (512, 0, 3.0)
        } else {
            (0, 128, 0.0)
        };
        let mut processes = serde_json::Map::new();
        for name in ["client", "router"] {
            processes.insert(name.into(), json!({"rssKiB": 10, "lifetimeHwmKiB": 20}));
        }
        for group in 0..4 {
            for member in 0..3 {
                processes.insert(
                    format!("owner-{group}-{member}"),
                    json!({"rssKiB": 10, "lifetimeHwmKiB": 20}),
                );
            }
        }
        Trial {
            mode: mode.into(),
            exit: if pass { 0 } else { 1 },
            schedule: json!({"type":"restart_schedule", "host":{"arch":"aarch64"}, "quick":false,
                "parallel":true, "groups":4, "membersPerGroup":3, "replicaAcks":2,
                "returningGroup":0, "returningMember":2, "sentinelBytes":32768}),
            mixed: json!({"type":"mixed", "result": {
                "passed":candidate, "workload":"forge-readwidth-mixed-v1", "traceSha256":"trace",
                "quick":false, "blobBytes":32768, "callsPerClient":64, "readClients":4,
                "writeClients":2, "readItemsPerCall":32, "writeItemsPerCall":4,
                "reads":{"attemptedCalls":256,"verifiedCalls":256,"verifiedItems":8192,"verifiedItemsPerSecond":100.0,"errorReasons":{},"refusedCalls":0,"refusalReasons":{},
                    "verifiedLatencyMs":{"p99":10.0}},
                "writes":{"attemptedCalls":128,"acknowledgedCalls":if candidate {128} else {0},
                    "acknowledgedItems":acked,"postWriteVerifiedItems":acked,"refusedCalls":refused,
                    "refusalReasons":if candidate {json!({})} else {json!({"rpc ResourceExhausted owner unary queue full":128})},
                    "errorReasons":{}, "successfulCallsOverlappingOtherTraffic":successful_write_overlap,
                    "acknowledgedItemsPerSecond":if candidate {200.0} else {0.0},
                    "acknowledgedLatencyMs":{"p99":if candidate {json!(5.0)} else {Value::Null}}}
            }}),
            storage: json!({"fullCandidateKeys":if candidate {512} else {4},
                "partialCandidateKeys":if candidate {0} else {20}, "absentCandidateKeys":if candidate {0} else {488},
                "acknowledgedWrites":acked,"seedCopies":96,"sentinelCopies":3,"owners":12,
                "allOwnerSummariesMatchIndependentContents":true}),
            restart: json!({"passed":candidate,"verifiedReadWriteStartupOverlapMs":if candidate {3.0} else {0.0},
                "readyToObservedEmptyDebtMs":2000.0,"finalDebtByGroup":[0,0,0,0],
                "memoryAfterDrain":{"rssTotalKiB":140,"processes":processes}}),
        }
    }

    #[test]
    fn summarizes_alternating_pairs_and_leaves_zero_success_latency_null() {
        let trials = vec![
            trial(BASELINE, false),
            trial(CANDIDATE, true),
            trial(CANDIDATE, true),
            trial(BASELINE, false),
        ];
        let summary = summarize(trials).unwrap();
        assert_eq!(summary["pairs"], 2);
        assert_eq!(summary["modeMetrics"][BASELINE]["write_p99_ms"]["n"], 0);
        assert!(summary["modeMetrics"][BASELINE]["write_p99_ms"]["median"].is_null());
        assert_eq!(
            summary["pairedDeltaCandidateMinusBaseline"]["write_p99_ms"]["n"],
            0
        );
        assert_eq!(
            summary["logicalOwnerBytesLowerBound"][CANDIDATE]["median"],
            summary["logicalOwnerBytesUpperBound"][CANDIDATE]["median"]
        );
    }

    #[test]
    fn rejects_bad_pair_order_settings_or_candidate_failure() {
        assert!(
            summarize(vec![
                trial(BASELINE, false),
                trial(CANDIDATE, true),
                trial(BASELINE, false),
                trial(CANDIDATE, true)
            ])
            .unwrap_err()
            .contains("alternating order")
        );
        let mut changed = trial(CANDIDATE, true);
        changed.schedule["replicaAcks"] = json!(3);
        assert!(
            summarize(vec![
                trial(BASELINE, false),
                changed,
                trial(CANDIDATE, true),
                trial(BASELINE, false)
            ])
            .unwrap_err()
            .contains("mismatched workload settings")
        );
        assert!(
            summarize(vec![
                trial(BASELINE, false),
                trial(CANDIDATE, false),
                trial(CANDIDATE, true),
                trial(BASELINE, false)
            ])
            .unwrap_err()
            .contains("candidate trial")
        );
    }

    #[test]
    fn rejects_unreconciled_storage_and_final_debt() {
        let mut bad = trial(CANDIDATE, true);
        bad.storage["fullCandidateKeys"] = json!(510);
        assert!(
            validate_trial(&bad)
                .unwrap_err()
                .contains("storage verdict")
        );
        let mut bad = trial(CANDIDATE, true);
        bad.restart["finalDebtByGroup"][0] = json!(1);
        assert!(validate_trial(&bad).unwrap_err().contains("debt"));
    }
}

fn median_range(mut values: Vec<f64>) -> Value {
    if values.is_empty() {
        return json!({"median": null, "min": null, "max": null, "n": 0});
    }
    values.sort_by(f64::total_cmp);
    let middle = values.len() / 2;
    let median = if values.len() % 2 == 0 {
        (values[middle - 1] + values[middle]) / 2.0
    } else {
        values[middle]
    };
    json!({"median": median, "min": values[0], "max": values[values.len() - 1], "n": values.len()})
}

fn metric(trial: &Trial, name: &str) -> Result<Option<f64>> {
    let mixed = &trial.mixed["result"];
    let read = &mixed["reads"];
    let write = &mixed["writes"];
    let value = match name {
        "read_items_per_second" => field(read, "verifiedItemsPerSecond")?,
        "write_items_per_second" => field(write, "acknowledgedItemsPerSecond")?,
        "read_p99_ms" => field(field(read, "verifiedLatencyMs")?, "p99")?,
        "write_p99_ms" => field(field(write, "acknowledgedLatencyMs")?, "p99")?,
        "startup_overlap_ms" => field(&trial.restart, "verifiedReadWriteStartupOverlapMs")?,
        "repair_drain_ms" => field(&trial.restart, "readyToObservedEmptyDebtMs")?,
        "rss_total_kib" => field(field(&trial.restart, "memoryAfterDrain")?, "rssTotalKiB")?,
        "process_hwm_sum_kib" => {
            let map = field(field(&trial.restart, "memoryAfterDrain")?, "processes")?
                .as_object()
                .ok_or_else(|| "memory process map missing".to_owned())?;
            let sum: u64 = map
                .values()
                .map(|p| integer(&p["lifetimeHwmKiB"], "lifetimeHwmKiB"))
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .sum();
            return Ok(Some(sum as f64));
        }
        _ => return Err(format!("unknown metric {name}")),
    };
    if value.is_null() {
        return Ok(None);
    }
    number(value, name).map(Some)
}

fn summarize(trials: Vec<Trial>) -> Result<Value> {
    if trials.len() < 4 || trials.len() % 2 != 0 {
        return Err("need at least two complete pairs".into());
    }
    for trial in &trials {
        validate_trial(trial).map_err(|e| format!("{}: {e}", trial.mode))?;
    }
    let mut pairs = Vec::new();
    for (index, pair) in trials.as_chunks::<2>().0.iter().enumerate() {
        let expected = if index % 2 == 0 {
            [BASELINE, CANDIDATE]
        } else {
            [CANDIDATE, BASELINE]
        };
        if [pair[0].mode.as_str(), pair[1].mode.as_str()] != expected {
            return Err(format!(
                "pair {} does not follow alternating order",
                index + 1
            ));
        }
        if settings(&pair[0]) != settings(&pair[1]) {
            return Err(format!(
                "pair {} has mismatched workload settings",
                index + 1
            ));
        }
        let base = if pair[0].mode == BASELINE {
            &pair[0]
        } else {
            &pair[1]
        };
        let candidate = if pair[0].mode == CANDIDATE {
            &pair[0]
        } else {
            &pair[1]
        };
        pairs.push((base, candidate));
    }
    let mut modes = BTreeMap::new();
    let names = [
        "read_items_per_second",
        "write_items_per_second",
        "read_p99_ms",
        "write_p99_ms",
        "startup_overlap_ms",
        "repair_drain_ms",
        "rss_total_kib",
        "process_hwm_sum_kib",
    ];
    for mode in [BASELINE, CANDIDATE] {
        let selected: Vec<_> = trials.iter().filter(|t| t.mode == mode).collect();
        let mut metrics = serde_json::Map::new();
        for name in names {
            let values = selected
                .iter()
                .map(|t| metric(t, name))
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .flatten()
                .collect();
            metrics.insert(name.into(), median_range(values));
        }
        modes.insert(mode, Value::Object(metrics));
    }
    let mut deltas = serde_json::Map::new();
    for name in names {
        let values = pairs
            .iter()
            .map(|(base, candidate)| {
                Ok(match (metric(candidate, name)?, metric(base, name)?) {
                    (Some(candidate), Some(base)) => Some(candidate - base),
                    _ => None,
                })
            })
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect();
        deltas.insert(name.into(), median_range(values));
    }
    let first = &trials[0];
    let blob_bytes = integer(field(&first.mixed["result"], "blobBytes")?, "blobBytes")?;
    let expected_candidate_keys = integer(
        field(&first.mixed["result"], "callsPerClient")?,
        "callsPerClient",
    )? * integer(
        field(&first.mixed["result"], "writeClients")?,
        "writeClients",
    )? * integer(
        field(&first.mixed["result"], "writeItemsPerCall")?,
        "writeItemsPerCall",
    )?;
    let storage_bytes: Vec<_> = trials
        .iter()
        .map(|trial| {
            let full = integer(&trial.storage["fullCandidateKeys"], "fullCandidateKeys")?;
            let partial = integer(
                &trial.storage["partialCandidateKeys"],
                "partialCandidateKeys",
            )?;
            let fixed = integer(&trial.storage["seedCopies"], "seedCopies")?
                + integer(&trial.storage["sentinelCopies"], "sentinelCopies")?;
            let min = fixed + full * 3 + partial;
            let max = fixed + full * 3 + partial * 2;
            Ok::<_, String>((min * blob_bytes, max * blob_bytes))
        })
        .collect::<Result<Vec<_>>>()?;
    let byte_metrics = |mode: &str, upper: bool| {
        let values = trials
            .iter()
            .zip(&storage_bytes)
            .filter(|(trial, _)| trial.mode == mode)
            .map(|(_, (min, max))| if upper { *max } else { *min })
            .map(|v| v as f64)
            .collect();
        median_range(values)
    };
    let summary = json!({
        "type": "restart_pair_summary", "pairs": pairs.len(),
        "alternatingOrder": true, "sameSettingsWithinPairs": true,
        "blobBytes": blob_bytes,
        "modeMetrics": modes,
        "logicalOwnerBytesLowerBound": {BASELINE: byte_metrics(BASELINE, false), CANDIDATE: byte_metrics(CANDIDATE, false)},
        "logicalOwnerBytesUpperBound": {BASELINE: byte_metrics(BASELINE, true), CANDIDATE: byte_metrics(CANDIDATE, true)},
        "pairedDeltaCandidateMinusBaseline": deltas,
        "storageContract": {"candidateKeys": expected_candidate_keys,
            "seedCopies": 96, "sentinelCopies": 3, "finalDebtByGroup": [0,0,0,0]},
        "caveat": "baseline logical bytes are bounded because the verdict records partial keys, not whether each has one or two owner copies; candidate completeness makes its bounds equal",
    });
    Ok(summary)
}

fn run() -> Result<()> {
    let path = env::args_os()
        .nth(1)
        .ok_or_else(|| "usage: restart-summary <jsonl-log>".to_owned())?;
    if env::args_os().nth(2).is_some() {
        return Err("usage: restart-summary <jsonl-log>".into());
    }
    let trials = parse_log(Path::new(&path))?;
    println!("{}", summarize(trials)?);
    Ok(())
}

fn main() {
    if let Err(error) = run() {
        eprintln!("restart-summary: {error}");
        std::process::exit(1);
    }
}

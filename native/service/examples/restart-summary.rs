//! Validate and summarize paired rolling-restart JSONL trials.
//!
//! Usage: cargo run --locked --example restart-summary -- /path/to/trials.jsonl

use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    env,
    fs::File,
    io::{BufRead, BufReader, Read},
    path::Path,
};

const MAX_LOG_BYTES: u64 = 16 << 20;
const MAX_LINE_BYTES: u64 = 1 << 20;
const MAX_TRIALS: usize = 64;
const BASELINE: &str = "service-mx-base";
const CANDIDATE: &str = "service-fair";

type Result<T> = std::result::Result<T, String>;

#[derive(Clone)]
#[cfg_attr(test, derive(Debug))]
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
    let metadata =
        std::fs::metadata(path).map_err(|e| format!("read {} metadata: {e}", path.display()))?;
    if !metadata.is_file() || metadata.len() > MAX_LOG_BYTES {
        return Err("expected a regular log of at most 16 MiB".into());
    }
    let file = File::open(path).map_err(|e| e.to_string())?;
    parse(BufReader::new(file.take(MAX_LOG_BYTES + 1)))
}

fn parse(input: impl BufRead) -> Result<Vec<Trial>> {
    let mut input = input.take(MAX_LOG_BYTES + 1);
    let mut trials = Vec::new();
    let mut active: Option<(String, [Option<Value>; 4])> = None;
    let mut bytes = Vec::new();
    for line_no in 1.. {
        bytes.clear();
        // Allow CRLF after a full line. Read one extra total byte to detect a growing log.
        let n = (&mut input)
            .take(MAX_LINE_BYTES + 2)
            .read_until(b'\n', &mut bytes)
            .map_err(|e| format!("line {line_no}: {e}"))?;
        if input.limit() == 0 {
            return Err("log exceeds 16 MiB".into());
        }
        if n == 0 {
            break;
        }
        let line = bytes.strip_suffix(b"\n").map_or(bytes.as_slice(), |line| {
            line.strip_suffix(b"\r").unwrap_or(line)
        });
        if line.len() as u64 > MAX_LINE_BYTES {
            return Err(format!("line {line_no} exceeds 1 MiB"));
        }
        let line = std::str::from_utf8(line).map_err(|e| format!("line {line_no}: {e}"))?;
        if let Some(label) = line.strip_prefix("start ") {
            if active.is_some() {
                return Err(format!("nested trial at line {}", line_no));
            }
            if label != BASELINE && label != CANDIDATE {
                return Err(format!("unknown mode {label:?} at line {}", line_no));
            }
            active = Some((label.to_owned(), [const { None }; 4]));
            continue;
        }
        if let Some(rest) = line.strip_prefix("end ") {
            let (label, code) = rest
                .rsplit_once(' ')
                .ok_or_else(|| format!("malformed trial end at line {}", line_no))?;
            let code: i32 = code
                .parse()
                .map_err(|_| format!("invalid exit code at line {}", line_no))?;
            let Some((mode, [schedule, mixed, storage, restart])) = active.take() else {
                return Err(format!("trial end without start at line {}", line_no));
            };
            if label != mode {
                return Err(format!("trial label mismatch at line {}", line_no));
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
        let value: Value = serde_json::from_str(line)
            .map_err(|e| format!("invalid JSON on line {}: {e}", line_no))?;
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
        "ownerByteLimit": schedule["ownerByteLimit"], "restartTrigger": schedule["restartTrigger"],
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

fn count(value: &Value, key: &str) -> Result<u64> {
    integer(field(value, key)?, key)
}

fn nonnegative(value: &Value, key: &str) -> Result<f64> {
    let n = number(field(value, key)?, key)?;
    if n < 0.0 {
        return Err(format!("{key} must be nonnegative"));
    }
    Ok(n)
}

fn hash(value: &Value, key: &str) -> Result<()> {
    if field(value, key)?
        .as_str()
        .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Ok(());
    }
    Err(format!("{key} must contain 64 hex digits"))
}

fn empty_map(value: &Value, key: &str) -> Result<bool> {
    field(value, key)?
        .as_object()
        .map(|map| map.is_empty())
        .ok_or_else(|| format!("{key} must be an object"))
}

fn validate_latency(stats: &Value, key: &str, successes: u64) -> Result<()> {
    let latency = field(stats, key)?;
    let p99 = field(latency, "p99")?;
    if count(latency, "samples")? != successes || p99.is_null() != (successes == 0) {
        return Err(format!("{key} must describe exactly the successful calls"));
    }
    if successes != 0 {
        nonnegative(latency, "p99")?;
    }
    Ok(())
}

fn validate_rate(stats: &Value, key: &str, items: u64, seconds: f64) -> Result<()> {
    let expected = items as f64 / seconds;
    let actual = nonnegative(stats, key)?;
    if !expected.is_finite() || (actual - expected).abs() > expected * 1e-9 {
        return Err(format!(
            "{key} disagrees with item count and workload duration"
        ));
    }
    Ok(())
}

fn validate_trial(trial: &Trial) -> Result<()> {
    let mixed = field(&trial.mixed, "result")?;
    let schedule = &trial.schedule;
    let quick = bool_field(field(schedule, "quick")?, "quick")?;
    let parallel = bool_field(field(schedule, "parallel")?, "parallel")?;
    hash(schedule, "binarySha256")?;
    hash(mixed, "traceSha256")?;
    let rounds = if quick { 8 } else { 64 };
    if schedule["name"] != "forge-readwidth-restart-v1"
        || !schedule["host"].is_object()
        || schedule["host"]
            .as_object()
            .is_some_and(|host| host.is_empty())
        || schedule["groups"] != 4
        || schedule["membersPerGroup"] != 3
        || schedule["replicaAcks"] != 2
        || schedule["returningGroup"] != 0
        || schedule["returningMember"] != 2
        || schedule["ownerByteLimit"] != (8 << 20)
        || schedule["restartTrigger"] != "measured_join"
        || schedule["initialDebtByGroup"] != json!([1, 0, 0, 0])
        || schedule["sentinelBytes"] != (32 << 10)
        || trial.mixed["profile"] != "restart"
        || trial.mixed["parallel"] != parallel
        || mixed["workload"] != "forge-readwidth-mixed-v1"
        || mixed["quick"] != quick
        || mixed["groups"] != 4
        || mixed["blobBytes"] != (if quick { 8 } else { 32 } << 10)
        || mixed["callsPerClient"] != rounds
        || mixed["readClients"] != 4
        || mixed["writeClients"] != 2
        || mixed["readItemsPerCall"] != 32
        || mixed["writeItemsPerCall"] != 4
    {
        return Err("unexpected workload settings for restart v1".into());
    }
    let expected_read_calls = rounds * 4;
    let expected_read_items = expected_read_calls * 32;
    let expected_write_calls = rounds * 2;
    let expected_candidates = expected_write_calls * 4;
    let reads = field(mixed, "reads")?;
    let writes = field(mixed, "writes")?;
    if count(reads, "attemptedCalls")? != expected_read_calls
        || count(reads, "verifiedCalls")? != expected_read_calls
        || count(reads, "verifiedItems")? != expected_read_items
        || count(reads, "refusedCalls")? != 0
        || !empty_map(reads, "refusalReasons")?
        || !empty_map(reads, "errorReasons")?
    {
        return Err("mixed read totals do not match the configured workload".into());
    }

    let acked_calls = count(writes, "acknowledgedCalls")?;
    let acked_items = count(writes, "acknowledgedItems")?;
    let refused = count(writes, "refusedCalls")?;
    if count(writes, "attemptedCalls")? != expected_write_calls
        || acked_calls.checked_add(refused) != Some(expected_write_calls)
        || !(acked_calls * 4..=acked_calls * 4 + refused * 3).contains(&acked_items)
        || count(writes, "postWriteVerifiedItems")? != acked_items
        || count(mixed, "postWriteVerifiedItems")? != acked_items
        || !field(mixed, "postWriteError")?.is_null()
        || writes
            .get("postWriteError")
            .is_some_and(|error| !error.is_null())
        || !empty_map(writes, "errorReasons")?
        || count(&trial.restart, "acknowledgedWriteIdentities")? != acked_items
    {
        return Err("mixed write counts or readback are inconsistent".into());
    }
    let reasons = field(writes, "refusalReasons")?
        .as_object()
        .ok_or("write refusal reasons must be an object")?;
    let mut rpc_refusals = 0_u64;
    let mut item_refusals = 0_u64;
    for (reason, value) in reasons {
        let mut words = reason.split_whitespace();
        let total = match (words.next(), words.next()) {
            (Some("rpc"), Some("ResourceExhausted")) => &mut rpc_refusals,
            (Some("item"), Some("ResourceExhausted")) => &mut item_refusals,
            _ => return Err("expected explicit ResourceExhausted refusal reasons".into()),
        };
        let count = integer(value, "refusal reason count")?;
        if count == 0 {
            return Err("refusal reason count must be positive".into());
        }
        *total = total
            .checked_add(count)
            .ok_or("refusal reason count overflow")?;
    }
    // A whole-RPC refusal has no item acknowledgments. An item refusal covers one item.
    let accounted = rpc_refusals
        .checked_mul(4)
        .and_then(|n| n.checked_add(item_refusals))
        .and_then(|n| n.checked_add(acked_items));
    if rpc_refusals > refused
        || item_refusals < refused - rpc_refusals
        || accounted != Some(expected_candidates)
    {
        return Err("refusal reasons do not reconcile refused calls and attempted items".into());
    }

    let seconds = nonnegative(mixed, "seconds")?;
    validate_rate(
        reads,
        "verifiedItemsPerSecond",
        expected_read_items,
        seconds,
    )?;
    validate_rate(writes, "acknowledgedItemsPerSecond", acked_items, seconds)?;
    validate_latency(reads, "verifiedLatencyMs", expected_read_calls)?;
    validate_latency(writes, "acknowledgedLatencyMs", acked_calls)?;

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
    if full
        .checked_add(partial)
        .and_then(|n| n.checked_add(absent))
        != Some(expected_candidates)
        || full < acked_items
        || integer(field(storage, "acknowledgedWrites")?, "acknowledgedWrites")? != acked_items
        || integer(field(storage, "seedCopies")?, "seedCopies")? != 96
        || integer(field(storage, "sentinelCopies")?, "sentinelCopies")? != 3
        || integer(field(storage, "owners")?, "owners")? != 12
        || storage["groups"] != 4
        || storage["quick"] != quick
        || count(&trial.restart, "verifiedSentinelCopies")? != 3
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
    let rss_sum = processes.values().try_fold(0_u64, |sum, process| {
        let rss = count(process, "rssKiB")?;
        if count(process, "lifetimeHwmKiB")? < rss {
            return Err("process lifetime HWM is below sampled RSS".to_owned());
        }
        sum.checked_add(rss)
            .ok_or_else(|| "process RSS total overflow".to_owned())
    })?;
    if rss_sum != count(memory, "rssTotalKiB")? {
        return Err("reported process RSS total does not reconcile".into());
    }

    let read_overlap = count(reads, "successfulCallsOverlappingOtherTraffic")?;
    let write_overlap = count(writes, "successfulCallsOverlappingOtherTraffic")?;
    let startup_overlap = nonnegative(&trial.restart, "verifiedReadWriteStartupOverlapMs")?;
    let owner_startup = nonnegative(&trial.restart, "ownerStartToReadyMs")?;
    nonnegative(&trial.restart, "readyToObservedEmptyDebtMs")?;
    nonnegative(&trial.restart, "mixedEndToObservedEmptyDebtMs")?;
    let mixed_pass = bool_field(field(mixed, "passed")?, "mixed passed")?;
    let restart_pass = bool_field(field(&trial.restart, "passed")?, "restart passed")?;
    if read_overlap > expected_read_calls
        || write_overlap > acked_calls
        || (read_overlap > 0) != (write_overlap > 0)
        || mixed_pass != (write_overlap > 0)
        || startup_overlap > owner_startup
        || (startup_overlap > 0.0 && !mixed_pass)
        || restart_pass != (mixed_pass && startup_overlap > 0.0)
    {
        return Err("mixed and startup overlap witnesses disagree".into());
    }
    if trial.mode == CANDIDATE {
        if trial.exit != 0
            || !restart_pass
            || refused != 0
            || full != expected_candidates
            || partial != 0
            || absent != 0
        {
            return Err(
                "candidate trial did not pass complete mixed and restart verification".into(),
            );
        }
    } else if trial.exit != if restart_pass { 0 } else { 1 } {
        return Err("baseline exit disagrees with reported mixed restart outcome".into());
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trial(mode: &str, pass: bool) -> Trial {
        let candidate = mode == CANDIDATE;
        let (acked, refused, successful_write_overlap) =
            if candidate { (512, 0, 3) } else { (0, 128, 0) };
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
                "binarySha256":if candidate {"a".repeat(64)} else {"b".repeat(64)},
                "name":"forge-readwidth-restart-v1", "initialDebtByGroup":[1,0,0,0],
                "ownerByteLimit":8388608, "restartTrigger":"measured_join",
                "returningGroup":0, "returningMember":2, "sentinelBytes":32768}),
            mixed: json!({"type":"mixed", "profile":"restart", "parallel":true, "result": {
                "passed":candidate, "workload":"forge-readwidth-mixed-v1", "traceSha256":"c".repeat(64),
                "quick":false,"groups":4, "seconds":1.0,"postWriteError":null,"postWriteVerifiedItems":acked, "blobBytes":32768, "callsPerClient":64, "readClients":4,
                "writeClients":2, "readItemsPerCall":32, "writeItemsPerCall":4,
                "reads":{"attemptedCalls":256,"verifiedCalls":256,"verifiedItems":8192,"verifiedItemsPerSecond":8192.0,"errorReasons":{},"refusedCalls":0,"refusalReasons":{},
                    "successfulCallsOverlappingOtherTraffic":successful_write_overlap, "verifiedLatencyMs":{"samples":256,"p99":10.0}},
                "writes":{"attemptedCalls":128,"acknowledgedCalls":if candidate {128} else {0},
                    "acknowledgedItems":acked,"postWriteVerifiedItems":acked,"refusedCalls":refused,
                    "refusalReasons":if candidate {json!({})} else {json!({"rpc ResourceExhausted owner unary queue full":128})},
                    "errorReasons":{}, "successfulCallsOverlappingOtherTraffic":successful_write_overlap,
                    "acknowledgedItemsPerSecond":acked,
                    "acknowledgedLatencyMs":{"samples":if candidate {128} else {0}, "p99":if candidate {json!(5.0)} else {Value::Null}}}
            }}),
            storage: json!({"fullCandidateKeys":if candidate {512} else {4},
                "partialCandidateKeys":if candidate {0} else {20}, "absentCandidateKeys":if candidate {0} else {488},
                "acknowledgedWrites":acked,"groups":4,"quick":false,"seedCopies":96,"sentinelCopies":3,"owners":12,
                "allOwnerSummariesMatchIndependentContents":true}),
            restart: json!({"passed":candidate,"verifiedReadWriteStartupOverlapMs":if candidate {3.0} else {0.0},
                "ownerStartToReadyMs":10.0, "mixedEndToObservedEmptyDebtMs":1000.0,
                "acknowledgedWriteIdentities":acked,"verifiedSentinelCopies":3,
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
        changed.schedule["host"]["arch"] = json!("x86_64");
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
    fn bounds_input_reads_before_utf8_and_json_decoding() {
        use std::io::{BufReader, repeat};

        let line = repeat(b'x');
        assert!(
            parse(BufReader::new(line))
                .unwrap_err()
                .contains("line 1 exceeds")
        );
        let block = vec![b'x'; (MAX_LINE_BYTES - 1) as usize];
        let block = [block, vec![b'\n']].concat();
        let long = (0..17)
            .flat_map(|_| block.iter().copied())
            .collect::<Vec<_>>();
        assert!(
            parse(long.as_slice())
                .unwrap_err()
                .contains("log exceeds 16 MiB")
        );
    }

    #[test]
    fn rejects_between_pair_drift() {
        let mut trials = vec![
            trial(BASELINE, false),
            trial(CANDIDATE, true),
            trial(CANDIDATE, true),
            trial(BASELINE, false),
        ];
        trials[2].schedule["binarySha256"] = json!("d".repeat(64));
        assert!(
            summarize(trials.clone())
                .unwrap_err()
                .contains("binary hash")
        );
        trials[2].schedule["binarySha256"] = trials[1].schedule["binarySha256"].clone();
        for t in &mut trials[2..] {
            t.mixed["result"]["traceSha256"] = json!("e".repeat(64));
        }
        assert!(
            summarize(trials)
                .unwrap_err()
                .contains("mismatched workload settings")
        );
    }

    #[test]
    fn quick_profile_accounts_for_fixed_size_sentinel() {
        let quick = |mut t: Trial, candidate: bool| {
            t.schedule["quick"] = json!(true);
            t.storage["quick"] = json!(true);
            let m = &mut t.mixed["result"];
            m["quick"] = json!(true);
            m["blobBytes"] = json!(8192);
            m["callsPerClient"] = json!(8);
            for k in ["attemptedCalls", "verifiedCalls"] {
                m["reads"][k] = json!(32);
            }
            for k in ["verifiedItems", "verifiedItemsPerSecond"] {
                m["reads"][k] = json!(1024);
            }
            m["reads"]["verifiedLatencyMs"]["samples"] = json!(32);
            m["writes"]["attemptedCalls"] = json!(16);
            if candidate {
                for k in [
                    "acknowledgedItems",
                    "acknowledgedItemsPerSecond",
                    "postWriteVerifiedItems",
                ] {
                    m["writes"][k] = json!(64);
                }
                m["postWriteVerifiedItems"] = json!(64);
                m["writes"]["acknowledgedCalls"] = json!(16);
                m["writes"]["acknowledgedLatencyMs"]["samples"] = json!(16);
                t.storage["acknowledgedWrites"] = json!(64);
                t.restart["acknowledgedWriteIdentities"] = json!(64);
                t.storage["fullCandidateKeys"] = json!(64);
            } else {
                m["writes"]["refusedCalls"] = json!(16);
                m["writes"]["refusalReasons"]["rpc ResourceExhausted owner unary queue full"] =
                    json!(16);
                t.storage["absentCandidateKeys"] = json!(40);
            }
            t
        };
        let base = quick(trial(BASELINE, false), false);
        let candidate = quick(trial(CANDIDATE, true), true);
        let report = summarize(vec![base.clone(), candidate.clone(), candidate, base]).unwrap();
        assert_eq!(
            report["logicalOwnerBytesLowerBound"][CANDIDATE]["median"],
            json!(2_457_600.0)
        );
    }

    #[test]
    fn rejects_inconsistent_outcomes_and_overflow() {
        let good = trial(CANDIDATE, true);
        let mut bad = good.clone();
        bad.mixed["result"]["writes"]["acknowledgedLatencyMs"]["p99"] = Value::Null;
        assert!(
            validate_trial(&bad)
                .unwrap_err()
                .contains("successful calls")
        );
        let mut bad = good.clone();
        bad.mixed["result"]["postWriteError"] = json!("bad bytes");
        assert!(validate_trial(&bad).unwrap_err().contains("readback"));
        let mut bad = trial(BASELINE, false);
        bad.mixed["result"]["writes"]["refusedCalls"] = json!(129);
        assert!(validate_trial(&bad).unwrap_err().contains("write counts"));
        let mut bad = good.clone();
        bad.storage["fullCandidateKeys"] = json!(u64::MAX);
        bad.storage["partialCandidateKeys"] = json!(1);
        assert!(
            validate_trial(&bad)
                .unwrap_err()
                .contains("storage verdict")
        );
        let mut bad = good;
        bad.restart["memoryAfterDrain"]["processes"]["client"]["rssKiB"] = json!(u64::MAX);
        bad.restart["memoryAfterDrain"]["processes"]["client"]["lifetimeHwmKiB"] = json!(u64::MAX);
        assert!(
            validate_trial(&bad)
                .unwrap_err()
                .contains("RSS total overflow")
        );
    }

    #[test]
    fn reconciles_rpc_and_item_refusals_with_acknowledged_items() {
        let mut baseline = trial(BASELINE, false);
        let mixed = &mut baseline.mixed["result"];
        mixed["postWriteVerifiedItems"] = json!(3);
        let writes = &mut mixed["writes"];
        writes["acknowledgedItems"] = json!(3);
        writes["acknowledgedItemsPerSecond"] = json!(3);
        writes["postWriteVerifiedItems"] = json!(3);
        writes["refusalReasons"] = json!({
            "rpc ResourceExhausted owner unary queue full": 127,
            "item ResourceExhausted owner capacity": 1
        });
        baseline.storage["acknowledgedWrites"] = json!(3);
        baseline.restart["acknowledgedWriteIdentities"] = json!(3);
        validate_trial(&baseline).unwrap();

        let mut bad = baseline.clone();
        bad.mixed["result"]["writes"]["refusalReasons"]["item ResourceExhausted owner capacity"] =
            json!(2);
        assert!(
            validate_trial(&bad)
                .unwrap_err()
                .contains("refusal reasons")
        );

        baseline.mixed["result"]["writes"]["refusalReasons"] = json!({
            "rpc ResourceExhausted owner unary queue full": 129
        });
        assert!(
            validate_trial(&baseline)
                .unwrap_err()
                .contains("refusal reasons")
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
        values[middle - 1].midpoint(values[middle])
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
        "ready_to_observed_empty_debt_ms" => field(&trial.restart, "readyToObservedEmptyDebtMs")?,
        "mixed_end_to_observed_empty_debt_ms" => {
            field(&trial.restart, "mixedEndToObservedEmptyDebtMs")?
        }
        "rss_total_kib" => field(field(&trial.restart, "memoryAfterDrain")?, "rssTotalKiB")?,
        "process_hwm_sum_kib" => {
            let map = field(field(&trial.restart, "memoryAfterDrain")?, "processes")?
                .as_object()
                .ok_or_else(|| "memory process map missing".to_owned())?;
            let sum = map.values().try_fold(0_u64, |sum, process| {
                sum.checked_add(count(process, "lifetimeHwmKiB")?)
                    .ok_or_else(|| "process HWM total overflow".to_owned())
            })?;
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
    let common_settings = settings(&trials[0]);
    let binaries = [
        &trials[0].schedule["binarySha256"],
        &trials[1].schedule["binarySha256"],
    ];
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
        if pair.iter().any(|trial| settings(trial) != common_settings) {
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
        if [
            &base.schedule["binarySha256"],
            &candidate.schedule["binarySha256"],
        ] != binaries
        {
            return Err(format!("pair {} changes a service binary hash", index + 1));
        }
        pairs.push((base, candidate));
    }
    let mut modes = BTreeMap::new();
    let names = [
        "read_items_per_second",
        "write_items_per_second",
        "read_p99_ms",
        "write_p99_ms",
        "startup_overlap_ms",
        "ready_to_observed_empty_debt_ms",
        "mixed_end_to_observed_empty_debt_ms",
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
            // Workload validation bounds every count and both payload sizes.
            let fixed = count(&trial.storage, "seedCopies")? * blob_bytes
                + count(&trial.storage, "sentinelCopies")?
                    * count(&trial.schedule, "sentinelBytes")?;
            Ok::<_, String>((
                fixed + (full * 3 + partial) * blob_bytes,
                fixed + (full * 3 + partial * 2) * blob_bytes,
            ))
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
        "alternatingOrder": true, "sameSettingsWithinPairs": true, "sameSettingsAcrossPairs": true,
        "binarySha256ByMode": {(BASELINE): binaries[0], (CANDIDATE): binaries[1]},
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

//! Compare two logs of three alternating pairs each from rejoin-load --pressure.
//! Pass the logs in run order. Each pair is two adjacent trials, and the
//! first trial defines the subtraction baseline for all six pairs.
//! The p99 summaries describe the distribution of trial p99 values.
#![forbid(unsafe_code)]

use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    ffi::OsStr,
    fs::File,
    io::{self, Read},
};

type Result<T> = std::result::Result<T, String>;
const MAX_LOG: u64 = 1 << 20;
const ROWS: [&str; 4] = ["workload", "backlog", "pressure", "pressure_recovery"];
const LABELS: [&str; 12] = [
    "completedBeforeWindow",
    "completedDuringWindow",
    "remainingAtWindowEnd",
    "observedWindowMs",
    "ownerReadyToWindowStartMs",
    "windowEndToObservedDrainMs",
    "clientTwoRpcOverlap",
    "clientTwoRpcOverlapThroughReturn",
    "acknowledged",
    "refused",
    "allP99Ms",
    "acknowledgedP99Ms",
];

struct Trial {
    workload: Value,
    binary: String,
    local_verify: Option<bool>,
    measurements: [f64; LABELS.len()],
    outcomes: BTreeMap<String, u64>,
}

fn require(ok: bool, reason: &str) -> Result<()> {
    if ok { Ok(()) } else { Err(reason.into()) }
}

fn count(row: &Value, key: &str, max: u64) -> Result<u64> {
    row[key]
        .as_u64()
        .filter(|&n| n <= max)
        .ok_or_else(|| format!("invalid count {key}"))
}

fn number(row: &Value, key: &str, min: f64, max: f64) -> Result<f64> {
    row[key]
        .as_f64()
        .filter(|n| (min..=max).contains(n))
        .ok_or_else(|| format!("invalid measurement {key}"))
}

fn fingerprint(row: &Value, key: &str) -> Result<String> {
    row[key]
        .as_str()
        .filter(|s| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
        .map(str::to_owned)
        .ok_or_else(|| format!("invalid {key}"))
}

fn trial([mut workload, backlog, pressure, recovered]: [Value; 4]) -> Result<Trial> {
    require(
        workload["name"] == "forge-rejoin-pressure-v1",
        "unsupported workload",
    )?;
    fingerprint(&workload, "workloadSha256")?;
    require(workload["host"].is_object(), "missing host metadata")?;
    for (key, expected) in [
        ("backlogEntries", 96),
        ("backlogObjectBytes", 32768),
        ("authorityWriters", 2),
        ("authorityObjectBytes", 262144),
        ("maxWritesPerWriter", 14),
        ("frameBytes", 32768),
        ("frameIntervalMs", 120),
        ("windowMs", 6000),
    ] {
        require(
            workload[key] == expected,
            &format!("unexpected workload parameter {key}"),
        )?;
    }
    let binary = fingerprint(&workload, "binarySha256")?;
    let metadata = workload.as_object_mut().expect("validated workload object");
    metadata.remove("binarySha256");
    let local_verify = metadata
        .remove("localVerify")
        .map(|value| value.as_bool().ok_or("invalid localVerify flag"))
        .transpose()?;

    let traffic = &backlog["traffic"];
    require(
        traffic["attempted"] == 96
            && traffic["acknowledged"] == 96
            && traffic["acknowledgedByEdgeAndGroup"] == json!([[48, 0], [48, 0]])
            && traffic["admissionRefusals"] == 0
            && traffic["availabilityRefusals"] == 0
            && traffic["otherErrors"] == 0
            && traffic["codes"] == json!({"Ok": 96}),
        "incomplete backlog admission",
    )?;
    let before = count(&pressure, "completedBeforeWindow", 96)?;
    let during = count(&pressure, "completedDuringWindow", 96)?;
    let remaining = count(&pressure, "remainingAtWindowEnd", 96)?;
    require(
        before + during + remaining == 96,
        "repair queue arithmetic mismatch",
    )?;
    let window = number(&pressure, "observedWindowMs", 6000.0, 48000.0)?;
    let ready = number(&pressure, "ownerReadyToWindowStartMs", 0.0, 48000.0)?;
    let drain = number(&recovered, "windowEndToObservedDrainMs", 0.0, 48000.0)?;
    require(
        window + ready + drain <= 48000.0,
        "timing exceeds trial deadline",
    )?;
    let return_overlap = number(&pressure, "clientTwoRpcOverlapThroughReturn", 0.95, 1.0)?;
    let fg = &pressure["foreground"];
    let overlap = number(fg, "clientTwoRpcOverlap", 0.95, 1.0)?;
    let attempted = count(fg, "attemptsCompleted", 28)?;
    let ack = count(fg, "acknowledged", 28)?;
    let refused = count(fg, "refused", 28)?;
    let lanes = fg["acknowledgedByWriter"]
        .as_array()
        .ok_or("missing writer counts")?;
    require(
        lanes.len() == 2
            && lanes
                .iter()
                .all(|lane| matches!(lane.as_u64(), Some(1..=14)))
            && lanes.iter().filter_map(Value::as_u64).sum::<u64>() == ack
            && attempted == ack + refused
            && fg["acknowledgedLogicalBytes"] == ack * 262144,
        "foreground admission arithmetic mismatch",
    )?;
    let mut outcomes = BTreeMap::new();
    for (code, n) in fg["outcomes"]
        .as_object()
        .ok_or("missing foreground outcomes")?
    {
        require(
            matches!(
                code.as_str(),
                "Ok" | "ResourceExhausted" | "Unavailable" | "DeadlineExceeded"
            ),
            &format!("unexpected foreground outcome {code}"),
        )?;
        let n = n
            .as_u64()
            .filter(|n| (1..=28).contains(n))
            .ok_or("invalid outcome count")?;
        outcomes.insert(code.clone(), n);
    }
    require(
        outcomes.get("Ok") == Some(&ack) && outcomes.values().sum::<u64>() == attempted,
        "foreground outcomes do not account for completions",
    )?;
    let p99 = number(fg, "allP99Ms", 0.0, 48000.0)?;
    let ack_p99 = number(fg, "acknowledgedP99Ms", 0.0, 48000.0)?;
    // At most 28 samples means nearest-rank p99 is the maximum.
    require(p99 >= ack_p99, "allP99Ms is below acknowledgedP99Ms")?;
    require(
        refused != 0 || p99 == ack_p99,
        "p99 differs for identical populations",
    )?;

    let verified = count(&recovered, "verifiedForegroundAcknowledgements", 28)?;
    // Two primed writers can each finish one more upload after the window.
    // The final ledger may also include writes that completed before it.
    require(
        recovered["passed"] == true
            && recovered["finalDebtByGroup"] == json!([0, 0])
            && recovered["verifiedBacklogCopies"] == 288
            && verified >= ack
            && verified + refused <= 28
            && recovered["verifiedForegroundCopies"] == verified * 3,
        "incomplete final verification or copy accounting",
    )?;

    Ok(Trial {
        workload,
        binary,
        local_verify,
        outcomes,
        measurements: [
            before as f64,
            during as f64,
            remaining as f64,
            window,
            ready,
            drain,
            overlap,
            return_overlap,
            ack as f64,
            refused as f64,
            p99,
            ack_p99,
        ],
    })
}

fn parse(log: &str) -> Result<Vec<Trial>> {
    let mut records = Vec::new();
    let mut trials = Vec::new();
    for (i, line) in log.lines().enumerate() {
        let line = line.trim();
        if let Some(status) = line.strip_prefix("FORGE_VM_EXIT=") {
            require(
                status == "0",
                &format!("failed FORGE_VM_EXIT on line {}", i + 1),
            )?;
            continue;
        }
        if !line.starts_with('{') {
            continue;
        }
        let row: Value =
            serde_json::from_str(line).map_err(|error| format!("line {}: {error}", i + 1))?;
        require(
            trials.len() < 6 && row["type"] == ROWS[records.len()],
            &format!("unexpected record on line {}", i + 1),
        )?;
        records.push(row);
        if records.len() == ROWS.len() {
            let rows = std::mem::take(&mut records)
                .try_into()
                .expect("four records");
            trials
                .push(trial(rows).map_err(|error| format!("trial {}: {error}", trials.len() + 1))?);
        }
    }
    require(
        records.is_empty() && trials.len() == 6,
        "expected three complete pairs per log",
    )?;
    Ok(trials)
}

fn stats(mut samples: Vec<f64>) -> Value {
    samples.sort_unstable_by(f64::total_cmp);
    json!({"min": samples[0], "median": (samples[2] + samples[3]) / 2.0, "max": samples[5]})
}

fn report(trials: Vec<Trial>) -> Result<Value> {
    require(trials.len() == 12, "expected six pairs")?;
    let first = &trials[0];
    let second = &trials[1];
    let identity = |t: &Trial| (t.binary.clone(), t.local_verify);
    let variants = [identity(first), identity(second)];
    let valid_mode = match (first.local_verify, second.local_verify) {
        (None, None) | (Some(false), Some(false)) => first.binary != second.binary,
        (Some(a), Some(b)) => first.binary == second.binary && a != b,
        _ => false,
    };
    require(
        valid_mode,
        "expected distinct binaries or opposite localVerify flags on one binary",
    )?;
    let mut groups = [Vec::new(), Vec::new()];
    let mut deltas = Vec::new();
    for (i, pair) in trials.as_chunks::<2>().0.iter().enumerate() {
        let [a, b] = [&pair[i % 2], &pair[1 - i % 2]];
        require(
            identity(a) == variants[0] && identity(b) == variants[1],
            &format!("pair {} does not follow alternating order", i + 1),
        )?;
        require(
            pair.iter().all(|t| t.workload == first.workload),
            &format!("pair {} has incompatible workload or host metadata", i + 1),
        )?;
        groups[0].push(a);
        groups[1].push(b);
        deltas.push(std::array::from_fn::<_, { LABELS.len() }, _>(|j| {
            b.measurements[j] - a.measurements[j]
        }));
    }
    let summaries: Vec<_> = groups
        .into_iter()
        .zip(variants)
        .map(|(group, (binary, local))| {
            let mut outcomes = BTreeMap::<&str, u64>::new();
            for trial in &group {
                for (code, n) in &trial.outcomes {
                    *outcomes.entry(code).or_default() += n;
                }
            }
            let measurements: BTreeMap<_, _> = LABELS
                .into_iter()
                .enumerate()
                .map(|(j, label)| {
                    (
                        label,
                        stats(group.iter().map(|t| t.measurements[j]).collect()),
                    )
                })
                .collect();
            json!({"binarySha256":binary, "localVerify":local, "measurements":measurements,
              "foregroundOutcomes":outcomes})
        })
        .collect();
    let paired: BTreeMap<_, _> = LABELS
        .into_iter()
        .enumerate()
        .map(|(j, label)| {
            let samples: Vec<_> = deltas.iter().map(|pair| pair[j]).collect();
            (
                label,
                json!({"byPair":samples, "stats":stats(samples.clone())}),
            )
        })
        .collect();
    Ok(
        json!({"workload":first.workload, "pairs":6, "variants":summaries,
        "pairedDeltasSecondMinusFirst":paired}),
    )
}

fn read(path: &OsStr) -> Result<Vec<Trial>> {
    let file = File::open(path).map_err(|error| error.to_string())?;
    require(
        file.metadata()
            .map_err(|error| error.to_string())?
            .is_file(),
        "expected a regular log file",
    )?;
    let mut log = String::new();
    file.take(MAX_LOG + 1)
        .read_to_string(&mut log)
        .map_err(|error| error.to_string())?;
    require(log.len() as u64 <= MAX_LOG, "log exceeds 1 MiB")?;
    parse(&log)
}

fn run() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let (Some(first), Some(second), None) = (args.next(), args.next(), args.next()) else {
        return Err("usage: pressure-summary FIRST_LOG SECOND_LOG".into());
    };
    let mut trials = read(&first).map_err(|error| format!("first log: {error}"))?;
    trials.extend(read(&second).map_err(|error| format!("second log: {error}"))?);
    serde_json::to_writer_pretty(io::stdout().lock(), &report(trials)?)
        .map_err(|error| error.to_string())?;
    println!();
    Ok(())
}

fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(binary: char, completed: u64) -> [Value; 4] {
        [
            json!({"type":"workload", "name":"forge-rejoin-pressure-v1",
                   "binarySha256":binary.to_string().repeat(64), "host":{"arch":"aarch64"},
                   "workloadSha256":"c".repeat(64), "backlogEntries":96,
                   "backlogObjectBytes":32768, "authorityWriters":2, "authorityObjectBytes":262144,
                   "maxWritesPerWriter":14, "frameBytes":32768, "frameIntervalMs":120, "windowMs":6000}),
            json!({"type":"backlog", "traffic":{"attempted":96, "acknowledged":96,
                   "acknowledgedByEdgeAndGroup":[[48,0],[48,0]], "admissionRefusals":0,
                   "availabilityRefusals":0, "otherErrors":0, "codes":{"Ok":96}}}),
            json!({"type":"pressure", "completedBeforeWindow":0, "completedDuringWindow":completed,
                   "remainingAtWindowEnd":96-completed, "observedWindowMs":6002,
                   "ownerReadyToWindowStartMs":1, "clientTwoRpcOverlapThroughReturn":0.96,
                   "foreground":{"attemptsCompleted":14, "acknowledged":13, "refused":1,
                   "acknowledgedByWriter":[6,7], "outcomes":{"Ok":13,"ResourceExhausted":1},
                   "acknowledgedLogicalBytes":3407872, "allP99Ms":950 + completed,
                   "acknowledgedP99Ms":900 + completed, "clientTwoRpcOverlap":0.98}}),
            json!({"type":"pressure_recovery", "passed":true, "finalDebtByGroup":[0,0],
                   "verifiedBacklogCopies":288, "verifiedForegroundAcknowledgements":15,
                   "verifiedForegroundCopies":45, "windowEndToObservedDrainMs":12}),
        ]
    }

    fn trials(local: bool) -> Vec<Trial> {
        (0..12)
            .map(|index| {
                let candidate = index % 2 != index / 2 % 2;
                let binary = if candidate && !local { 'b' } else { 'a' };
                let mut values = rows(binary, if candidate { 96 } else { 0 });
                if local {
                    values[0]["localVerify"] = json!(candidate);
                }
                trial(values).unwrap()
            })
            .collect()
    }

    #[test]
    fn accepts_streamed_comparisons_with_explicit_mode() {
        let mut pair = trials(false);
        for trial in &mut pair {
            trial.local_verify = Some(false);
        }
        assert!(report(pair).is_ok());
    }

    #[test]
    fn summarizes_both_modes_and_signed_deltas() {
        for local in [false, true] {
            let result = report(trials(local)).unwrap();
            let deltas = &result["pairedDeltasSecondMinusFirst"];
            assert_eq!(
                deltas["completedDuringWindow"]["byPair"],
                json!(vec![96.0; 6])
            );
            assert_eq!(deltas["remainingAtWindowEnd"]["stats"]["median"], -96.0);
            assert_eq!(deltas["allP99Ms"]["stats"]["median"], 96.0);
            assert_eq!(
                result["variants"][0]["foregroundOutcomes"]["ResourceExhausted"],
                6
            );
        }
    }

    #[test]
    fn rejects_incompatible_fingerprints_and_order() {
        let mut data = trials(false);
        data[11].workload["workloadSha256"] = json!("d".repeat(64));
        assert!(report(data).unwrap_err().contains("incompatible workload"));
        let mut data = trials(true);
        data.swap(2, 3);
        assert!(report(data).unwrap_err().contains("alternating order"));
    }

    #[test]
    fn rejects_bad_accounting_and_pressure() {
        for (row, key, value, reason) in [
            (1, "traffic", json!({}), "backlog admission"),
            (2, "remainingAtWindowEnd", json!(1), "repair queue"),
            (2, "observedWindowMs", json!(5999), "observedWindowMs"),
            (
                2,
                "clientTwoRpcOverlapThroughReturn",
                json!(0.94),
                "Overlap",
            ),
            (3, "verifiedForegroundCopies", json!(44), "copy accounting"),
            (3, "finalDebtByGroup", json!([1, 0]), "copy accounting"),
        ] {
            let mut values = rows('a', 96);
            values[row][key] = value;
            assert!(trial(values).err().unwrap().contains(reason));
        }
        let mut values = rows('a', 96);
        values[2]["foreground"]["outcomes"]["Ok"] = json!(14);
        assert!(trial(values).err().unwrap().contains("foreground outcomes"));
    }

    #[test]
    fn checks_driver_outcomes_and_maximum_latency_order() {
        for code in ["ResourceExhausted", "Unavailable", "DeadlineExceeded"] {
            let mut values = rows('a', 96);
            values[2]["foreground"]["outcomes"] = json!({"Ok":13, (code):1});
            assert!(trial(values).is_ok());
        }
        let mut values = rows('a', 96);
        values[2]["foreground"]["outcomes"] = json!({"Ok":13, "Internal":1});
        assert!(
            trial(values)
                .err()
                .unwrap()
                .contains("unexpected foreground outcome Internal")
        );

        let mut values = rows('a', 96);
        values[2]["foreground"]["allP99Ms"] = json!(995);
        assert!(
            trial(values)
                .err()
                .unwrap()
                .contains("below acknowledgedP99Ms")
        );
    }

    #[test]
    fn requires_complete_and_ordered_records() {
        let jsonl = rows('a', 0).map(|row| row.to_string()).join("\n");
        let log = format!("Linux harness\r\n{jsonl}\r\nFORGE_VM_EXIT=0\n");
        assert_eq!(parse(&log.repeat(6)).unwrap().len(), 6);
        assert!(parse(&log.repeat(5)).is_err());
        assert!(parse(&log.repeat(7)).is_err());
        assert!(parse(&format!("{log}{{broken\n")).is_err());
        assert!(parse(&format!("{{\"type\":\"pressure\"}}\n{log}")).is_err());
    }

    #[test]
    fn rejects_failed_vm_exit_even_with_complete_trials() {
        let jsonl = rows('a', 0).map(|row| row.to_string()).join("\n");
        let log = format!("{jsonl}\n").repeat(6);
        assert!(parse(&log).is_ok());
        assert!(parse(&format!("{log}FORGE_VM_EXIT=0\r\n")).is_ok());
        for status in ["1", "137", "unknown"] {
            let input = format!("{log}FORGE_VM_EXIT={status}\r\nFORGE_VM_EXIT=0\n");
            assert!(
                parse(&input)
                    .err()
                    .unwrap()
                    .contains("failed FORGE_VM_EXIT")
            );
        }
    }
}

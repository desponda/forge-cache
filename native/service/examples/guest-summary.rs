//! Compare completed guest-load scale verify records in ordered owner triplets.
//! Each triplet is one trial with 3, 6 and 12 owner guests on one physical host.
//!
//! Pass one JSON report file per topology, in that order, then repeat the
//! triplet for each paired trial. The reports must match in workload range,
//! client count and placement distribution. Example tests check paired math
//! and reject mismatched, incomplete, duplicate-field and oversized reports.
//! Run them with `cargo test --example guest-summary`. See
//! `docs/GUEST_SCALE.md` for the command and evidence limits.
#![forbid(unsafe_code)]

use serde_json::{Deserializer, Map, Value, json};
use std::{
    collections::BTreeSet,
    env, fs,
    io::{self, Read, Write},
    path::Path,
};

const OWNERS: [u64; 3] = [3, 6, 12];
const MAX_TRIALS: usize = 32;
const MAX_REPORT_BYTES: usize = 8192;
const MAX_ITEMS: u64 = 1 << 20;
const BLOB_BYTES: u64 = 128 << 10;
const BATCH_ITEMS: u64 = 16;
const USAGE: &str = "usage: guest-summary 3_OWNER_JSON 6_OWNER_JSON 12_OWNER_JSON [3_OWNER_JSON 6_OWNER_JSON 12_OWNER_JSON ...]";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Workload {
    first: u64,
    count: u64,
    clients: u64,
    groups: [u64; 4],
}

#[derive(Debug)]
struct Run {
    workload: Workload,
    bytes_per_second: f64,
    observed_p99_ms: f64,
}

fn invalid(reason: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason.into())
}

fn require(condition: bool, reason: &'static str) -> io::Result<()> {
    if condition {
        Ok(())
    } else {
        Err(invalid(reason))
    }
}

fn whitespace(input: &str) -> &str {
    input.trim_start_matches([' ', '\t', '\r', '\n'])
}

// serde_json's map keeps only the last occurrence of a duplicate field.
// Walk each accepted object layer before inserting to reject ambiguity.
fn object(input: &str, allow_child_objects: bool) -> io::Result<Value> {
    let mut rest = whitespace(input)
        .strip_prefix('{')
        .ok_or_else(|| invalid("expected a JSON object"))?;
    let mut fields = Map::new();
    loop {
        let mut keys = Deserializer::from_str(rest).into_iter::<String>();
        let key = keys.next().ok_or_else(|| invalid("missing JSON key"))??;
        rest = whitespace(&rest[keys.byte_offset()..])
            .strip_prefix(':')
            .ok_or_else(|| invalid("missing JSON field separator"))?;
        let mut values = Deserializer::from_str(rest).into_iter::<Value>();
        let mut value = values
            .next()
            .ok_or_else(|| invalid("missing JSON value"))??;
        let end = values.byte_offset();
        if value.is_object() {
            require(allow_child_objects, "unexpected nested JSON object")?;
            value = object(&rest[..end], false)?;
        }
        require(fields.insert(key, value).is_none(), "duplicate JSON field")?;
        rest = whitespace(&rest[end..]);
        if let Some(next) = rest.strip_prefix(',') {
            rest = next;
        } else if rest
            .strip_prefix('}')
            .is_some_and(|tail| whitespace(tail).is_empty())
        {
            return Ok(Value::Object(fields));
        } else {
            return Err(invalid("expected one complete JSON object"));
        }
    }
}

fn count(report: &Value, field: &str) -> io::Result<u64> {
    report[field]
        .as_u64()
        .ok_or_else(|| invalid(format!("invalid {field}")))
}

fn positive(number: f64) -> bool {
    number.is_finite() && number > 0.0
}

fn number(report: &Value, field: &str) -> io::Result<f64> {
    report[field]
        .as_f64()
        .filter(|&n| positive(n))
        .ok_or_else(|| invalid(format!("invalid {field}")))
}

fn group_counts<const N: usize>(report: &Value, field: &str) -> io::Result<[u64; N]> {
    let values = report[field]
        .as_array()
        .filter(|a| a.len() == N)
        .ok_or_else(|| invalid("wrong initial group count"))?;
    let mut counts = [0; N];
    for (count, value) in counts.iter_mut().zip(values) {
        *count = value
            .as_u64()
            .filter(|&n| n <= MAX_ITEMS)
            .ok_or_else(|| invalid("invalid initial group item count"))?;
    }
    Ok(counts)
}

fn rate_agrees(reported: f64, expected: f64) -> bool {
    positive(expected) && (reported / expected - 1.0).abs() <= 1e-12
}

fn parse(input: &str) -> io::Result<Run> {
    require(
        input.len() <= MAX_REPORT_BYTES,
        "scale report exceeds 8192 bytes",
    )?;
    let row = object(input, true)?;
    require(
        row.as_object().is_some_and(|fields| fields.len() == 20)
            && row["workload"] == "guest-load-scale-v1"
            && row["mode"] == "verify"
            && row["passed"] == true
            && row["failures"].as_array().is_some_and(Vec::is_empty),
        "expected a completed guest-load-scale-v1 verify report",
    )?;
    require(
        (1..=u16::MAX as u64).contains(&count(&row, "port")?),
        "invalid port",
    )?;
    let first = count(&row, "first")?;
    let items = count(&row, "requestedCount")?;
    let clients = count(&row, "clients")?;
    require(
        (1..=MAX_ITEMS).contains(&items)
            && (1..=4).contains(&clients)
            && first.checked_add(items - 1).is_some()
            && count(&row, "count")? == items
            && count(&row, "blobBytes")? == BLOB_BYTES
            && count(&row, "batchItems")? == BATCH_ITEMS
            && count(&row, "totalBytes")? == items * BLOB_BYTES,
        "invalid or incomplete workload totals",
    )?;

    let calls = items.div_ceil(BATCH_ITEMS);
    let latency = &row["rpcMs"];
    require(
        count(&row, "rpcCalls")? == calls
            && count(&row, "successfulRpcCalls")? == calls
            && count(&row, "failedRpcCalls")? == 0
            && latency.as_object().is_some_and(|fields| fields.len() == 4)
            && count(latency, "samples")? == calls,
        "invalid or incomplete RPC totals",
    )?;
    let elapsed_ms = number(&row, "elapsedMs")?;
    let percentiles = [
        (50, number(latency, "p50")?),
        (95, number(latency, "p95")?),
        (99, number(latency, "p99")?),
    ];
    for pair in percentiles.windows(2) {
        let [(lower_rank, lower), (upper_rank, upper)] = pair else {
            unreachable!()
        };
        require(
            lower <= upper
                && *upper <= elapsed_ms
                && ((calls * lower_rank).div_ceil(100) != (calls * upper_rank).div_ceil(100)
                    || lower == upper),
            "RPC percentiles disagree with ordering, sample count or elapsed time",
        )?;
    }

    let distribution = &row["completedItemsByInitialGroup"];
    let [a, b, c, d] = group_counts::<4>(distribution, "4")?;
    require(
        distribution
            .as_object()
            .is_some_and(|fields| fields.len() == 3)
            && [a + c, b + d] == group_counts::<2>(distribution, "2")?
            && [items] == group_counts::<1>(distribution, "1")?
            && a + b + c + d == items,
        "initial group distributions disagree",
    )?;

    let seconds = elapsed_ms / 1000.0;
    let bytes_per_second = (items * BLOB_BYTES) as f64 / seconds;
    require(
        rate_agrees(number(&row, "itemsPerSecond")?, items as f64 / seconds)
            && rate_agrees(number(&row, "bytesPerSecond")?, bytes_per_second),
        "throughput disagrees with completed totals and elapsed time",
    )?;
    Ok(Run {
        workload: Workload {
            first,
            count: items,
            clients,
            groups: [a, b, c, d],
        },
        bytes_per_second,
        observed_p99_ms: percentiles[2].1,
    })
}

fn read_report(path: &Path) -> io::Result<Run> {
    let metadata = fs::metadata(path)?;
    require(
        metadata.is_file() && metadata.len() <= MAX_REPORT_BYTES as u64,
        "expected a regular scale report file of at most 8192 bytes",
    )?;
    let mut input = String::new();
    fs::File::open(path)?
        .take(MAX_REPORT_BYTES as u64 + 1)
        .read_to_string(&mut input)?;
    parse(&input)
}

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_unstable_by(f64::total_cmp);
    let middle = values.len() / 2;
    if values.len().is_multiple_of(2) {
        values[middle - 1] / 2.0 + values[middle] / 2.0
    } else {
        values[middle]
    }
}

fn summarize(trials: &[[Run; 3]]) -> io::Result<Value> {
    let workload = trials
        .first()
        .ok_or_else(|| invalid("no comparison triplets"))?[0]
        .workload;
    require(
        trials.iter().flatten().all(|run| run.workload == workload),
        "reports do not share the same FIRST, COUNT, CLIENTS and group distribution",
    )?;
    let mut widths = Vec::with_capacity(OWNERS.len());
    for (column, owners) in OWNERS.into_iter().enumerate() {
        let mut rates = Vec::with_capacity(trials.len());
        let mut speedups = Vec::with_capacity(trials.len());
        let mut observed_p99 = Vec::with_capacity(trials.len());
        for trial in trials {
            let run = &trial[column];
            let speedup = run.bytes_per_second / trial[0].bytes_per_second;
            require(positive(speedup), "invalid paired throughput ratio")?;
            rates.push(run.bytes_per_second);
            speedups.push(speedup);
            observed_p99.push(run.observed_p99_ms);
        }
        let speedup = median(speedups);
        let efficiency = speedup / (owners as f64 / OWNERS[0] as f64);
        require(positive(efficiency), "invalid paired throughput efficiency")?;
        widths.push(json!({
            "ownerGuests": owners,
            "medianBytesPerSecond": median(rates.clone()),
            "bytesPerSecondByTrial": rates,
            "medianSpeedupVs3OwnerGuests": speedup,
            "medianEfficiencyVs3OwnerGuests": efficiency,
            "rpcP99MsByTrial": observed_p99,
            "medianObservedRpcP99Ms": median(observed_p99.clone()),
        }));
    }
    Ok(json!({
        "workload": "guest-summary-v1",
        "scope": "single-physical-host guest comparison",
        "trials": trials.len(),
        "first": workload.first, "count": workload.count, "clients": workload.clients,
        "blobBytes": BLOB_BYTES, "batchItems": BATCH_ITEMS,
        "results": widths,
    }))
}

fn main() -> io::Result<()> {
    let limit = MAX_TRIALS * OWNERS.len();
    let paths: Vec<_> = env::args_os().skip(1).take(limit + 1).collect();
    if paths.is_empty() || paths.len() > limit || paths.len() % OWNERS.len() != 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, USAGE));
    }
    let mut seen = BTreeSet::new();
    let mut trials = Vec::with_capacity(paths.len() / OWNERS.len());
    for [baseline, middle, largest] in paths.as_chunks::<3>().0 {
        let mut load = |name| {
            let path = Path::new(name);
            let result = (|| {
                require(seen.insert(path.canonicalize()?), "report file reused")?;
                read_report(path)
            })();
            result.map_err(|error| invalid(format!("{}: {error}", path.display())))
        };
        trials.push([load(baseline)?, load(middle)?, load(largest)?]);
    }
    writeln!(io::stdout().lock(), "{}", summarize(&trials)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(elapsed_ms: f64, p99: f64) -> Value {
        let items = 49;
        let bytes = items * BLOB_BYTES;
        json!({
            "workload":"guest-load-scale-v1", "mode":"verify", "passed":true, "failures":[],
            "port":8080, "first":100, "requestedCount":items, "count":items, "clients":4,
            "blobBytes":BLOB_BYTES, "batchItems":BATCH_ITEMS, "totalBytes":bytes,
            "rpcCalls":4, "successfulRpcCalls":4, "failedRpcCalls":0,
            "elapsedMs":elapsed_ms,
            "itemsPerSecond":items as f64 / (elapsed_ms / 1000.0),
            "bytesPerSecond":bytes as f64 / (elapsed_ms / 1000.0),
            "rpcMs":{"samples":4, "p50":p99 / 2.0, "p95":p99, "p99":p99},
            "completedItemsByInitialGroup":{"1":[49], "2":[23,26], "4":[13,12,10,14]},
        })
    }

    #[test]
    fn compares_equal_triplets_using_paired_efficiency_and_observed_p99() {
        let run = |ms, p99| parse(&sample(ms, p99).to_string()).unwrap();
        let summary = summarize(&[
            [run(100.0, 5.0), run(50.0, 6.0), run(50.0, 7.0)],
            [run(200.0, 9.0), run(100.0, 10.0), run(50.0, 11.0)],
        ])
        .unwrap();
        assert_eq!(summary["trials"], 2);
        assert_eq!(summary["results"][1]["medianEfficiencyVs3OwnerGuests"], 1.0);
        assert_eq!(
            summary["results"][2]["medianEfficiencyVs3OwnerGuests"],
            0.75
        );
        assert_eq!(summary["results"][2]["medianSpeedupVs3OwnerGuests"], 3.0);
        assert_eq!(summary["results"][1]["rpcP99MsByTrial"], json!([6.0, 10.0]));
        assert_eq!(summary["results"][1]["medianObservedRpcP99Ms"], 8.0);
        assert_eq!(
            summary["results"][2]["medianBytesPerSecond"],
            (49 * BLOB_BYTES) as f64 * 20.0
        );
    }

    #[test]
    fn rejects_nonmatching_workloads_even_when_each_report_is_valid() {
        let standard = sample(100.0, 10.0);
        for (key, value) in [
            ("first", json!(200)),
            ("clients", json!(2)),
            (
                "completedItemsByInitialGroup",
                json!({"1":[49],"2":[23,26],"4":[10,12,13,14]}),
            ),
        ] {
            let mut different = standard.clone();
            different[key] = value;
            let triplet = [
                parse(&standard.to_string()).unwrap(),
                parse(&different.to_string()).unwrap(),
                parse(&standard.to_string()).unwrap(),
            ];
            assert!(summarize(&[triplet]).is_err(), "{key}");
        }
    }

    #[test]
    fn refuses_incomplete_runs_wrong_totals_and_impossible_measurements() {
        let standard = sample(100.0, 10.0);
        for (key, value) in [
            ("mode", json!("seed")),
            ("passed", json!(false)),
            ("failures", json!(["timeout"])),
            ("count", json!(48)),
            ("first", json!(u64::MAX)),
            ("requestedCount", json!(MAX_ITEMS + 1)),
            ("clients", json!(5)),
            ("totalBytes", json!(1)),
            ("rpcCalls", json!(3)),
            ("successfulRpcCalls", json!(3)),
            ("failedRpcCalls", json!(1)),
            ("elapsedMs", json!(0)),
            ("elapsedMs", json!(-1)),
            ("elapsedMs", json!(f64::INFINITY)),
            ("itemsPerSecond", json!(50.0)),
            ("bytesPerSecond", json!(1)),
            (
                "rpcMs",
                json!({"samples":4, "p50":11.0, "p95":10.0, "p99":10.0}),
            ),
            (
                "rpcMs",
                json!({"samples":4, "p50":5.0, "p95":10.0, "p99":11.0}),
            ),
            (
                "rpcMs",
                json!({"samples":4, "p50":0.0, "p95":10.0, "p99":10.0}),
            ),
            (
                "rpcMs",
                json!({"samples":4, "p50":5.0, "p95":200.0, "p99":200.0}),
            ),
            (
                "completedItemsByInitialGroup",
                json!({"1":[49],"2":[24,25],"4":[13,12,10,14]}),
            ),
        ] {
            let mut bad = standard.clone();
            bad[key] = value;
            assert!(parse(&bad.to_string()).is_err(), "{key}");
        }
    }

    #[test]
    fn refuses_multiple_objects_duplicate_fields_and_oversized_input() {
        let record = sample(100.0, 10.0).to_string();
        assert!(parse(&format!("{record}\n{record}")).is_err());
        assert!(parse(&record.replacen("\"p99\":", "\"p99\":1,\"p99\":", 1)).is_err());
        let tail = record.strip_prefix('{').unwrap();
        assert!(parse(&format!("{{\"first\":10,{tail}")).is_err());
        assert!(parse(&format!("{record}{}", " ".repeat(MAX_REPORT_BYTES))).is_err());
    }
}

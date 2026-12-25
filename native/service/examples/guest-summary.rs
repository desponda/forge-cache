//! Compare matched guest scale verification records with topology evidence.
//! Accept standalone evidence or cost documents with one linked hits phase.
//! See `docs/GUEST_SCALE.md` for the capture protocol and evidence limits.
#![forbid(unsafe_code)]

#[path = "guest-summary/evidence.rs"]
mod evidence;

#[path = "support/guest_evidence.rs"]
mod guest_evidence;

#[path = "guest-cost/usage.rs"]
mod usage;

use guest_evidence::{
    Evidence, check_device_boot, check_linked_boots, number, positive_metric, rpc_timing, text,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    env, fs,
    io::{self, Read, Write},
    path::Path,
};

const OWNERS: [u64; 3] = [3, 6, 12];
const MAX_TRIALS: usize = 32;
const MAX_REPORT_BYTES: usize = 8192;
const MAX_FILE_BYTES: usize = 1 << 20;
const MAX_ITEMS: u64 = 1 << 20;
const BLOB_BYTES: u64 = 128 << 10;
const BATCH_ITEMS: u64 = 16;
const USAGE: &str = "usage: guest-summary EVIDENCE_JSON EVIDENCE_JSON EVIDENCE_JSON [...]";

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

fn positive(number: f64) -> bool {
    number.is_finite() && number > 0.0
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

fn parse_load(row: &Value) -> io::Result<Run> {
    require(
        row.as_object().is_some_and(|fields| fields.len() == 20)
            && row["workload"] == "guest-load-scale-v1"
            && row["mode"] == "verify"
            && row["passed"] == true
            && row["failures"].as_array().is_some_and(Vec::is_empty),
        "expected a completed guest-load-scale-v1 verify report",
    )?;
    require(
        number(row, "port")? == 19000,
        "expected guest router port 19000",
    )?;
    let first = number(row, "first")?;
    let items = number(row, "requestedCount")?;
    let clients = number(row, "clients")?;
    require(
        (1..=MAX_ITEMS).contains(&items)
            && (1..=4).contains(&clients)
            && first.checked_add(items - 1).is_some()
            && number(row, "count")? == items
            && number(row, "blobBytes")? == BLOB_BYTES
            && number(row, "batchItems")? == BATCH_ITEMS
            && number(row, "totalBytes")? == items * BLOB_BYTES,
        "invalid or incomplete workload totals",
    )?;

    let calls = items.div_ceil(BATCH_ITEMS);
    let latency = &row["rpcMs"];
    require(
        number(row, "rpcCalls")? == calls
            && number(row, "successfulRpcCalls")? == calls
            && number(row, "failedRpcCalls")? == 0
            && latency.as_object().is_some_and(|fields| fields.len() == 4)
            && number(latency, "samples")? == calls,
        "invalid or incomplete RPC totals",
    )?;
    let (elapsed_ms, p99) = rpc_timing(row, calls, clients)?;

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
        rate_agrees(
            positive_metric(row, "itemsPerSecond")?,
            items as f64 / seconds,
        ) && rate_agrees(positive_metric(row, "bytesPerSecond")?, bytes_per_second),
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
        observed_p99_ms: p99,
    })
}

struct Sample {
    evidence: Evidence,
    run: Run,
    owner_boots: Option<Vec<String>>,
}

fn parse_sample(input: &str) -> io::Result<Sample> {
    require(input.len() <= MAX_FILE_BYTES, "evidence file exceeds 1 MiB")?;
    let document = evidence::document(input)?;
    let cost_linked = document["schema"] == "forge-guest-cost-v1";
    let phase = if cost_linked {
        let phases = document["phases"]
            .as_array()
            .filter(|phases| !phases.is_empty() && phases.len() <= 32)
            .ok_or_else(|| invalid("invalid cost phases"))?;
        let mut linked = phases
            .iter()
            .filter(|phase| phase.get("scaleEvidence").is_some());
        let phase = linked
            .next()
            .ok_or_else(|| invalid("cost report has no linked scale phase"))?;
        require(
            linked.next().is_none(),
            "cost report has multiple linked scale phases",
        )?;
        Some(phase)
    } else {
        require(
            input.len() <= MAX_REPORT_BYTES,
            "scale evidence exceeds 8192 bytes",
        )?;
        None
    };
    let row = phase.map_or(&document, |phase| &phase["scaleEvidence"]);
    let context = Evidence::read(row)?;
    let run = parse_load(&row["verify"])?;
    let owner_boots = if let Some(phase) = phase {
        let devices = phase["devices"]
            .as_array()
            .ok_or_else(|| invalid("expected devices for the linked cost phase"))?;
        let workload = run.workload;
        require(
            phase["kind"] == "hits"
                && number(phase, "groups")? == context.owners / 3
                && number(phase, "verified_items")? == workload.count
                && number(phase, "stable_hit_items")? == workload.count
                && number(phase, "verified_bytes")? == workload.count * BLOB_BYTES
                && number(phase, "unique_seed_bytes")? == 0
                && phase["loads"]
                    == json!([{"mode":"verify", "first":workload.first, "count":workload.count}])
                && devices.len() as u64 == context.owners + 1,
            "cost phase disagrees with linked scale evidence",
        )?;
        let boots = devices
            .iter()
            .enumerate()
            .map(|(index, device)| {
                let role = if index == 0 { "router" } else { "owner" };
                require(
                    number(device, "guest")? == index as u64 + 1 && device["role"] == role,
                    "unexpected guest number or role in linked cost phase",
                )?;
                let boot = usage::boot_id(&device["usage"])?;
                check_device_boot(device, boot)?;
                Ok(boot)
            })
            .collect::<io::Result<Vec<_>>>()?;
        check_linked_boots(&context.boot_id, boots.iter().copied().map(Ok))?;
        Some(boots[1..].iter().map(|&boot| boot.to_owned()).collect())
    } else {
        None
    };
    Ok(Sample {
        evidence: context,
        run,
        owner_boots,
    })
}

fn read_report(path: &Path) -> io::Result<Sample> {
    let metadata = fs::metadata(path)?;
    require(
        metadata.is_file() && metadata.len() <= MAX_FILE_BYTES as u64,
        "expected a regular scale evidence file of at most 1 MiB",
    )?;
    let mut input = String::new();
    fs::File::open(path)?
        .take(MAX_FILE_BYTES as u64 + 1)
        .read_to_string(&mut input)?;
    parse_sample(&input)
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
        "workload": "guest-summary-v2",
        "scope": "single-physical-host guest comparison",
        "pairedPasses": trials.len(),
        "first": workload.first, "count": workload.count, "clients": workload.clients,
        "blobBytes": BLOB_BYTES, "batchItems": BATCH_ITEMS,
        "results": widths,
    }))
}

fn compare(mut samples: Vec<Sample>) -> io::Result<Value> {
    samples.sort_unstable_by_key(|sample| {
        let e = &sample.evidence;
        (e.trial, e.pass, e.owners)
    });
    let first = samples.first().ok_or_else(|| invalid(USAGE))?;
    let context = &first.evidence;
    let cost_linked = first.owner_boots.is_some();
    let cohort = |e: &Evidence| {
        e.series == context.series
            && e.service_build == context.service_build
            && e.client_build == context.client_build
            && e.source == context.source
            && (e.pass == 1) == (context.pass == 1)
    };
    let mut boot_layout = BTreeMap::new();
    let mut layout_boot = BTreeMap::new();
    let mut owners_by_layout = BTreeMap::new();
    for sample in &samples {
        let e = &sample.evidence;
        require(
            sample.owner_boots.is_some() == cost_linked,
            "cannot mix cost-linked and standalone evidence",
        )?;
        require(cohort(e), "series, build, source or pass class differs")?;
        let layout = (e.trial, e.owners);
        let boot = e.boot_id.as_str();
        require(
            *boot_layout.entry(boot).or_insert(layout) == layout
                && *layout_boot.entry(layout).or_insert(boot) == boot,
            "router boot ID conflicts with trial topology",
        )?;
        if let Some(owner_boots) = sample.owner_boots.as_deref() {
            require(
                *owners_by_layout.entry(layout).or_insert(owner_boots) == owner_boots,
                "owner boot IDs changed within a trial topology",
            )?;
        }
    }
    let (groups, rest) = samples.as_chunks::<3>();
    require(rest.is_empty(), "expected complete evidence triplets")?;
    let mut previous = None;
    let mut pairs = Vec::with_capacity(groups.len());
    for group in groups {
        let e = &group[0].evidence;
        let key = (e.trial, e.pass);
        require(
            Some(key) != previous
                && group.iter().zip(OWNERS).all(|(sample, owners)| {
                    let e = &sample.evidence;
                    (e.trial, e.pass) == key && e.owners == owners
                }),
            "each trial and pass requires exactly one 3-, 6- and 12-owner record",
        )?;
        previous = Some(key);
        pairs.push(json!({"trial": e.trial, "pass": e.pass}));
    }
    let context = json!({
        "series": context.series,
        "serviceBuild": context.service_build,
        "clientBuild": context.client_build,
        "source": context.source,
        "costLinked": cost_linked,
        "passClass": if context.pass == 1 { "first" } else { "repeated" },
        "pairs": pairs,
    });
    let mut records = samples.into_iter().map(|sample| sample.run);
    let trials: Vec<_> = std::iter::from_fn(|| {
        let first = records.next()?;
        Some([first, records.next().unwrap(), records.next().unwrap()])
    })
    .collect();
    let mut report = summarize(&trials)?;
    report["evidence"] = context;
    Ok(report)
}

fn main() -> io::Result<()> {
    let limit = MAX_TRIALS * OWNERS.len();
    let paths: Vec<_> = env::args_os().skip(1).take(limit + 1).collect();
    if paths.is_empty() || paths.len() > limit || paths.len() % OWNERS.len() != 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, USAGE));
    }
    let samples = paths
        .iter()
        .map(|path| {
            let path = Path::new(path);
            read_report(path).map_err(|error| invalid(format!("{}: {error}", path.display())))
        })
        .collect::<io::Result<_>>()?;
    writeln!(io::stdout().lock(), "{}", compare(samples)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(input: &str) -> io::Result<Run> {
        require(input.len() <= MAX_REPORT_BYTES, "oversized report")?;
        parse_load(&evidence::document(input)?)
    }

    fn sample(elapsed_ms: f64, p99: f64) -> Value {
        let items = 49;
        let bytes = items * BLOB_BYTES;
        json!({
            "workload":"guest-load-scale-v1", "mode":"verify", "passed":true, "failures":[],
            "port":19000, "first":100, "requestedCount":items, "count":items, "clients":4,
            "blobBytes":BLOB_BYTES, "batchItems":BATCH_ITEMS, "totalBytes":bytes,
            "rpcCalls":4, "successfulRpcCalls":4, "failedRpcCalls":0,
            "elapsedMs":elapsed_ms,
            "itemsPerSecond":items as f64 / (elapsed_ms / 1000.0),
            "bytesPerSecond":bytes as f64 / (elapsed_ms / 1000.0),
            "rpcMs":{"samples":4, "p50":p99 / 2.0, "p95":p99, "p99":p99},
            "completedItemsByInitialGroup":{"1":[49], "2":[23,26], "4":[13,12,10,14]},
        })
    }

    fn packet(trial: u64, pass: u64, owners: u64) -> Value {
        let groups = owners / 3;
        let health: Vec<_> = (0..groups)
            .map(|group| {
                let first = 19101 + group * 3;
                let ports = [first, first + 1, first + 2];
                json!({
                    "buckets": 65_536 / groups,
                    "group": group,
                    "owners": ports.map(|port| json!({"port": port, "status": "ok"})),
                    "ports": ports,
                    "responding_members": 3,
                    "status": "full",
                    "weight": 1
                })
            })
            .collect();
        json!({
            "schema": "guest-scale-evidence-v1",
            "series": "trial-fixture",
            "serviceBuild": "a".repeat(64),
            "clientBuild": "b".repeat(64),
            "source": "capture",
            "trial": trial,
            "pass": pass,
            "routerBootId": format!("11111111-2222-4333-8444-{trial:010x}{owners:02x}"),
            "health": {"generation": 1, "groups": health},
            "verify": sample(120.0 / owners as f64, 4.0),
        })
    }

    fn compare_packets(rows: &[Value]) -> io::Result<Value> {
        compare(
            rows.iter()
                .map(|row| parse_sample(&row.to_string()))
                .collect::<io::Result<_>>()?,
        )
    }

    #[test]
    fn derives_topology_from_health_and_pairs_matching_trial_and_pass() {
        let rows: Vec<_> = [2, 3]
            .into_iter()
            .flat_map(|pass| [12, 3, 6].map(|owners| packet(4, pass, owners)))
            .rev()
            .collect();
        let result = compare_packets(&rows).unwrap();
        assert_eq!(result["pairedPasses"], 2);
        assert_eq!(
            result["evidence"]["pairs"],
            json!([{"trial":4,"pass":2},{"trial":4,"pass":3}])
        );
        assert_eq!(result["evidence"]["passClass"], "repeated");
        assert_eq!(result["results"][2]["ownerGuests"], 12);
        assert_eq!(result["results"][2]["medianEfficiencyVs3OwnerGuests"], 1.0);
    }

    #[test]
    fn rejects_missing_mismatched_or_repeated_trial_pass_evidence() {
        let rows = [3, 6, 12].map(|owners| packet(1, 2, owners));
        for key in [
            "pass",
            "trial",
            "serviceBuild",
            "clientBuild",
            "source",
            "series",
        ] {
            let mut bad = rows.clone();
            bad[2][key] = match key {
                "trial" | "pass" => json!(3),
                "source" => json!("legacy-log"),
                "series" => json!("different"),
                _ => json!("c".repeat(64)),
            };
            assert!(compare_packets(&bad).is_err(), "{key}");
        }
        let mut bad = rows.clone();
        bad[2] = rows[1].clone();
        assert!(compare_packets(&bad).is_err());
        assert!(compare_packets(&rows[..2]).is_err());
        assert!(compare_packets(&[rows.clone(), rows.clone()].concat()).is_err());

        let mut next = [3, 6, 12].map(|owners| packet(1, 3, owners));
        next[1]["routerBootId"] = packet(2, 3, 6)["routerBootId"].clone();
        assert!(compare_packets(&[rows.clone(), next].concat()).is_err());
        let first = [3, 6, 12].map(|owners| packet(1, 1, owners));
        assert!(compare_packets(&[rows, first].concat()).is_err());
    }

    #[test]
    fn refuses_raw_reports_and_invalid_topology_witnesses() {
        assert!(parse_sample(&sample(100.0, 4.0).to_string()).is_err());
        let row = packet(1, 1, 12);
        let mut bad = row.clone();
        bad["health"]["generation"] = json!(2);
        assert!(parse_sample(&bad.to_string()).is_err());
        let mut bad = row.clone();
        bad["health"]["groups"][3]["ports"][2] = json!(19109);
        assert!(parse_sample(&bad.to_string()).is_err());
        let mut bad = row.clone();
        bad["health"]["groups"][3]["owners"][2]["status"] = json!("unavailable");
        assert!(parse_sample(&bad.to_string()).is_err());
        let duplicate = row
            .to_string()
            .replacen("\"port\":19101", "\"port\":1,\"port\":19101", 1);
        assert!(parse_sample(&duplicate).is_err());
    }

    #[test]
    fn compares_equal_triplets_using_paired_efficiency_and_observed_p99() {
        let run = |ms, p99| parse(&sample(ms, p99).to_string()).unwrap();
        let summary = summarize(&[
            [run(100.0, 5.0), run(50.0, 6.0), run(50.0, 7.0)],
            [run(200.0, 9.0), run(100.0, 10.0), run(50.0, 11.0)],
        ])
        .unwrap();
        assert_eq!(summary["pairedPasses"], 2);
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
    fn rejects_percentiles_that_require_more_worker_time_than_the_lanes_have() {
        let mut row = sample(100.0, 100.0);
        row["clients"] = json!(1);
        row["rpcMs"]["p50"] = json!(34.0);
        row["rpcMs"]["p95"] = json!(34.0);
        row["rpcMs"]["p99"] = json!(34.0);
        // Four calls and nearest-rank p50=34 require at least three calls
        // of 34 ms each. One lane cannot finish those in 100 ms.
        assert!(parse_load(&row).is_err());
        row["clients"] = json!(2);
        assert!(parse_load(&row).is_ok());
        row["clients"] = json!(1);
        row["elapsedMs"] = json!(102.0);
        row["itemsPerSecond"] = json!(49.0 / 0.102);
        row["bytesPerSecond"] = json!((49 * BLOB_BYTES) as f64 / 0.102);
        assert!(parse_load(&row).is_ok());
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

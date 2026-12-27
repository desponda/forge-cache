//! Two matched operator-supplied windows. Device efficiency, request rate,
//! and skew are independently observable without billing or live devices.

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;
#[path = "../examples/forge-verify/process.rs"]
#[allow(dead_code)]
mod process;

use cas_dir::Dir;
use serde_json::{Value, json};
use std::{fs, path::Path, process::Command, time::Duration};

type Counters = [u64; 17];

// Linux block stats: reads/merges/sectors/ms, writes/merges/sectors/ms,
// in-flight/busy-ms/weighted-ms, discards/merges/sectors/ms, flushes/ms.
const BEFORE: Counters = [
    1012, 53, 2260, 3900, 2012, 75, 4424, 6400, 4, 7100, 9200, 55, 3, 400, 800, 220, 1900,
];
const BALANCED: Counters = [
    5, 2, 10, 450, 8, 3, 20, 830, 0, 900, 1400, 2, 1, 9, 45, 2, 75,
];
const LIGHT: Counters = [1, 0, 2, 70, 0, 0, 0, 0, 0, 60, 100, 1, 0, 7, 30, 0, 0];
const WARM: Counters = [1, 1, 4, 20, 3, 0, 8, 100, 0, 120, 150, 0, 0, 0, 0, 1, 30];
const HOT: Counters = [
    24, 5, 48, 1100, 24, 6, 82, 1370, 0, 1900, 2600, 2, 1, 9, 50, 4, 80,
];

fn device(slot: u64, change: Counters, in_flight_after: u64) -> Value {
    let mut after: Counters = std::array::from_fn(|i| BEFORE[i] + change[i]);
    after[8] = in_flight_after;
    json!({"slot": slot, "before": BEFORE, "after": after})
}

fn input(start: u64, successes: u64, failures: u64, device_written: u64) -> Value {
    json!({
        "schema": "forge-economics-input-v1",
        "window": {"start_unix_seconds": start, "end_unix_seconds": start + 4},
        "scope": {"corpus_id": "three-owner-v1", "client_profile": "bazel-jobs-4", "acknowledgements": 2},
        "currency": "USD",
        "successful_builds": successes,
        "failed_attempts": failures,
        "spend_micros": {"cache_total": 800, "worker_total": null},
        "bytes": {"device_written": device_written},
    })
}

fn write(dir: &Path, name: &str, value: &Value) {
    let bytes = serde_json::to_vec(value).unwrap();
    assert!(bytes.len() <= 16 * 1024);
    fs::write(dir.join(name), bytes).unwrap();
}

fn compare(dir: &Path, baseline: &str, candidate: &str) -> Value {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().current_dir(dir).args([
        "economics",
        "compare",
        baseline,
        candidate,
        "--json",
    ]);
    let reply = process::output(&mut command, Duration::from_secs(5), 16 * 1024).unwrap();
    assert!(
        reply.status.success() && reply.stderr.is_empty(),
        "{reply:?}"
    );
    serde_json::from_slice(&reply.stdout).unwrap()
}

fn expect_counts(row: &Value, counts: [u64; 9]) {
    let names = [
        "reads",
        "writes",
        "flushes",
        "read_bytes",
        "write_bytes",
        "read_ms",
        "write_ms",
        "busy_ms",
        "weighted_ms",
    ];
    for (field, count) in names.into_iter().zip(counts) {
        assert_eq!(row[field], count, "{field}: {row}");
    }
}

fn expect_ratio(row: &Value, field: &str, numerator: u64, denominator: u64) {
    let expected = if denominator == 0 {
        Value::Null
    } else {
        json!({"numerator": numerator, "denominator": denominator})
    };
    assert_eq!(row.get(field), Some(&expected), "{field}: {row}");
}

fn actual_cost_is_unknown(report: &Value) {
    assert_eq!(report["schema"], "forge-economics-comparison-v1");
    assert_eq!(
        report.get("candidate_minus_baseline_micros_per_success"),
        Some(&Value::Null)
    );
    for arm in ["baseline", "candidate"] {
        let window = &report[arm];
        assert_eq!(window["spend_micros"]["cache_total"], 800);
        assert_eq!(window["spend_micros"]["worker_total"], Value::Null);
        assert_eq!(window["spend_micros"]["actual_total"], Value::Null);
        assert_eq!(window["ratios"]["actual_micros_per_success"], Value::Null);
        assert_eq!(window["avoided_compute"], Value::Null);
    }
}

#[test]
fn matched_device_windows_expose_higher_iops_and_skew_despite_fewer_ops_per_build() {
    let dir = Dir::new();
    let mut baseline = input(100, 3, 2, 30_720);
    baseline["device_io"] = json!([
        device(17, BALANCED, 2),
        device(0, BALANCED, 3),
        device(4, BALANCED, 1),
    ]);
    let mut candidate = input(200, 8, 1, 46_080);
    candidate["device_io"] = json!([device(4, WARM, 1), device(17, HOT, 5), device(0, LIGHT, 0),]);
    write(&dir.0, "baseline.json", &baseline);
    write(&dir.0, "candidate.json", &candidate);

    let report = compare(&dir.0, "baseline.json", "candidate.json");
    actual_cost_is_unknown(&report);
    let balanced = &report["baseline"]["device_io"];
    let skewed = &report["candidate"]["device_io"];
    for section in [balanced, skewed] {
        let devices = section["devices"].as_array().unwrap();
        assert_eq!(
            devices
                .iter()
                .map(|row| row["slot"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [0, 4, 17]
        );
        // Nine raw deltas and nine shared ratios. Only device rows add a
        // slot and busy fraction. None of these fields is a cost estimate.
        assert_eq!(section["total"].as_object().unwrap().len(), 18);
        assert!(section["total"].get("slot").is_none());
        assert!(section["total"].get("busy_fraction").is_none());
        for device in devices {
            assert_eq!(device.as_object().unwrap().len(), 20);
        }
    }

    let baseline_total = &balanced["total"];
    let candidate_total = &skewed["total"];
    expect_counts(
        baseline_total,
        [15, 24, 6, 15_360, 30_720, 1350, 2490, 2700, 4200],
    );
    expect_counts(
        candidate_total,
        [26, 27, 5, 27_648, 46_080, 1190, 1470, 2080, 2850],
    );
    // Lower writes and reads per successful build, higher whole-cohort
    // data IOPS. The two windows have different numbers of failed attempts.
    expect_ratio(baseline_total, "writes_per_success", 24, 3);
    expect_ratio(candidate_total, "writes_per_success", 27, 8);
    expect_ratio(baseline_total, "reads_per_success", 15, 3);
    expect_ratio(candidate_total, "reads_per_success", 26, 8);
    expect_ratio(baseline_total, "data_iops", 39, 4);
    expect_ratio(candidate_total, "data_iops", 53, 4);
    expect_ratio(candidate_total, "read_iops", 26, 4);
    expect_ratio(candidate_total, "write_iops", 27, 4);
    expect_ratio(candidate_total, "flushes_per_success", 5, 8);
    expect_ratio(candidate_total, "read_await_ms", 1190, 26);
    expect_ratio(candidate_total, "write_await_ms", 1470, 27);

    let hot = &skewed["devices"][2];
    let light = &skewed["devices"][0];
    expect_counts(hot, [24, 24, 4, 24_576, 41_984, 1100, 1370, 1900, 2600]);
    expect_ratio(light, "write_await_ms", 0, 0);
    // Whole-cohort mean in flight fell. Slot 17 nevertheless has more
    // than 90% of the observed weighted I/O time and is busier than any
    // baseline device.
    expect_ratio(baseline_total, "mean_in_flight", 4200, 4000);
    expect_ratio(candidate_total, "mean_in_flight", 2850, 4000);
    for device in balanced["devices"].as_array().unwrap() {
        expect_ratio(device, "mean_in_flight", 1400, 4000);
        expect_ratio(device, "busy_fraction", 900, 4000);
    }
    expect_ratio(hot, "mean_in_flight", 2600, 4000);
    expect_ratio(hot, "busy_fraction", 1900, 4000);

    // Explicit null and omission are equivalent on the wire and preserve
    // the old report shape. Known bytes cannot reconstruct I/O counts.
    candidate["device_io"] = Value::Null;
    write(&dir.0, "null.json", &candidate);
    candidate.as_object_mut().unwrap().remove("device_io");
    write(&dir.0, "absent.json", &candidate);
    let unknown_inputs = compare(&dir.0, "baseline.json", "absent.json");
    assert_eq!(
        unknown_inputs,
        compare(&dir.0, "baseline.json", "null.json")
    );
    assert_eq!(unknown_inputs["baseline"], report["baseline"]);
    assert!(unknown_inputs["candidate"].get("device_io").is_none());
    assert_eq!(
        unknown_inputs["candidate"]["bytes"]["device_written"],
        46_080
    );
    actual_cost_is_unknown(&unknown_inputs);
}

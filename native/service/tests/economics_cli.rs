//! Run the offline economics command through the service entrypoint.

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;
#[path = "../examples/forge-verify/process.rs"]
#[allow(dead_code)]
mod process;

use cas_dir::Dir;
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    process::{Command, Output},
    time::Duration,
};

const BASELINE: &str = r#"{
    "schema": "forge-economics-input-v1",
    "window": {"start_unix_seconds": 100, "end_unix_seconds": 106},
    "scope": {"corpus_id": "work-v1", "client_profile": "bazel-jobs-4", "acknowledgements": 2},
    "currency": "USD",
    "successful_builds": 3,
    "failed_attempts": 1,
    "spend_micros": {"cache_total": 900, "worker_total": 2100, "cache_repair": 100},
    "bytes": {"logical_ingest": 20, "unique_ingest": 5, "replicated_payload": 15,
              "device_written": 30, "local_traffic": 9, "cross_zone_traffic": null}
}"#;

fn economics(dir: &Path, args: &[&str], setting: Option<(&str, &str)>) -> Output {
    bounded_economics(dir, args, setting, 8 * 1024)
}

fn bounded_economics(
    dir: &Path,
    args: &[&str],
    setting: Option<(&str, &str)>,
    limit: usize,
) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .current_dir(dir)
        .arg("economics")
        .args(args);
    if let Some((name, value)) = setting {
        command.env(name, value);
    }
    process::output(&mut command, Duration::from_secs(5), limit)
        .expect("economics must exit within the fixture bounds")
}

#[cfg(target_os = "linux")]
#[test]
fn economics_refuses_a_named_pipe_without_waiting_for_a_writer() {
    use rustix::fs::{CWD, Mode, mkfifoat};

    let dir = Dir::new();
    mkfifoat(CWD, dir.0.join("stream"), Mode::RUSR | Mode::WUSR).unwrap();
    let result = economics(&dir.0, &["stream"], None);
    assert_eq!(result.status.code(), Some(1));
    assert!(result.stdout.is_empty());
    assert!(String::from_utf8_lossy(&result.stderr).contains("must be a regular file"));
}

#[test]
fn offline_economics_reports_matched_windows_and_refuses_runtime_settings() {
    let dir = Dir::new();
    // A numeric path would match the legacy DIR PORT argument shape.
    let baseline = dir.0.join("0");
    let candidate = dir.0.join("candidate window.json");
    let mut candidate_input: Value = serde_json::from_str(BASELINE).unwrap();
    candidate_input["window"] = json!({"start_unix_seconds": 200, "end_unix_seconds": 206});
    candidate_input["successful_builds"] = json!(4);
    candidate_input["failed_attempts"] = json!(2);
    candidate_input["spend_micros"] = json!({"cache_total": 500, "worker_total": 1500});
    let candidate_bytes = serde_json::to_vec(&candidate_input).unwrap();
    fs::write(&baseline, BASELINE).unwrap();
    fs::write(&candidate, &candidate_bytes).unwrap();

    let result = economics(&dir.0, &["0"], None);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(result.stderr.is_empty());
    assert_eq!(
        result.stdout,
        concat!(
            "Window 100 to 106 (Unix seconds, 6 s)\n",
            "Builds  3 successful, 1 failed, 4 attempts\n",
            "Actual spend (USD micros)  900 cache, 2100 worker, 3000 total\n",
            "Included in cache  100 repair, unknown location\n",
            "Micros per successful build  300.000 cache, 1000.000 actual total\n",
            "Payload bytes  20 logical ingest, 5 unique ingest, 15 replicated, 30 device written\n",
            "Byte ratios  0.250 unique/logical, 3.000 replicated/unique, 1.500 device written/logical\n",
            "Traffic bytes  9 local, unknown cross-zone, unknown total (unknown cross-zone share)\n",
            "Avoided compute estimate  unknown\n",
        ).as_bytes()
    );

    let pair = ["compare", "0", "candidate window.json"];
    let result = economics(&dir.0, &pair, None);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(result.stderr.is_empty());
    assert_eq!(
        result.stdout,
        concat!(
            "Matched scope  work-v1 corpus, bazel-jobs-4 client, 2 acknowledgements\n",
            "Baseline  100 to 106 Unix s, 3 successful, 1 failed, 3000 USD micros actual, 1000.000 per success\n",
            "Candidate  200 to 206 Unix s, 4 successful, 2 failed, 2000 USD micros actual, 500.000 per success\n",
            "Candidate minus baseline  -500 USD micros per successful build\n",
        ).as_bytes()
    );

    let json_args = ["compare", "0", "candidate window.json", "--json"];
    let result = economics(&dir.0, &json_args, None);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(result.stderr.is_empty());
    assert_eq!(result.stdout.last(), Some(&b'\n'));
    assert_eq!(
        result.stdout.iter().filter(|&&byte| byte == b'\n').count(),
        1
    );
    let value: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(value["schema"], "forge-economics-comparison-v1");
    assert_eq!(value["baseline"]["build_attempts"], 4);
    assert_eq!(value["candidate"]["build_attempts"], 6);
    assert_eq!(
        value["candidate_minus_baseline_micros_per_success"],
        json!({"numerator": "-500", "denominator": "1"})
    );

    let html_args = ["compare", "0", "candidate window.json", "--html"];
    for (args, windows) in [(&["0", "--html"][..], 1), (&html_args[..], 2)] {
        let result = economics(&dir.0, args, None);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(result.stderr.is_empty());
        let page = String::from_utf8(result.stdout).unwrap();
        assert!(page.starts_with("<!doctype html>\n<html lang=\"en\">"));
        assert!(page.ends_with("</main></body></html>\n"));
        assert_eq!(page.matches(r#"class="window""#).count(), windows);
        assert!(
            page.contains("<dt>Actual spend per successful build</dt><dd>1000.000 USD micros</dd>")
        );
        if windows == 2 {
            assert!(page.contains("<strong>-500</strong> USD micros per successful build"));
        }
    }

    candidate_input["window"]["end_unix_seconds"] = json!(207);
    let longer_window = serde_json::to_vec(&candidate_input).unwrap();
    fs::write(&candidate, &longer_window).unwrap();
    for args in [&json_args, &html_args] {
        let result = economics(&dir.0, args, None);
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stdout.is_empty());
        assert!(
            String::from_utf8_lossy(&result.stderr)
                .contains("comparison window duration mismatch (baseline 6 s, candidate 7 s)")
        );
    }
    assert_eq!(fs::read(&candidate).unwrap(), longer_window);
    fs::write(&candidate, &candidate_bytes).unwrap();

    let store_setting = if cfg!(windows) {
        "forge_require_existing_store"
    } else {
        "FORGE_REQUIRE_EXISTING_STORE"
    };
    for (args, setting) in [
        (&["0"][..], (store_setting, "0")),
        (
            &json_args[..],
            ("FORGE_CLUSTER_SPOOL_DIR", "uncreated-spool"),
        ),
    ] {
        let result = economics(&dir.0, args, Some(setting));
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stdout.is_empty());
        assert!(
            String::from_utf8_lossy(&result.stderr)
                .contains("economics requires all FORGE_ settings to be unset")
        );
    }

    let result = economics(&dir.0, &["compare", "0"], None);
    assert_eq!(result.status.code(), Some(1));
    assert!(result.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&result.stderr).contains("economics compare BASELINE CANDIDATE")
    );

    assert_eq!(fs::read(&baseline).unwrap(), BASELINE.as_bytes());
    assert_eq!(fs::read(&candidate).unwrap(), candidate_bytes);
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 2);
}

fn device_rows() -> Value {
    // Linux stat order. The two in-flight gauges fall, and discard/flush
    // activity is deliberately unrelated to completed data operations.
    json!([
        {
            "slot": 23,
            "before": [200, 8, 500, 550, 60, 13, 900, 1000, 2, 3000, 7000, 11, 17, 70, 90, 21, 75],
            "after":  [200, 11, 500, 550, 65, 15, 909, 1015, 0, 10000, 15000, 12, 18, 71, 99, 24, 119],
        },
        {
            "slot": 0,
            "before": [100, 9, 700, 400, 50, 11, 1000, 800, 4, 2000, 3000, 5, 6, 100, 40, 8, 45],
            "after":  [109, 11, 707, 427, 62, 14, 1020, 848, 1, 5000, 12000, 44, 13, 3000, 49, 10, 50],
        },
    ])
}

fn ratio(numerator: u64, denominator: u64) -> Value {
    json!({"numerator": numerator, "denominator": denominator})
}

fn write_input(dir: &Path, name: &str, input: &Value) {
    fs::write(dir.join(name), serde_json::to_vec(input).unwrap()).unwrap();
}

fn report(dir: &Path, args: &[&str]) -> Vec<u8> {
    // Include room for the two extra per-device rows in the comparison HTML.
    let result = bounded_economics(dir, args, None, 16 * 1024);
    assert!(result.status.success(), "{args:?}: {result:?}");
    assert!(result.stderr.is_empty(), "{args:?}: {result:?}");
    result.stdout
}

#[test]
fn offline_economics_reports_exact_device_io_without_crediting_spend() {
    let dir = Dir::new();
    let mut input: Value = serde_json::from_str(BASELINE).unwrap();
    input["bytes"]["device_written"] = json!(14_848);
    write_input(&dir.0, "absent", &input);
    input["device_io"] = Value::Null;
    write_input(&dir.0, "null", &input);
    for option in [None, Some("--json"), Some("--html")] {
        let args = |name| std::iter::once(name).chain(option).collect::<Vec<_>>();
        assert_eq!(
            report(&dir.0, &args("absent")),
            report(&dir.0, &args("null")),
            "{option:?}"
        );
    }
    input["device_io"] = device_rows();
    write_input(&dir.0, "observed", &input);

    let bytes = report(&dir.0, &["observed", "--json"]);
    assert_eq!(bytes.iter().filter(|&&byte| byte == b'\n').count(), 1);
    let mut observed: Value = serde_json::from_slice(&bytes).unwrap();
    let window = observed
        .as_object_mut()
        .unwrap()
        .remove("device_io")
        .unwrap();
    let baseline: Value = serde_json::from_slice(&report(&dir.0, &["absent", "--json"])).unwrap();
    assert_eq!(
        observed, baseline,
        "device accounting changed other report fields"
    );
    assert_eq!(
        window,
        json!({
            "devices": [
                {
                    "slot": 0, "reads": 9, "writes": 12, "flushes": 2,
                    "read_bytes": 3584, "write_bytes": 10240, "read_ms": 27, "write_ms": 48,
                    "busy_ms": 3000, "weighted_ms": 9000,
                    "data_iops": ratio(21, 6), "read_iops": ratio(9, 6), "write_iops": ratio(12, 6),
                    "reads_per_success": ratio(9, 3), "writes_per_success": ratio(12, 3),
                    "flushes_per_success": ratio(2, 3),
                    "read_await_ms": ratio(27, 9), "write_await_ms": ratio(48, 12),
                    "mean_in_flight": ratio(9000, 6000), "busy_fraction": ratio(3000, 6000),
                },
                {
                    "slot": 23, "reads": 0, "writes": 5, "flushes": 3,
                    "read_bytes": 0, "write_bytes": 4608, "read_ms": 0, "write_ms": 15,
                    "busy_ms": 7000, "weighted_ms": 8000,
                    "data_iops": ratio(5, 6), "read_iops": ratio(0, 6), "write_iops": ratio(5, 6),
                    "reads_per_success": ratio(0, 3), "writes_per_success": ratio(5, 3),
                    "flushes_per_success": ratio(3, 3),
                    "read_await_ms": null, "write_await_ms": ratio(15, 5),
                    "mean_in_flight": ratio(8000, 6000), "busy_fraction": ratio(7000, 6000),
                },
            ],
            "total": {
                "reads": 9, "writes": 17, "flushes": 5,
                "read_bytes": 3584, "write_bytes": 14848, "read_ms": 27, "write_ms": 63,
                "busy_ms": 10000, "weighted_ms": 17000,
                "data_iops": ratio(26, 6), "read_iops": ratio(9, 6), "write_iops": ratio(17, 6),
                "reads_per_success": ratio(9, 3), "writes_per_success": ratio(17, 3),
                "flushes_per_success": ratio(5, 3),
                "read_await_ms": ratio(27, 9), "write_await_ms": ratio(63, 17),
                "mean_in_flight": ratio(17000, 6000),
            },
        })
    );

    let compared: Value = serde_json::from_slice(&report(
        &dir.0,
        &["compare", "absent", "observed", "--json"],
    ))
    .unwrap();
    assert!(compared["baseline"].get("device_io").is_none());
    assert_eq!(compared["candidate"]["device_io"], window);
    assert_eq!(
        compared["candidate_minus_baseline_micros_per_success"],
        json!({"numerator": "0", "denominator": "1"})
    );
    for args in [
        &["observed"][..],
        &["observed", "--html"],
        &["compare", "absent", "observed"],
        &["compare", "absent", "observed", "--html"],
    ] {
        let text = String::from_utf8(report(&dir.0, args)).unwrap();
        for label in ["Device I/O", "Writes per success", "Data IOPS"] {
            assert!(text.contains(label), "{args:?} omitted {label:?}");
        }
    }
}

#[test]
fn offline_economics_keeps_device_observations_without_build_attempts() {
    let dir = Dir::new();
    let mut input: Value = serde_json::from_str(BASELINE).unwrap();
    input["successful_builds"] = json!(0);
    input["failed_attempts"] = json!(0);
    input["bytes"]["device_written"] = Value::Null;
    input["device_io"] = device_rows();
    write_input(&dir.0, "idle-builds", &input);
    let output: Value =
        serde_json::from_slice(&report(&dir.0, &["idle-builds", "--json"])).unwrap();
    assert_eq!(output["build_attempts"], 0);
    assert_eq!(output["device_io"]["total"]["data_iops"], ratio(26, 6));
    assert_eq!(output["device_io"]["total"]["write_bytes"], 14_848);
    assert_eq!(output["ratios"]["actual_micros_per_success"], Value::Null);
    for row in output["device_io"]["devices"]
        .as_array()
        .unwrap()
        .iter()
        .chain(std::iter::once(&output["device_io"]["total"]))
    {
        for label in [
            "reads_per_success",
            "writes_per_success",
            "flushes_per_success",
        ] {
            assert_eq!(row.get(label), Some(&Value::Null), "{row}");
        }
    }
}

#[test]
fn offline_economics_refuses_malformed_and_inconsistent_device_observations() {
    let dir = Dir::new();
    let mut input: Value = serde_json::from_str(BASELINE).unwrap();
    input["bytes"]["device_written"] = Value::Null;
    write_input(&dir.0, "baseline", &input);

    let rows = device_rows();
    let low = rows[1].clone();
    let changed_row = |key: &str, value: Value| {
        let mut row = low.clone();
        row[key] = value;
        json!([row])
    };
    let changed_counter = |index: usize, value: Value| {
        let mut after = low["after"].clone();
        after[index] = value;
        changed_row("after", after)
    };
    let base = [0_u64; 17];
    let mut sectors = base;
    sectors[6] = u64::MAX / 512 + 1;
    let mut writes = base;
    writes[4] = u64::MAX;
    let mut one_write = base;
    one_write[4] = 1;

    for (label, invalid) in [
        ("object instead of rows", json!({})),
        ("empty rows", json!([])),
        ("too many rows", json!(vec![low.clone(); 25])),
        ("duplicate slot", json!([low, low])),
        ("out-of-range slot", changed_row("slot", json!(24))),
        ("string slot", changed_row("slot", json!("0"))),
        ("unexpected field", changed_row("label", json!("disk"))),
        ("missing after", json!([{"slot": 0, "before": base}])),
        ("short before", changed_row("before", json!(vec![0; 16]))),
        ("long after", changed_row("after", json!(vec![0; 18]))),
        ("negative counter", changed_counter(0, json!(-1))),
        ("float counter", changed_counter(0, json!(109.0))),
        ("reset read", changed_counter(0, json!(99))),
        ("reset unused discard", changed_counter(11, json!(4))),
        ("reset flush", changed_counter(15, json!(7))),
        (
            "sector conversion overflow",
            json!([{"slot": 0, "before": base, "after": sectors}]),
        ),
        (
            "sum overflow",
            json!([
                {"slot": 0, "before": base, "after": writes},
                {"slot": 1, "before": base, "after": one_write},
            ]),
        ),
    ] {
        input["device_io"] = invalid;
        write_input(&dir.0, "candidate", &input);
        let result = economics(&dir.0, &["candidate", "--json"], None);
        assert_eq!(result.status.code(), Some(1), "{label}: {result:?}");
        assert!(
            result.stdout.is_empty() && !result.stderr.is_empty(),
            "{label}: {result:?}"
        );
    }

    input["device_io"] = rows;
    input["bytes"]["device_written"] = json!(14_849);
    write_input(&dir.0, "candidate", &input);
    for args in [
        &["candidate", "--json"][..],
        &["compare", "baseline", "candidate", "--html"],
    ] {
        let result = economics(&dir.0, args, None);
        assert_eq!(result.status.code(), Some(1), "{args:?}: {result:?}");
        assert!(
            result.stdout.is_empty() && !result.stderr.is_empty(),
            "{result:?}"
        );
    }
}

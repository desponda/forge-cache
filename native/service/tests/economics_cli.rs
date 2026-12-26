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
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .current_dir(dir)
        .arg("economics")
        .args(args);
    if let Some((name, value)) = setting {
        command.env(name, value);
    }
    process::output(&mut command, Duration::from_secs(5), 8 * 1024)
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

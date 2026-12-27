//! Exercise the offline explain CLI with independent Bazel 7 execution records.
#![cfg(target_os = "linux")]

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;
#[path = "../examples/forge-verify/process.rs"]
#[allow(dead_code)]
mod process;

use cas_dir::Dir;
use regex::Regex;
use serde_json::{Value, json};
use std::{
    fs,
    process::{Command, Output},
    time::Duration,
};

const CHANGED: &str = "src/changed_input.txt";
const UNCHANGED: &str = "src/unchanged_input.txt";
const COMMAND_SECRET: &str = "explain-fixture-command-secret";
const ENV_SECRET: &str = "explain-fixture-environment-secret";

fn file(path: &str, tag: u8) -> Value {
    json!({
        "path": path,
        "digest": {
            "hash": format!("{tag:064x}"),
            "sizeBytes": "32",
            "hashFunctionName": "SHA-256"
        },
        "isTool": false,
        "symlinkTargetPath": ""
    })
}

fn spawn(name: &str, input: &str, tag: u8, hit: bool) -> Value {
    let out = format!("bazel-out/k8-fastbuild/bin/{name}.out");
    json!({
        "mnemonic": "ForgeExplainFixture",
        "targetLabel": format!("//:{name}"),
        "listedOutputs": [&out],
        "inputs": [file(input, tag), file(UNCHANGED, 21)],
        "actualOutputs": [file(&out, tag + 1)],
        "cacheHit": hit,
        "runner": if hit { "remote cache hit" } else { "processwrapper-sandbox" },
        "status": "",
        "exitCode": 0,
        "commandArgs": ["/bin/sh", "-c", &format!("{COMMAND_SECRET}-{tag}")],
        "environmentVariables": [{"name": "FIXTURE_SECRET", "value": format!("{ENV_SECRET}-{tag}")}]
    })
}

fn explain(before: &str, after: &str) -> Output {
    invoke(before, after, &[])
}

fn invoke(before: &str, after: &str, options: &[&str]) -> Output {
    invoke_with_suffix(before, after, options, &[])
}

fn invoke_with_suffix(before: &str, after: &str, options: &[&str], suffix: &[&str]) -> Output {
    let dir = Dir::new();
    let before_path = dir.0.join("before.json");
    let after_path = dir.0.join("after.json");
    fs::write(&before_path, before).unwrap();
    fs::write(&after_path, after).unwrap();
    process::output(
        Command::new(env!("CARGO_BIN_EXE_forge-service"))
            .env_clear()
            .arg("explain")
            .args(options)
            .arg(before_path)
            .arg(after_path)
            .args(suffix),
        Duration::from_secs(5),
        8 * 1024,
    )
    .expect("explain must exit and report within the fixture bounds")
}

#[test]
fn explain_weighted_compare_never_waits_for_a_log_writer() {
    use rustix::fs::{CWD, Mode, mkfifoat};

    let dir = Dir::new();
    fs::write(dir.0.join("regular"), "{}\n").unwrap();
    mkfifoat(CWD, dir.0.join("pending"), Mode::RUSR | Mode::WUSR).unwrap();
    for (index, label) in ["reference", "baseline", "candidate"]
        .into_iter()
        .enumerate()
    {
        let mut files = ["regular"; 3];
        files[index] = "pending";
        let outcome = process::output(
            Command::new(env!("CARGO_BIN_EXE_forge-service"))
                .env_clear()
                .current_dir(&dir.0)
                .args(["explain", "--weighted-compare"])
                .args(files),
            Duration::from_secs(5),
            8 * 1024,
        )
        .expect("a named pipe must be rejected even without a writer");
        assert_eq!(outcome.status.code(), Some(1));
        assert!(outcome.stdout.is_empty());
        assert!(String::from_utf8_lossy(&outcome.stderr).contains(&format!(
            "{label} log: expected a regular execution log file"
        )));
    }
}

fn assert_redacted(text: &str) {
    for value in [COMMAND_SECRET, ENV_SECRET] {
        assert!(
            !text.contains(value),
            "explain leaked a private fixture field"
        );
    }
}

fn count_reported(report: &str, label: &str, value: u8) -> bool {
    // Accept prose and label/count pairs in either order.
    Regex::new(&format!(
        r"(?i)\b(?:{value}[ \t]+(?:[a-z]+[ \t]+){{0,2}}(?:{label})|(?:{label})[ \t:=]+{value})\b",
    ))
    .unwrap()
    .is_match(report)
}

#[test]
fn attributes_changed_input_and_counts_hits_and_local_executions() {
    let before = format!(
        "{}\n{}\n{}\n",
        spawn("edited", CHANGED, 5, false),
        spawn("stable_a", "src/alpha.txt", 10, false),
        spawn("stable_b", "src/beta.txt", 12, false),
    );
    // Bazel may emit formatted adjacent objects and schedule actions in a different order.
    let after = [
        spawn("stable_b", "src/beta.txt", 12, true),
        spawn("edited", CHANGED, 7, false),
        spawn("stable_a", "src/alpha.txt", 10, true),
    ]
    .iter()
    .map(|row| serde_json::to_string_pretty(row).unwrap())
    .collect::<Vec<_>>()
    .join("\n");

    let output = explain(&before, &after);
    assert!(
        output.status.success(),
        "explain refused valid Bazel records"
    );
    let report = std::str::from_utf8(&output.stdout).expect("explain report is UTF-8");
    assert_redacted(report);
    assert_redacted(&String::from_utf8_lossy(&output.stderr));
    assert!(report.contains(CHANGED), "missing changed input: {report}");
    assert!(
        !report.contains(UNCHANGED),
        "unchanged input was reported: {report}"
    );
    assert!(
        count_reported(report, r"(?:remote[ _-]+)?(?:cache[ _-]+)?hits?", 2),
        "missing two hit count: {report}"
    );
    assert!(
        count_reported(
            report,
            r"(?:local(?:ly)?(?:[ _-]+execut(?:ions?|ed|es?))?|executed[ _-]+locally)",
            1,
        ),
        "missing one local execution count: {report}"
    );
    assert!(
        report.contains("Keys matched: 3 | changed: 1 |"),
        "{report}"
    );
}

#[test]
fn distinguishes_recorded_strategies_and_treats_only_omitted_false_as_default() {
    let cases = [
        ("remote_hit", "remote cache hit", Some(json!(true))),
        ("disk_hit", "disk cache hit", Some(json!(true))),
        ("local_default", "linux-sandbox", None),
        ("remote_execution", "remote", Some(json!(false))),
        ("hit_without_flag", "remote cache hit", None),
        ("bad_boolean", "local", Some(json!("false"))),
        ("conflicting", "processwrapper-sandbox", Some(json!(true))),
        ("unknown", "private strategy name", Some(json!(true))),
    ];
    let after = cases
        .into_iter()
        .map(|(name, runner, hit)| {
            let mut row = spawn(name, CHANGED, 5, false);
            row["runner"] = json!(runner);
            if let Some(hit) = hit {
                row["cacheHit"] = hit;
            } else {
                row.as_object_mut().unwrap().remove("cacheHit");
            }
            row.to_string()
        })
        .collect::<Vec<_>>()
        .join("\n");
    let output = explain("", &after);
    assert!(output.status.success());
    let report = String::from_utf8(output.stdout).unwrap();
    assert!(report.contains("After outcomes | remote hits: 1 | disk hits: 1 | local executions: 1 | remote executions: 1 | unknown outcomes: 4"), "{report}");
    assert!(report.contains("Records before/after: 0/8"));
    assert!(!report.contains("private strategy name"));
}

#[test]
fn malformed_or_truncated_logs_fail_without_a_partial_report() {
    let valid = spawn("edited", CHANGED, 5, false).to_string();
    // Put a valid record first to detect streaming output before whole-file validation.
    let malformed = format!("{valid}\n{{\"commandArgs\":[\"{COMMAND_SECRET}\"],!}}");
    let truncated = format!("{valid}\n{{\"environmentVariables\":[{{\"value\":\"{ENV_SECRET}");
    for (before, after) in [
        (malformed.as_str(), valid.as_str()),
        (valid.as_str(), truncated.as_str()),
    ] {
        let output = explain(before, after);
        assert_redacted(&String::from_utf8_lossy(&output.stdout));
        assert_redacted(&String::from_utf8_lossy(&output.stderr));
        assert!(
            !output.status.success(),
            "explain accepted malformed records"
        );
        assert!(output.stdout.is_empty(), "explain emitted a partial report");
        assert!(
            !output.stderr.is_empty(),
            "explain omitted a failure diagnostic"
        );
    }
}

#[test]
fn explain_requires_exactly_two_paths_and_prints_usage() {
    let usage = "usage: forge-service explain BEFORE.json AFTER.json";
    for args in [
        ["explain"].as_slice(),
        &["explain", "before.json"],
        &["explain", "before.json", "after.json", "extra.json"],
    ] {
        let output = process::output(
            Command::new(env!("CARGO_BIN_EXE_forge-service"))
                .env_clear()
                .args(args),
            Duration::from_secs(5),
            4096,
        )
        .expect("explain usage must be bounded");
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert_eq!(
            String::from_utf8_lossy(&output.stderr).trim(),
            format!("Error: {usage:?}")
        );
    }
}

#[test]
fn explain_output_accepts_exact_digest_and_redacts_local_names() {
    let prior = spawn("private-output", CHANGED, 5, true).to_string();
    let next = spawn("private-output", CHANGED, 7, false).to_string();
    let hash = format!("{:064x}", 8);
    let valid = invoke(&prior, &next, &["--output", &hash, "32"]);
    assert!(valid.status.success(), "{valid:?}");
    let report: Value = serde_json::from_slice(&valid.stdout).unwrap();
    assert_eq!(report["output"]["sha256"], hash);
    assert_eq!(report["output"]["size"], "32");
    assert_eq!(report["changed_inputs"], 1);
    assert_eq!(
        report["changes"][0]["before"]["sha256"],
        format!("{:064x}", 5)
    );
    assert_eq!(
        report["changes"][0]["after"]["sha256"],
        format!("{:064x}", 7)
    );
    let stdout = String::from_utf8(valid.stdout).unwrap();
    for name in [CHANGED, UNCHANGED, "private-output", "ForgeExplainFixture"] {
        assert!(!stdout.contains(name));
    }
    assert_redacted(&stdout);
    let missing = invoke(&prior, &next, &["--output", &hash, "33"]);
    assert!(!missing.status.success());
    assert!(missing.stdout.is_empty());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("output digest not found"));
    let invalid = invoke(&prior, &next, &["--output", "invalid", "32"]);
    assert!(!invalid.status.success());
    assert!(invalid.stdout.is_empty());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("lowercase SHA-256"));
}

#[test]
fn explain_weighted_reports_reference_time_without_candidate_timing() {
    let mut reference = spawn("weighted", CHANGED, 10, false);
    reference["digest"] = json!({
        "hash": format!("{:064x}", 10), "sizeBytes": "148", "hashFunctionName": "SHA256"
    });
    reference["platform"] = json!({"properties": []});
    reference["timeoutMillis"] = json!("0");
    for field in ["remotable", "cacheable", "remoteCacheable"] {
        reference[field] = json!(true);
    }
    let mut candidate = reference.clone();
    candidate["runner"] = json!("remote cache hit");
    candidate["cacheHit"] = json!(true);
    reference["metrics"] = json!({"executionWallTime": "1.000000001s", "totalTime": "2s"});

    let output = invoke(
        &reference.to_string(),
        &candidate.to_string(),
        &["--weighted"],
    );
    assert!(output.status.success(), "{:?}", output);
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_redacted(&stdout);
    let report: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(report["schema"], "forge-explain-weighted-v1");
    assert_eq!(report["matched_reference_time_coverage_ppm"], 1_000_000);
    assert_eq!(report["matched_weighted_remote_hit_rate_ppm"], 1_000_000);
    assert_eq!(
        report["matched"]["remote_hit_reference_execution_ns"],
        "1000000001"
    );

    let output = invoke(
        r#"{"runner":"local","runner":"remote"}"#,
        "{}",
        &["--weighted"],
    );
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("reference log: record 1"));
}

#[test]
fn explain_weighted_compare_uses_one_reference_and_three_logs() {
    let dir = Dir::new();
    let reference_path = dir.0.join("reference.json");
    let action = |name: &str, tag: u8, hit: bool| {
        let mut row = spawn(name, CHANGED, tag, hit);
        row["digest"] = json!({
            "hash": format!("{tag:064x}"), "sizeBytes": "148", "hashFunctionName": "SHA256"
        });
        for field in ["remotable", "cacheable", "remoteCacheable"] {
            row[field] = json!(true);
        }
        row
    };
    let log = |rows: &[Value]| {
        rows.iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>()
    };
    let mut reference = [
        action("compile", 12, false),
        action("link", 13, false),
        action("package", 14, false),
    ];
    for (row, duration) in reference.iter_mut().zip(["6s", "3s", "1s"]) {
        row["metrics"] = json!({"executionWallTime": duration});
    }
    fs::write(&reference_path, log(&reference)).unwrap();
    let reference_path = reference_path.to_str().unwrap();

    let mut package = action("package", 14, true);
    package["runner"] = json!("disk cache hit");
    let baseline = log(&[
        action("compile", 12, true),
        action("link", 13, false),
        package,
    ]);
    let candidate = log(&[action("link", 13, true), action("compile", 12, false)]);
    let compare = |baseline: &str, candidate: &str| -> Value {
        let output = invoke(baseline, candidate, &["--weighted-compare", reference_path]);
        assert!(output.status.success(), "{output:?}");
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert_redacted(&stdout);
        serde_json::from_str(&stdout).unwrap()
    };

    let report = compare(&baseline, &candidate);
    let delta = "candidate_minus_baseline_remote_hit_reference_execution_ns";
    assert_eq!(report["schema"], "forge-explain-weighted-comparison-v1");
    assert_eq!(report["reference"]["eligible_execution_ns"], "10000000000");
    assert_eq!(
        report["baseline"]["verified_remote_hit_reference_time_share_ppm"],
        600_000
    );
    assert_eq!(
        report["candidate"]["verified_remote_hit_reference_time_share_ppm"],
        300_000
    );
    assert_eq!(
        report["candidate"]["unmatched_eligible_reference_actions"]["no_candidate_key"],
        1
    );
    assert_eq!(
        report["paired"],
        json!({
            "actions": 2,
            "reference_execution_ns": "9000000000",
            "reference_time_coverage_ppm": 900_000,
            "baseline": {
                "remote_hits": 1,
                "remote_hit_reference_execution_ns": "6000000000",
                "non_remote_hit_reference_execution_ns": "3000000000",
                "weighted_remote_hit_rate_ppm": 666_666,
            },
            "candidate": {
                "remote_hits": 1,
                "remote_hit_reference_execution_ns": "3000000000",
                "non_remote_hit_reference_execution_ns": "6000000000",
                "weighted_remote_hit_rate_ppm": 333_333,
            },
            "candidate_minus_baseline_remote_hit_reference_execution_ns": "-3000000000",
        })
    );

    let swapped = compare(&candidate, &baseline);
    assert_eq!(swapped["reference"], report["reference"]);
    assert_eq!(swapped["baseline"], report["candidate"]);
    assert_eq!(swapped["candidate"], report["baseline"]);
    assert_eq!(swapped["paired"]["baseline"], report["paired"]["candidate"]);
    assert_eq!(swapped["paired"]["candidate"], report["paired"]["baseline"]);
    assert_eq!(swapped["paired"]["actions"], 2);
    assert_eq!(swapped["paired"]["reference_execution_ns"], "9000000000");
    assert_eq!(swapped["paired"]["reference_time_coverage_ppm"], 900_000);
    assert_eq!(swapped["paired"][delta], "3000000000");

    let mut failed_package = action("package", 14, true);
    failed_package["status"] = json!("FAILED");
    failed_package["exitCode"] = json!(1);
    let failed = compare(&baseline, &format!("{candidate}{failed_package}\n"));
    assert_eq!(failed["paired"], report["paired"]);
    assert_eq!(
        failed["candidate"]["observations"]["observed_remote_hit_records"],
        2
    );
    assert_eq!(failed["candidate"]["matched"]["remote_hits"], 1);
    assert_eq!(
        failed["candidate"]["unmatched_eligible_reference_actions"]["invalid_candidate_evidence"],
        1
    );

    let malformed = invoke(
        r#"{"runner":"local","runner":"remote"}"#,
        "{}",
        &["--weighted-compare", reference_path],
    );
    assert!(!malformed.status.success());
    assert!(malformed.stdout.is_empty());
    assert!(String::from_utf8_lossy(&malformed.stderr).contains("baseline log: record 1"));

    let missing = invoke("{}", "{}", &["--weighted-compare"]);
    assert!(!missing.status.success());
    assert!(missing.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&missing.stderr)
            .contains("REFERENCE.json BASELINE.json CANDIDATE.json")
    );

    let html = |baseline: &str, candidate: &str| {
        invoke_with_suffix(
            baseline,
            candidate,
            &["--weighted-compare", reference_path],
            &["--html"],
        )
    };
    let rendered = html(&baseline, &candidate);
    assert!(rendered.status.success(), "{rendered:?}");
    let page = String::from_utf8(rendered.stdout).unwrap();
    assert!(page.starts_with("<!doctype html>\n"));
    assert!(page.contains("default-src 'none'"));
    assert!(page.contains("<b>−3 s</b>"));
    assert!(page.contains("<dt>Paired coverage</dt><dd>90% · 9 s across 2 actions</dd>"));
    assert!(page.contains("<dt>Unpaired reference time</dt><dd>1 s across 1 action</dd>"));
    let (before, after) = page.split_once("<h2>Candidate</h2>").unwrap();
    for (arm, hit_time, hit_rate, missing) in
        [(before, 6, "66.6666%", 0), (after, 3, "33.3333%", 1)]
    {
        assert!(arm.contains(&format!(
            "<dt>Paired remote hit time</dt><dd>{hit_time} s</dd>"
        )));
        assert!(arm.contains(&format!(
            "<dt>Paired weighted hit rate</dt><dd>{hit_rate}</dd>"
        )));
        assert!(arm.contains(&format!(
            "<dt>No matching action record</dt><dd>{missing}</dd>"
        )));
        assert!(arm.contains("<dt>Verified remote hits in paired cohort</dt><dd>1</dd>"));
    }
    for forbidden in [
        "<script",
        "<link",
        "href=",
        "src=",
        "bazel-out/",
        CHANGED,
        "//:compile",
    ] {
        assert!(
            !page.contains(forbidden),
            "unexpected report text {forbidden}"
        );
    }
    assert_redacted(&page);

    let rejected = html(r#"{"runner":"local","runner":"remote"}"#, &candidate);
    assert!(!rejected.status.success());
    assert!(rejected.stdout.is_empty());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("baseline log: record 1"));

    let no_pair = html(&baseline, "");
    assert!(no_pair.status.success(), "{no_pair:?}");
    let page = String::from_utf8(no_pair.stdout).unwrap();
    assert!(page.contains("<b>Unknown</b>"));
    assert!(page.contains("<dt>Paired coverage</dt><dd>0%"));
    assert!(page.contains("<dt>Unpaired reference time</dt><dd>10 s across 3 actions</dd>"));

    fs::write(reference_path, "").unwrap();
    let empty = html(&baseline, &candidate);
    assert!(empty.status.success(), "{empty:?}");
    let page = String::from_utf8(empty.stdout).unwrap();
    assert!(page.contains("<b>Unknown</b>"));
    assert!(page.contains("<dt>Paired coverage</dt><dd>Unknown"));
    assert_eq!(
        page.matches("<dt>Paired weighted hit rate</dt><dd>Unknown</dd>")
            .count(),
        2
    );
}

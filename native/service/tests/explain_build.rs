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
    let dir = Dir::new();
    let before_path = dir.0.join("before.json");
    let after_path = dir.0.join("after.json");
    fs::write(&before_path, before).unwrap();
    fs::write(&after_path, after).unwrap();
    process::output(
        Command::new(env!("CARGO_BIN_EXE_forge-service"))
            .env_clear()
            .arg("explain")
            .arg(before_path)
            .arg(after_path),
        Duration::from_secs(5),
        8 * 1024,
    )
    .expect("explain must exit and report within the fixture bounds")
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

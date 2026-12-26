//! Independent black-box acceptance for the bounded shared-catalog inventory.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[path = "quorum_inventory/voters.rs"]
mod voters;

use prost::Message;
use serde_json::Value;
use std::{
    io::{self, Read},
    path::Path,
    process::Command,
    time::Duration,
};
use support::TestRoot;
use wire::build::bazel::remote::execution::v2 as api;

const DEADLINE: Duration = Duration::from_secs(8);
const OUTPUT_LIMIT: usize = 32 << 10;
const FIRST_SECRET: &[u8] = b"PRIVATE-OLD-ALPHA";
const OLD_SECOND_SECRET: &[u8] = b"PRIVATE-OLD-BRAVO";
const NEW_SECOND_SECRET: &[u8] = b"PRIVATE-NEW-BRAVO-LONGER";

fn run(
    root: &TestRoot,
    config: &Path,
    kind: &str,
    limit: &str,
    cursor: &str,
) -> (i32, String, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .arg("quorum-inventory")
        .arg(config)
        .arg(kind)
        .arg(limit)
        .arg(cursor);
    let (reader, writer) = io::pipe().unwrap();
    let exit = root
        .start_report(command, writer)
        .unwrap()
        .wait(DEADLINE)
        .expect("quorum-inventory child exits");
    let mut output = Vec::new();
    reader
        .take((OUTPUT_LIMIT + 1) as u64)
        .read_to_end(&mut output)
        .unwrap();
    assert!(output.len() <= OUTPUT_LIMIT, "report exceeded 32 KiB");
    (
        exit.status.code().unwrap_or(-1),
        String::from_utf8(output).unwrap(),
        exit.stderr,
    )
}

fn json(text: &str) -> Value {
    serde_json::from_str(text).expect("successful inventory page is JSON")
}

fn digest(byte: u8) -> String {
    format!("{byte:02x}").repeat(32)
}

fn result_bytes(output: &[u8]) -> usize {
    wire::build::bazel::remote::execution::v2::ActionResult {
        execution_metadata: Some(
            wire::build::bazel::remote::execution::v2::ExecutedActionMetadata {
                worker: String::from_utf8(output.to_vec()).unwrap(),
                ..Default::default()
            },
        ),
        ..Default::default()
    }
    .encode_to_vec()
    .len()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_inventory_paginates_a_fixed_cut_and_never_returns_action_values() {
    let root = TestRoot::new().unwrap();
    let lab = voters::Lab::start(&root).await;

    let (code, receipts_text, stderr) = run(&root, &lab.config, "receipts", "64", "-");
    assert_eq!(code, 0, "{stderr}");
    let receipts = json(&receipts_text);
    assert_eq!(receipts["schema"], "forge-quorum-inventory-v1");
    assert_eq!(receipts["kind"], "receipts");
    assert_eq!(receipts["revision"], 10);
    assert_eq!(receipts["placement_revision"], 1);
    assert_eq!(receipts["entries"].as_array().unwrap().len(), 64);
    assert_eq!(receipts["entries"][0]["sha256"], digest(0));
    assert_eq!(receipts["entries"][63]["sha256"], digest(63));
    assert_eq!(receipts["remaining"], 1);
    let receipt_cursor = receipts["next_cursor"].as_str().unwrap().to_owned();

    let (code, actions_text, stderr) = run(&root, &lab.config, "actions", "1", "-");
    assert_eq!(code, 0, "{stderr}");
    let actions = json(&actions_text);
    assert_eq!(actions["revision"], 10);
    assert_eq!(actions["entries"].as_array().unwrap().len(), 1);
    assert_eq!(actions["entries"][0]["sha256"], digest(0x41));
    assert_eq!(
        actions["entries"][0]["result_bytes"],
        result_bytes(FIRST_SECRET).to_string()
    );
    assert_eq!(actions["entries"][0]["dependency_count"], 0);
    assert_eq!(actions["remaining"], 1);
    assert!(!actions_text.contains(std::str::from_utf8(FIRST_SECRET).unwrap()));
    let action_cursor = actions["next_cursor"].as_str().unwrap().to_owned();

    // Change the latest catalog revision, replace the second action, and add
    // a later receipt while both already-issued cursors retain revision 10.
    lab.advance();

    let (code, last_receipt_text, stderr) =
        run(&root, &lab.config, "receipts", "64", &receipt_cursor);
    assert_eq!(code, 0, "{stderr}");
    let last_receipt = json(&last_receipt_text);
    assert_eq!(last_receipt["revision"], 10);
    assert_eq!(last_receipt["entries"].as_array().unwrap().len(), 1);
    assert_eq!(last_receipt["entries"][0]["sha256"], digest(64));
    assert_eq!(last_receipt["remaining"], 0);
    assert!(last_receipt["next_cursor"].is_null());

    let (code, old_action_text, stderr) = run(&root, &lab.config, "actions", "64", &action_cursor);
    assert_eq!(code, 0, "{stderr}");
    let old_action = json(&old_action_text);
    assert_eq!(old_action["revision"], 10);
    assert_eq!(old_action["entries"].as_array().unwrap().len(), 1);
    assert_eq!(old_action["entries"][0]["sha256"], digest(0x42));
    assert_eq!(
        old_action["entries"][0]["result_bytes"],
        result_bytes(OLD_SECOND_SECRET).to_string()
    );
    assert!(!old_action_text.contains(std::str::from_utf8(OLD_SECOND_SECRET).unwrap()));
    assert!(!old_action_text.contains(std::str::from_utf8(NEW_SECOND_SECRET).unwrap()));

    let (code, latest_text, stderr) = run(&root, &lab.config, "actions", "64", "-");
    assert_eq!(code, 0, "{stderr}");
    let latest = json(&latest_text);
    assert_eq!(latest["revision"], 11);
    assert_eq!(latest["entries"].as_array().unwrap().len(), 2);
    assert_eq!(latest["entries"][1]["sha256"], digest(0x42));
    assert_eq!(
        latest["entries"][1]["result_bytes"],
        result_bytes(NEW_SECOND_SECRET).to_string()
    );
    assert!(!latest_text.contains(std::str::from_utf8(NEW_SECOND_SECRET).unwrap()));

    // A cursor is collection-specific, and compacted history cannot be
    // silently replaced with a current page.
    let (code, wrong_kind, stderr) = run(&root, &lab.config, "receipts", "1", &action_cursor);
    assert_eq!(code, 1);
    assert!(wrong_kind.is_empty());
    assert!(
        stderr.contains("invalid quorum-inventory cursor"),
        "{stderr}"
    );
    lab.compact_through(10);
    let (code, compacted, stderr) = run(&root, &lab.config, "actions", "64", &action_cursor);
    assert_eq!(code, 1);
    assert!(compacted.is_empty());
    assert!(stderr.contains("inventory revision compacted"), "{stderr}");

    lab.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_inventory_rejects_malformed_inputs_before_opening_catalog() {
    let root = TestRoot::new().unwrap();
    let missing = root.path().join("no-such-catalog.conf");
    for (kind, limit, cursor, expected) in [
        ("receipts", "0", "-", "limit"),
        ("receipts", "65", "-", "limit"),
        ("receipts", "01", "-", "limit"),
        ("invalid", "1", "-", "kind"),
        ("actions", "1", "not-a-cursor", "cursor"),
    ] {
        let (code, stdout, stderr) = run(&root, &missing, kind, limit, cursor);
        assert_eq!(code, 1, "{kind} {limit} {cursor}");
        assert!(stdout.is_empty());
        assert!(stderr.contains(expected), "{stderr}");
    }
}

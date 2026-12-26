use super::*;

fn receipt((hash, size): (&str, u64), revision: u64) -> Value {
    json!({"sha256": hash, "size": size.to_string(), "mod_revision": revision.to_string()})
}

fn page(kind: &str, entries: Vec<Value>) -> Value {
    json!({
        "schema": "forge-quorum-inventory-v1", "kind": kind, "revision": 15,
        "placement_revision": 11, "generation": 1, "remaining": 0,
        "next_cursor": null, "entries": entries,
    })
}

fn seeded() -> Value {
    let mut row = receipt(("01".repeat(32).as_str(), 102), 14);
    row["result_bytes"] = json!("157");
    row["charged_bytes"] = json!("157");
    row["record_bytes"] = json!("190");
    row["dependency_bytes"] = json!("134217759");
    row["dependency_count"] = json!(2);
    row["closure_sha256"] = json!(OUTPUTS);
    json!([
        {"state":"active", "acks":2, "generation":1, "repairs":0, "groups":[PORTS],
         "destination":null, "aborts":0, "weight":null, "worker_revision":null,
         "revision":11, "objects":2, "actions":1},
        page("receipts", vec![receipt(COMPANION, 12), receipt(ARTIFACT, 13)]),
        page("actions", vec![row]),
    ])
}

fn audit(phase: Phase, value: &Value) -> Result<Value> {
    action(phase, &value[0], &value[1], &value[2])
}

#[test]
fn accepts_only_seeded_outputs_or_empty_phase_and_the_implicit_empty_log() {
    let mut input = seeded();
    let summary = audit(Phase::Seeded, &input).unwrap();
    assert_eq!(
        summary,
        json!({"placement_revision": 11, "receipts": input[1]["entries"], "actions": input[2]["entries"]})
    );
    assert!(audit(Phase::Empty, &input).is_err());
    input[2]["entries"][0]["dependency_count"] = json!(3);
    input[2]["entries"][0]["closure_sha256"] = json!(OUTPUTS_AND_EMPTY_LOG);
    assert!(audit(Phase::Seeded, &input).is_ok());
    input[0]["objects"] = json!(0);
    input[0]["actions"] = json!(0);
    input[1]["entries"] = json!([]);
    input[2]["entries"] = json!([]);
    assert!(audit(Phase::Empty, &input).is_ok());
    assert!(audit(Phase::Seeded, &input).is_err());
}

#[test]
fn rejects_the_catalog_negative_controls_and_incomplete_rows() {
    for (field, value) in [
        ("/0/repairs", json!(1)),
        ("/0/objects", json!(3)),
        ("/0/groups/0", json!([19103, 19102, 19101])),
        ("/1/remaining", json!(1)),
        ("/1/next_cursor", json!("unread")),
        ("/1/placement_revision", json!(12)),
        ("/1/entries/1/size", json!("134217727")),
        ("/1/entries/0/sha256", json!(ARTIFACT.0)),
        ("/2/entries/0/dependency_bytes", json!("134217728")),
        ("/2/entries/0/dependency_count", json!(3)),
        ("/2/entries/0/closure_sha256", json!(ARTIFACT.0)),
        ("/0/revision", json!(0)),
        ("/0/worker_revision", json!(10)),
        ("/2/revision", json!(16)),
        ("/1/entries/0/mod_revision", json!("11")),
        ("/1/entries/0/mod_revision", json!("16")),
        ("/1/entries/0/mod_revision", json!("012")),
        ("/1/entries/0/mod_revision", json!("18446744073709551616")),
        ("/2/entries/0/record_bytes", json!("157")),
    ] {
        let mut input = seeded();
        *input.pointer_mut(field).unwrap() = value;
        assert!(audit(Phase::Seeded, &input).is_err(), "accepted {field}");
    }
    let mut input = seeded();
    input[1].as_object_mut().unwrap().remove("next_cursor");
    assert!(audit(Phase::Seeded, &input).is_err());
}

#[test]
fn auxiliary_receipts_require_the_exact_action_key_and_at_most_one_small_peer() {
    let mut input = seeded();
    let action_key = input[2]["entries"][0]["sha256"]
        .as_str()
        .unwrap()
        .to_owned();
    let command = receipt(("02".repeat(32).as_str(), 190), 12);
    input[1]["entries"].as_array_mut().unwrap().push(command);
    input[0]["objects"] = json!(3);
    assert!(audit(Phase::Seeded, &input).is_err());
    let action_blob = receipt((&action_key, 102), 12);
    input[1]["entries"]
        .as_array_mut()
        .unwrap()
        .push(action_blob);
    input[0]["objects"] = json!(4);
    assert!(audit(Phase::Seeded, &input).is_ok());

    input[1]["entries"][2]["size"] = json!("4097");
    assert!(audit(Phase::Seeded, &input).is_err());
    input[1]["entries"][2]["size"] = json!("190");
    input[1]["entries"]
        .as_array_mut()
        .unwrap()
        .push(receipt(("03".repeat(32).as_str(), 1), 12));
    input[0]["objects"] = json!(5);
    assert!(audit(Phase::Seeded, &input).is_err());
}

fn healthy() -> Value {
    json!({
        "schema": "forge-quorum-health-v1", "generation": 1, "state": "active",
        "revision": 11, "acks": 2, "repairs": 0, "destination": null,
        "groups": [{
            "group": 0, "ports": [19101,19102,19103], "weight": 1, "buckets": 65536,
            "responding_members": 3, "status": "full",
            "owners": [
                {"port": 19101, "elapsed_ms": 0, "status": "ok"},
                {"port": 19102, "elapsed_ms": 1, "status": "ok"},
                {"port": 19103, "elapsed_ms": 2, "status": "ok"},
            ],
        }],
    })
}

#[test]
fn health_binds_each_success_to_the_ordered_pinned_roster() {
    assert!(health(&healthy()).is_ok());
    for (field, value) in [
        ("/acks", json!(3)),
        ("/repairs", json!(1)),
        ("/groups/0/ports", json!([19102, 19101, 19103])),
        ("/groups/0/status", json!("one_unavailable")),
        ("/groups/0/responding_members", json!(2)),
        ("/groups/0/owners/2/port", json!(19102)),
        ("/groups/0/owners/2/status", json!("identity_mismatch")),
        ("/destination", json!({})),
    ] {
        let mut input = healthy();
        *input.pointer_mut(field).unwrap() = value;
        assert!(health(&input).is_err(), "accepted {field}");
    }
    let mut input = healthy();
    input.as_object_mut().unwrap().remove("destination");
    assert!(health(&input).is_err());
}

#[test]
fn rejects_duplicate_decoded_keys_trailing_values_and_invalid_utf8() {
    assert!(parse(br#"{"one":{"a":1,"\u0061":1}}"#).is_err());
    assert!(parse(b"{} []").is_err());
    assert!(parse(&[0xff]).is_err());
    assert!(parse(b"{}\n").is_ok());
}

#[test]
fn rejects_missing_outputs_and_receipts_at_or_after_action_publication() {
    for slot in 0..2 {
        let mut input = seeded();
        input[1]["entries"].as_array_mut().unwrap().remove(slot);
        input[0]["objects"] = json!(1);
        assert!(audit(Phase::Seeded, &input).is_err());
        for revision in ["14", "15"] {
            let mut input = seeded();
            input[1]["entries"][slot]["mod_revision"] = json!(revision);
            assert!(audit(Phase::Seeded, &input).is_err());
        }
    }
    let mut input = seeded();
    input[0]["actions"] = json!(0);
    input[2]["entries"] = json!([]);
    assert!(audit(Phase::Seeded, &input).is_err());
}

#[cfg(target_os = "linux")]
mod offline {
    use super::*;
    use std::{
        fs::{self, DirBuilder},
        os::unix::fs::DirBuilderExt,
        path::PathBuf,
        process::{Command, Output},
        sync::atomic::{AtomicU64, Ordering},
    };

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "forge-large-audit-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            DirBuilder::new().mode(0o700).create(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn report(name: &Path, value: &Value) -> Value {
        fs::write(name, serde_json::to_vec(value).unwrap()).unwrap();
        document(name).unwrap()
    }

    fn canonical(root: &Path, evidence: &Value) -> Value {
        let status = report(&root.join("status.json"), &evidence[0]);
        let receipts = report(&root.join("receipts.json"), &evidence[1]);
        let actions = report(&root.join("actions.json"), &evidence[2]);
        action(Phase::Seeded, &status, &receipts, &actions).unwrap()
    }

    fn shell_audit(root: &Path, candidate: &Value) -> Output {
        const RUNNER: &str = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test/try-forge/large-team/run.sh"
        ));
        let (_, body) = RUNNER.split_once("\naudit() {\n").unwrap();
        let (body, _) = body.split_once("\n}\n").unwrap();
        fs::write(root.join("reopened-report"), format!("{candidate}\n")).unwrap();
        // Substitute only the external report producer and verifier command.
        // Exercise the runner's own move, comparison and failure branch.
        let script = format!(
            "set -eu\nauditor=/unused\nconfig=/unused\noperator() {{ :; }}\nshort() {{ cp -- reopened-report \"$1.stdout\"; }}\n\
             fail() {{ printf '%s\\n' \"$*\" >&2; exit 19; }}\naudit() {{\n{body}\n}}\n\
             audit reopened seeded"
        );
        Command::new("/bin/sh")
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .current_dir(root)
            .arg("-c")
            .arg(script)
            .output()
            .unwrap()
    }

    #[test]
    fn reopen_rejects_changed_rows_after_individually_valid_catalog_reports() {
        let root = Scratch::new();
        let cold = canonical(&root.0, &seeded());
        fs::write(root.0.join("cold.catalog"), format!("{cold}\n")).unwrap();

        let mut reopened = seeded();
        reopened[1]["revision"] = json!(16);
        reopened[2]["revision"] = json!(16);
        let stable = canonical(&root.0, &reopened);
        assert!(shell_audit(&root.0, &stable).status.success());

        for (field, value) in [
            ("/1/entries/0/mod_revision", json!("13")),
            ("/2/entries/0/mod_revision", json!("15")),
            ("/2/entries/0/sha256", json!("03".repeat(32))),
        ] {
            let mut changed = reopened.clone();
            *changed.pointer_mut(field).unwrap() = value;
            let changed = canonical(&root.0, &changed);
            let outcome = shell_audit(&root.0, &changed);
            assert_eq!(outcome.status.code(), Some(19), "{field}");
            assert!(
                String::from_utf8_lossy(&outcome.stderr)
                    .contains("reopened changed the immutable receipts or action")
            );
        }
    }

    #[test]
    fn accepts_a_bounded_health_file_and_rejects_stale_owner_and_invalid_files() {
        let root = Scratch::new();
        let name = root.0.join("health.json");
        let mut bytes = serde_json::to_vec(&healthy()).unwrap();
        bytes.resize(LIMIT, b' ');
        fs::write(&name, &bytes).unwrap();
        assert!(health(&document(&name).unwrap()).is_ok());

        bytes.push(b' ');
        fs::write(&name, bytes).unwrap();
        assert!(document(&name).is_err());
        fs::write(&name, b"").unwrap();
        assert!(document(&name).is_err());
        assert!(document(&root.0).is_err());

        let mut stale = healthy();
        stale["groups"][0]["owners"][2]["status"] = json!("identity_mismatch");
        assert!(health(&report(&name, &stale)).is_err());
        let link = root.0.join("health-link");
        std::os::unix::fs::symlink(&name, &link).unwrap();
        assert!(document(&link).is_err());
    }
}

use super::*;
use serde_json::json;

#[test]
fn only_the_new_seed_can_upload() {
    let old = endpoint("grpc://127.0.0.1:19000").unwrap();
    let new = endpoint("grpc://127.0.0.1:19001").unwrap();
    let cases = [
        (
            Phase::Previous,
            old,
            "--remote_accept_cached",
            "--noremote_upload_local_results",
        ),
        (
            Phase::Seed,
            new,
            "--noremote_accept_cached",
            "--remote_upload_local_results",
        ),
        (
            Phase::Warm,
            new,
            "--remote_accept_cached",
            "--noremote_upload_local_results",
        ),
        (
            Phase::Rollback,
            old,
            "--remote_accept_cached",
            "--noremote_upload_local_results",
        ),
    ];
    for (phase, address, accept, upload) in cases {
        let flags = phase.flags(address);
        assert_eq!(
            flags,
            [
                format!("--remote_cache={address}"),
                accept.to_owned(),
                upload.to_owned()
            ]
        );
    }
}

#[test]
fn aliases_and_output_traversal_are_refused() {
    for raw in [
        "grpc://localhost:19000",
        "grpc://127.0.0.2:19000",
        "grpc://127.0.0.1:019000",
        "grpc://127.0.0.1:0",
        "grpc://127.0.0.1:19000/",
        "grpcs://127.0.0.1:19000",
        "grpc://user@127.0.0.1:19000",
    ] {
        assert!(endpoint(raw).is_err(), "{raw}");
    }
    for raw in ["/outside", "../outside", "package/../outside", "", "."] {
        assert!(outputs(&[raw.into()]).is_err(), "{raw}");
    }
    assert!(outputs(&["package/out".into(), "package/./out".into()]).is_err());
    assert_eq!(
        outputs(&["package/output with spaces".into()])
            .unwrap()
            .len(),
        1
    );
}

fn fixture(remote: bool) -> (serde_json::Value, Vec<(String, proof::Artifact)>) {
    let name = "bazel-out/k8-fastbuild/bin/package/output with spaces";
    let hash = "c".repeat(64);
    (
        json!({
            "targetLabel": "//package:bundle",
            "commandArgs": ["/bin/bash", "-c", "cat input > output"],
            "inputs": [{"path": "input", "digest": {
                "hash": "a".repeat(64), "sizeBytes": "3", "hashFunctionName": "SHA-256"
            }}],
            "environmentVariables": [{"name": "LC_ALL", "value": "C"}],
            "timeoutMillis": "0",
            "digest": {"hash": "b".repeat(64), "sizeBytes": "148", "hashFunctionName": "SHA256"},
            "mnemonic": "Genrule",
            "listedOutputs": [name],
            "actualOutputs": [{"path": name, "digest": {
                "hash": hash, "sizeBytes": "3", "hashFunctionName": "SHA-256",
            }}],
            "runner": if remote { "remote cache hit" } else { "linux-sandbox" },
            "cacheHit": remote,
        }),
        vec![(
            name.into(),
            proof::Artifact {
                bytes: 3,
                sha256: hash,
            },
        )],
    )
}

#[test]
fn observed_outcomes_and_selected_bytes_must_agree_in_every_phase() {
    let (cold, outputs) = fixture(false);
    let (warm, _) = fixture(true);
    let expected = proof::check_log(&warm.to_string(), &outputs, true).unwrap();
    assert_eq!(
        expected,
        proof::check_log(&cold.to_string(), &outputs, false).unwrap()
    );
    assert!(proof::check_log(&cold.to_string(), &outputs, true).is_err());
    assert!(proof::check_log(&warm.to_string(), &outputs, false).is_err());

    let mut wrong = warm.clone();
    wrong["actualOutputs"][0]["digest"]["sizeBytes"] = json!("4");
    assert!(proof::check_log(&wrong.to_string(), &outputs, true).is_err());
    wrong = warm.clone();
    wrong["cacheHit"] = json!(false);
    assert!(proof::check_log(&wrong.to_string(), &outputs, true).is_err());
    wrong = warm.clone();
    wrong["runner"] = json!("disk cache hit");
    assert!(proof::check_log(&wrong.to_string(), &outputs, true).is_err());
    wrong = warm.clone();
    wrong["targetLabel"] = json!("//package:another");
    assert_ne!(
        expected,
        proof::check_log(&wrong.to_string(), &outputs, true).unwrap()
    );

    assert!(proof::check_log("", &outputs, true).is_err());
    assert!(proof::check_log(&format!("{warm}\n{warm}"), &outputs, true).is_err());
    let contradictory = warm.to_string().replacen(
        "\"cacheHit\":true",
        "\"cacheHit\":false,\"cacheHit\":true",
        1,
    );
    assert!(proof::check_log(&contradictory, &outputs, true).is_err());
}

#[test]
fn materialization_must_stay_in_the_current_base() {
    use std::os::unix::fs::symlink;

    let root = runner::Scratch::new(&std::env::temp_dir()).unwrap();
    let base = root.path().join("phase");
    let bin = base.join("execroot/work/bazel-out/k8-fastbuild/bin");
    fs::create_dir_all(&bin).unwrap();
    fs::write(bin.join("generated file"), b"abc").unwrap();
    let selected = [PathBuf::from("generated file")];
    let paths = proof::artifacts(&base, &bin, &selected).unwrap();
    assert_eq!(paths[0].0, "bazel-out/k8-fastbuild/bin/generated file");
    assert_eq!(paths[0].1.bytes, 3);
    assert_eq!(
        paths[0].1.sha256,
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert!(proof::artifacts(&root.path().join("stale"), &bin, &selected).is_err());

    fs::write(root.path().join("same bytes"), b"abc").unwrap();
    fs::remove_file(bin.join("generated file")).unwrap();
    symlink(root.path().join("same bytes"), bin.join("generated file")).unwrap();
    assert!(proof::artifacts(&base, &bin, &selected).is_err());
}

#[test]
fn a_mismatch_preserves_completed_builds_and_stops_before_warm() {
    let root = runner::Scratch::new(&std::env::temp_dir()).unwrap();
    let path = root.path().join("receipt.jsonl");
    let mut journal = journal::Journal::open(Some(&path), 1).unwrap();
    let (remote, files) = fixture(true);
    let (local, _) = fixture(false);
    let error = verify_phases("old", "new", &mut journal, |phase, _, journal| {
        journal.build_exit(phase, true)?;
        let mut outputs = files
            .iter()
            .map(|(path, file)| {
                (
                    path.clone(),
                    proof::Artifact {
                        bytes: file.bytes,
                        sha256: file.sha256.clone(),
                    },
                )
            })
            .collect::<Vec<_>>();
        let remote_phase = phase != Phase::Seed;
        let log = if remote_phase { &remote } else { &local };
        let actions = proof::check_log(&log.to_string(), &outputs, remote_phase).unwrap();
        if phase == Phase::Seed {
            outputs[0].1.sha256 = "d".repeat(64);
        }
        Ok(proof::Observation { actions, outputs })
    })
    .unwrap_err();
    assert!(error.contains("seed: action identities or selected file bytes differ"));
    journal.terminal(false).unwrap();
    let rows = fs::read_to_string(&path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(rows[0]["planned_build_phases"], 4);
    assert_eq!(
        rows[2],
        json!({"kind":"build_exit","phase":"previous","outcome":"success"})
    );
    assert_eq!(
        rows[3],
        json!({
            "kind":"phase_result","phase":"previous","outcome":"verified",
            "remote_hits":1,"local_executions":0,"verified_outputs":1,"stage":null
        })
    );
    assert_eq!(
        rows[5],
        json!({"kind":"build_exit","phase":"seed","outcome":"success"})
    );
    assert_eq!(
        rows[6],
        json!({
            "kind":"phase_result","phase":"seed","outcome":"failed",
            "remote_hits":0,"local_executions":1,"verified_outputs":1,"stage":"compare"
        })
    );
    assert_eq!(rows[7], json!({"kind":"terminal","outcome":"failed"}));
    assert_eq!(rows.len(), 8);
    let serialized = fs::read_to_string(&path).unwrap();
    for private in ["package", "bundle", &"c".repeat(64), &"d".repeat(64)] {
        assert!(!serialized.contains(private));
    }
    assert!(journal::Journal::open(Some(&path), 1).is_err());
}

#[test]
fn a_partial_run_retains_observed_exit_without_a_verdict() {
    let root = runner::Scratch::new(&std::env::temp_dir()).unwrap();
    let path = root.path().join("partial.jsonl");
    let mut journal = journal::Journal::open(Some(&path), 2).unwrap();
    journal.phase_start(Phase::Previous).unwrap();
    journal.build_exit(Phase::Previous, false).unwrap();
    drop(journal);
    let rows = fs::read_to_string(path).unwrap();
    assert_eq!(rows.lines().count(), 3);
    assert!(rows.contains("\"kind\":\"build_exit\",\"outcome\":\"failed\",\"phase\":\"previous\""));
    assert!(!rows.contains("terminal"));
    assert!(!rows.contains("phase_result"));
}

#[test]
fn a_nonzero_child_exit_is_observed_without_fabricating_hit_counts() {
    let root = runner::Scratch::new(&std::env::temp_dir()).unwrap();
    let path = root.path().join("failed.jsonl");
    let console = root.path().join("console.log");
    let mut journal = journal::Journal::open(Some(&path), 1).unwrap();
    let error = verify_phases("old", "new", &mut journal, |phase, _, journal| {
        assert_eq!(phase, Phase::Previous);
        let mut command = std::process::Command::new("/bin/sh");
        command.args(["-c", "exit 17"]);
        let mut child = Process::start(command, "test build", &console, None)?;
        wait_build(
            &mut child,
            phase,
            &root.path().join("not-written"),
            &console,
            journal,
            || Ok(()),
        )?;
        panic!("the failing child cannot provide a verified build");
    })
    .unwrap_err();
    assert!(error.contains("Bazel exited with exit status: 17"));
    journal.terminal(false).unwrap();
    let rows = fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        rows[2],
        json!({"kind":"build_exit","phase":"previous","outcome":"failed"})
    );
    assert_eq!(
        rows[3],
        json!({
            "kind":"phase_result","phase":"previous","outcome":"failed",
            "remote_hits":null,"local_executions":null,"verified_outputs":null,"stage":"build_or_evidence"
        })
    );
    assert_eq!(rows[4], json!({"kind":"terminal","outcome":"failed"}));
    assert_eq!(rows.len(), 5);
}

#[cfg(target_os = "linux")]
mod cancelled;

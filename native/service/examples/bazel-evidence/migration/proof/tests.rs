use super::*;
use serde_json::json;

const OUT: &str = "bazel-out/k8-fastbuild/bin/app/report.txt";

fn spawn(remote: bool) -> Value {
    // Shape of Bazel 7.6.1 SpawnExec JSON. Use synthetic paths, values
    // and hashes. Bazel spells the action and file algorithms differently.
    json!({
        "commandArgs": ["/bin/bash", "-c", "cat app/source.txt > bazel-out/k8-fastbuild/bin/app/report.txt"],
        "environmentVariables": [
            {"name":"PATH","value":"/usr/bin:/bin"},
            {"name":"LC_ALL","value":"C"}
        ],
        "inputs": [
            {"path":"app/source.txt","digest":{
                "hash":"a".repeat(64),"sizeBytes":"3","hashFunctionName":"SHA-256"
            },"isTool":false,"symlinkTargetPath":""},
            {"path":"tools/genrule-setup.sh","digest":{
                "hash":"b".repeat(64),"sizeBytes":"512","hashFunctionName":"SHA-256"
            },"isTool":true,"symlinkTargetPath":""}
        ],
        "platform":{"properties":[]},
        "timeoutMillis":"0",
        "listedOutputs":[OUT],
        "actualOutputs":[{"path":OUT,"digest":{
            "hash":"c".repeat(64),"sizeBytes":"3","hashFunctionName":"SHA-256"
        }}],
        "runner":if remote {"remote cache hit"} else {"processwrapper-sandbox"},
        "cacheHit":remote,
        "exitCode":0,
        "status":"",
        "targetLabel":"//app:report",
        "mnemonic":"Genrule",
        "digest":{"hash":"d".repeat(64),"sizeBytes":"141","hashFunctionName":"SHA256"}
    })
}

fn observe(row: &Value, remote: bool) -> Result<Observation> {
    let outputs = vec![(
        OUT.into(),
        Artifact {
            bytes: 3,
            sha256: "c".repeat(64),
        },
    )];
    let actions = check_log(&row.to_string(), &outputs, remote)?;
    Ok(Observation { actions, outputs })
}

#[test]
fn same_selected_bytes_cannot_hide_a_different_spawn_or_action_digest() {
    let original = spawn(true);
    let baseline = observe(&original, true).unwrap();
    type Edit = fn(&mut Value);
    let cases: [(&str, Edit); 8] = [
        ("command", |v| {
            v["commandArgs"][2] = json!("cat app/source.txt; true")
        }),
        ("argument order", |v| {
            v["commandArgs"].as_array_mut().unwrap().swap(1, 2)
        }),
        ("environment", |v| {
            v["environmentVariables"][1]["value"] = json!("C.UTF-8")
        }),
        ("input hash", |v| {
            v["inputs"][0]["digest"]["hash"] = json!("e".repeat(64))
        }),
        ("input size", |v| {
            v["inputs"][0]["digest"]["sizeBytes"] = json!("4")
        }),
        ("action hash", |v| {
            v["digest"]["hash"] = json!("e".repeat(64))
        }),
        ("action size", |v| v["digest"]["sizeBytes"] = json!("142")),
        ("platform", |v| {
            v["platform"]["properties"] = json!([{"name":"cpu","value":"arm64"}])
        }),
    ];
    for (case, edit) in cases {
        let mut changed = original.clone();
        edit(&mut changed);
        assert_eq!(original["actualOutputs"], changed["actualOutputs"]);
        assert!(baseline != observe(&changed, true).unwrap(), "{case}");
    }
}

#[test]
fn local_and_remote_spawns_require_the_same_valid_action_digest() {
    let baseline = observe(&spawn(true), true).unwrap();
    assert_eq!(baseline, observe(&spawn(false), false).unwrap());
    for remote in [false, true] {
        let mut missing = spawn(remote);
        missing.as_object_mut().unwrap().remove("digest");
        assert!(observe(&missing, remote).is_err());
        for invalid in [
            Value::Null,
            json!({}),
            json!({"hash":"f".repeat(64),"sizeBytes":"0","hashFunctionName":"SHA256"}),
            json!({"hash":"f".repeat(63),"sizeBytes":"141","hashFunctionName":"SHA256"}),
            json!({"hash":"f".repeat(64),"sizeBytes":"141","hashFunctionName":"SHA-1"}),
        ] {
            missing["digest"] = invalid;
            assert!(observe(&missing, remote).is_err());
        }
        missing["digest"] = json!({
            "hash":"e".repeat(64),"sizeBytes":"141","hashFunctionName":"SHA256"
        });
        assert_ne!(baseline, observe(&missing, remote).unwrap());
    }
}

#[test]
fn input_and_environment_order_are_cosmetic_but_missing_or_ambiguous_fields_fail() {
    let original = spawn(true);
    let baseline = observe(&original, true).unwrap();
    let mut reordered = original.clone();
    for field in ["environmentVariables", "inputs"] {
        reordered[field].as_array_mut().unwrap().reverse();
    }
    assert_eq!(baseline, observe(&reordered, true).unwrap());
    for field in ["commandArgs", "environmentVariables", "inputs"] {
        let mut missing = original.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(observe(&missing, true).is_err(), "{field}");
    }
    for field in ["environmentVariables", "inputs"] {
        let mut duplicate = original.clone();
        let list = duplicate[field].as_array_mut().unwrap();
        list.push(list[0].clone());
        assert!(observe(&duplicate, true).is_err(), "{field}");
    }
    let mut bad_digest = original.clone();
    bad_digest["inputs"][0]["digest"]["sizeBytes"] = json!("03");
    assert!(observe(&bad_digest, true).is_err());

    let mut link = original;
    link["inputs"][0] = json!({"path":"app/source.txt","symlinkTargetPath":"fixture.txt"});
    let local = observe(&link, true).unwrap();
    link["inputs"][0]["symlinkTargetPath"] = json!("other.txt");
    assert_ne!(local, observe(&link, true).unwrap());
}

#[test]
fn duplicate_record_parser_errors_do_not_repeat_private_log_keys() {
    let log = r#"{"private-marker": "first", "private-marker": "second"}"#;
    let error = check_log(log, &[], true).unwrap_err();
    assert_eq!(error, "record 1: invalid execution log JSON");
}

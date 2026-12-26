use super::*;
use serde_json::{Value, json};

fn row(output: &str) -> Value {
    json!({
        "commandArgs": ["/bin/bash", "-c", "private command material"],
        "environmentVariables": [
            {"name":"PRIVATE_ENV_KEY","value":"private environment material"},
            {"name":"PATH","value":"/usr/bin"}
        ],
        "inputs": [
            {"path":"src/main.cc","digest":{
                "hash":"ab".repeat(32), "hashFunctionName":"SHA-256", "sizeBytes":"16384"
            },"isTool":false,"symlinkTargetPath":""}
        ],
        "listedOutputs": [output, "bazel-out/k8-fastbuild/bin/extra.info"],
        "actualOutputs": [],
        "runner":"processwrapper-sandbox",
        "cacheHit":false, "cacheable":true, "remotable":true,
        "status":"", "exitCode":0, "mnemonic":"CppCompile", "targetLabel":"//src:bin"
    })
}

fn parse(rows: &[Value]) -> Log {
    let logs = rows
        .iter()
        .map(|row| serde_json::to_string_pretty(row).unwrap())
        .collect::<String>();
    input::parse(&logs).unwrap()
}

#[test]
fn diagnoses_changed_action_from_spawn_sequence_and_keeps_private_fields_out() {
    let before = row("bazel-out/k8-fastbuild/bin/main.o");
    let mut after = before.clone();
    after["commandArgs"][2] = json!("alternate private command");
    after["environmentVariables"][0]["value"] = json!("alternate private value");
    after["inputs"][0]["digest"]["hash"] = json!("cd".repeat(32));
    after["inputs"].as_array_mut().unwrap().push(json!({
        "path":"src/extra.h","digest":{"hash":"ff".repeat(32),"sizeBytes":"1"}
    }));
    after["listedOutputs"].as_array_mut().unwrap().reverse();
    after["runner"] = json!("local");
    after["cacheable"] = json!(false);
    let same = row("bazel-out/k8-fastbuild/bin/unchanged.o");
    let got = report(&parse(&[before, same.clone()]), &parse(&[same, after]));
    for expected in [
        "Records before/after: 2/2",
        "explicitly noncacheable: 0/1",
        "Keys matched: 2 | changed: 1 | incomplete evidence: 0",
        "\"//src:bin\" \"CppCompile\" output",
        "changed command, environment",
        "changed \"src/main.cc\"",
        "added \"src/extra.h\"",
        "runner=local, cacheable=no",
    ] {
        assert!(got.contains(expected), "{expected} missing from {got}");
    }
    for private in [
        "private command",
        "private value",
        "PRIVATE_ENV_KEY",
        "private environment",
    ] {
        assert!(!got.contains(private), "{private} leaked");
    }
}

#[test]
fn separates_missing_evidence_and_duplicate_identities_from_byte_changes() {
    let ambiguous = row("ambiguous.o");
    let mut partial = row("partial.o");
    partial["inputs"][0]
        .as_object_mut()
        .unwrap()
        .remove("digest");
    partial.as_object_mut().unwrap().remove("cacheHit");
    partial["runner"] = json!("unrecognized private runner");
    let mut reordered = row("partial.o");
    reordered["environmentVariables"]
        .as_array_mut()
        .unwrap()
        .reverse();
    reordered["inputs"][0]
        .as_object_mut()
        .unwrap()
        .remove("digest");
    let got = report(
        &parse(&[
            ambiguous.clone(),
            ambiguous.clone(),
            row("removed.o"),
            reordered,
        ]),
        &parse(&[
            ambiguous,
            partial,
            row("new.o"),
            json!({"mnemonic":"Unkeyed"}),
        ]),
    );
    assert!(got.contains("unkeyed: 0/1"));
    assert!(got.contains("Keys matched: 1 | changed: 0 | incomplete evidence: 1 | ambiguous: 1 | before only: 1 | after only: 1"));
    assert!(got.contains("ambiguous identity"));
    assert!(got.contains("unknown input evidence"));
    assert!(got.contains("runner=unknown, cacheable=yes, logged cacheHit=unknown"));
    assert!(!got.contains("unrecognized private runner"));
}

#[test]
fn rejects_trailing_fragments_arrays_duplicate_keys_and_bounds_without_echoing_text() {
    for (text, error) in [
        ("[{}]", "not a spawn object"),
        ("{}{\"secret\":", "invalid JSON at record 2"),
        (
            r#"{"inputs":[{"path":"a","pa\u0074h":"b"}]}"#,
            "duplicate JSON field",
        ),
    ] {
        let got = input::parse(text).err().unwrap();
        assert!(got.contains(error), "{got}");
        assert!(!got.contains("secret"));
    }
    let large = format!("{{\"padding\":\"{}\"}}", "x".repeat(1 << 20));
    assert!(input::parse(&large).err().unwrap().contains("1 MiB"));
    let many = "{}".repeat(input::RECORD_LIMIT + 1);
    assert!(input::parse(&many).err().unwrap().contains("32768 records"));
}

#[test]
fn bounds_details_and_escapes_control_characters() {
    let rows: Vec<_> = (0..ROW_LIMIT + 2)
        .map(|i| {
            let mut entry = row(&format!("bad\n\u{1b}{i:04}"));
            entry["listedOutputs"].as_array_mut().unwrap().remove(1);
            entry
        })
        .collect();
    let got = report(&Log::default(), &parse(&rows));
    assert!(got.contains("Detail rows omitted: 2"));
    assert!(got.contains("bad\\n\\u{1b}0000"));
    assert!(!got.contains('\u{1b}'));
    assert!(got.len() <= REPORT_LIMIT);
}

#[test]
fn input_change_precedes_earlier_cache_observation_rows() {
    let mut before: Vec<_> = (0..ROW_LIMIT + 1)
        .map(|i| row(&format!("000-{i:04}.o")))
        .collect();
    let mut after = before.clone();
    for action in &mut after {
        action["runner"] = json!("remote cache hit");
        action["cacheHit"] = json!(true);
    }
    let edited = row("zzz-edited.o");
    let mut edited_after = edited.clone();
    edited_after["inputs"][0]["path"] = json!("edited.h");
    before.push(edited);
    after.push(edited_after);
    let got = report(&parse(&before), &parse(&after));
    let detail = got.lines().find(|line| line.starts_with('"')).unwrap();
    assert!(detail.contains("zzz-edited.o") && detail.contains("added \"edited.h\""));
    assert!(got.contains("changed: 1 | incomplete evidence: 0"));
    assert!(got.contains("Detail rows omitted: 2"));
}

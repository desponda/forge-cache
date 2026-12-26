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

fn action_rows() -> [Value; 4] {
    ["parse", "resolve", "emit", "driver"]
        .into_iter()
        .enumerate()
        .map(|(index, target)| {
            let output = format!("bazel-out/k8-fastbuild/bin/src/{target}.o");
            let mut entry = row(&output);
            entry["targetLabel"] = json!(format!("//src:{target}"));
            entry["listedOutputs"] = json!([output]);
            entry["actualOutputs"] = json!([{
                "path": output,
                "digest": {
                    "hash": format!("{:064x}", 0xdef0 + index),
                    "sizeBytes": "32768",
                    "hashFunctionName": "SHA-256",
                },
            }]);
            // SpawnExec's top-level digest is the REAPI action identity,
            // independent of the file digests and the structural key.
            entry["digest"] = json!({
                "hash": format!("{:064x}", 0xabc0 + index),
                "sizeBytes": "148",
                "hashFunctionName": "SHA256",
            });
            entry["remoteCacheable"] = json!(true);
            entry
        })
        .collect::<Vec<_>>()
        .try_into()
        .unwrap()
}

fn identity_report(
    before: &[Value],
    after: &[Value],
    identities: usize,
    keys: usize,
    ambiguous: usize,
) -> String {
    let got = report(&parse(before), &parse(after));
    let structural = format!(
        "Keys matched: {keys} | changed: 0 | incomplete evidence: 0 | ambiguous: {ambiguous} | before only: 0 | after only: 0"
    );
    assert!(got.lines().any(|line| line == structural), "{got}");
    let lines: Vec<_> = got
        .lines()
        .filter(|line| line.starts_with("Action identities matched:"))
        .collect();
    let expected = format!("Action identities matched: {identities}");
    assert_eq!(lines, [expected.as_str()], "{got}");
    got
}

#[test]
fn action_identity_matches_the_same_structural_key_and_full_digest() {
    let before = action_rows();
    let mut hits = before.clone();
    for hit in &mut hits {
        hit["runner"] = json!("remote cache hit");
        hit["cacheHit"] = json!(true);
    }
    let mut reordered = hits.clone();
    reordered.reverse();
    let got = identity_report(&before, &reordered, 4, 4, 0);
    assert!(got.contains("After outcomes | remote hits: 4 |"));

    let mut changed = hits.clone();
    changed[0]["digest"]["hash"] = json!("bd".repeat(32));
    identity_report(&before, &changed, 3, 4, 0);

    let mut different_size = hits.clone();
    different_size[0]["digest"]["sizeBytes"] = json!("149");
    identity_report(&before, &different_size, 3, 4, 0);

    let mut swapped = hits.clone();
    swapped[0]["digest"] = hits[1]["digest"].clone();
    swapped[1]["digest"] = hits[0]["digest"].clone();
    identity_report(&before, &swapped, 2, 4, 0);

    let mut missing = hits;
    missing[0].as_object_mut().unwrap().remove("digest");
    identity_report(&before, &missing, 3, 4, 0);
}

#[test]
fn action_identity_needs_a_unique_hash_and_a_unique_structural_key_on_both_sides() {
    let clean = action_rows();
    let mut repeated = clean.clone();
    repeated[1]["digest"] = clean[0]["digest"].clone();
    identity_report(&clean, &repeated, 2, 4, 0);
    identity_report(&repeated, &clean, 2, 4, 0);

    let mut unkeyed = clean.to_vec();
    unkeyed.push(json!({"mnemonic": "CppCompile", "digest": clean[0]["digest"]}));
    let got = identity_report(&clean, &unkeyed, 3, 4, 0);
    assert!(got.contains("unkeyed: 0/1"));
    identity_report(&unkeyed, &clean, 3, 4, 0);

    // A case and size alias cannot make the existing hash unique, even
    // when the second record cannot itself establish an action identity.
    unkeyed[4]["digest"]["hash"] = json!(
        clean[0]["digest"]["hash"]
            .as_str()
            .unwrap()
            .to_ascii_uppercase()
    );
    unkeyed[4]["digest"]["sizeBytes"] = json!("149");
    identity_report(&clean, &unkeyed, 3, 4, 0);

    let mut duplicate_key = clean.to_vec();
    let mut duplicate = clean[0].clone();
    duplicate["digest"] = json!({
        "hash": "ef".repeat(32), "sizeBytes": "148", "hashFunctionName": "SHA256"
    });
    duplicate_key.push(duplicate);
    identity_report(&clean, &duplicate_key, 3, 3, 1);
    identity_report(&duplicate_key, &clean, 3, 3, 1);
}

#[test]
fn matching_action_digests_require_canonical_bazel_identity_evidence() {
    for (field, invalid) in [
        ("sizeBytes", json!("0148")),
        ("sizeBytes", json!("+148")),
        ("sizeBytes", json!(148)),
        ("sizeBytes", json!("0")),
        ("sizeBytes", json!("-1")),
        ("sizeBytes", json!("9223372036854775808")),
        ("sizeBytes", json!("18446744073709551616")),
        ("hashFunctionName", json!("SHA-256")),
        ("hashFunctionName", json!("BLAKE3")),
        ("hash", json!("AB".repeat(32))),
        ("hash", json!("deadbeef")),
    ] {
        let mut rows = action_rows();
        rows[0]["digest"][field] = invalid;
        // Equal spelling on both sides is insufficient if it is invalid.
        identity_report(&rows, &rows, 3, 4, 0);
    }
}

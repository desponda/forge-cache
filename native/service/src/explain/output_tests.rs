use super::*;

fn file(path: &str, tag: u8, size: &str) -> Value {
    json!({"path": path, "digest": {
        "hash": format!("{tag:064x}"), "sizeBytes": size, "hashFunctionName": "SHA-256",
    }})
}

fn spawn(dir: &str, input: u8, output: u8) -> Value {
    let output_path = format!("{dir}/result.bin");
    json!({
        "targetLabel": "//private:target",
        "mnemonic": "PrivateMnemonic",
        "listedOutputs": [&output_path],
        "actualOutputs": [file(&output_path, output, "677")],
        "inputs": [file("private/input.bin", input, "16384")],
        "runner": "remote cache hit",
        "cacheHit": true,
    })
}

fn diagnose(before: &[Value], after: &[Value]) -> Result<Value, String> {
    let parse = |rows: &[Value], selection| {
        let text = rows
            .iter()
            .map(|row| format!("{row:#}\n"))
            .collect::<String>();
        input::parse_selected(&text, selection)
    };
    let hash = format!("{:064x}", 42);
    let after = parse(
        after,
        Selection::Output(input::CasDigest {
            hash: &hash,
            size: 677,
        }),
    )?;
    let key = after
        .selected
        .as_ref()
        .ok_or("output digest not found in after log")?;
    let before = parse(before, Selection::Prior(key))?;
    report(&before, &after, &hash, 677)
}

#[test]
fn exact_pair_disambiguates_same_basename_and_redacts_names() {
    let before = spawn("private/original", 5, 41);
    let mut wrong_size = spawn("private/wrong", 7, 42);
    wrong_size["actualOutputs"][0]["digest"]["sizeBytes"] = json!("678");
    let after = spawn("private/original", 6, 42);
    let result = diagnose(
        &[before],
        &[wrong_size, spawn("private/other", 9, 43), after],
    )
    .unwrap();
    assert_eq!(result["changed_inputs"], 1);
    assert_eq!(result["unknown_inputs"], 0);
    assert_eq!(
        result["changes"],
        json!([{
            "kind": "changed",
            "before": {"sha256": format!("{:064x}", 5), "size": "16384"},
            "after": {"sha256": format!("{:064x}", 6), "size": "16384"},
        }])
    );
    for private in ["private", "PrivateMnemonic", "result.bin", "input.bin"] {
        assert!(!result.to_string().contains(private));
    }
}

#[test]
fn missing_and_ambiguous_producers_fail_closed() {
    let before = spawn("private/original", 5, 41);
    let after = spawn("private/original", 6, 42);
    let duplicate = spawn("private/other", 7, 42);
    let cases = [
        (
            vec![before.clone()],
            vec![duplicate.clone(), after.clone()],
            "ambiguous output",
        ),
        (
            vec![before.clone(), before.clone()],
            vec![after.clone()],
            "ambiguous action identity in before",
        ),
        (
            vec![before.clone()],
            vec![before.clone(), after.clone()],
            "ambiguous action identity in after",
        ),
        (
            vec![before.clone()],
            vec![before],
            "output digest not found",
        ),
        (
            vec![],
            vec![after],
            "matching action producer not found in before",
        ),
    ];
    for (prior, next, expected) in cases {
        let error = diagnose(&prior, &next).unwrap_err();
        assert!(error.contains(expected), "{error}");
        assert!(!error.contains("private"));
    }
}

#[test]
fn selector_requires_a_canonical_sha256_and_size() {
    let hash = "ab".repeat(32);
    assert_eq!(selector(&hash, "0"), Ok(0));
    for malformed in ["", "00", "+1", "-1", " 1", "9223372036854775808"] {
        assert!(selector(&hash, malformed).is_err());
    }
    for malformed in [
        "",
        &hash[..62],
        &hash.to_ascii_uppercase(),
        &"zz".repeat(32),
    ] {
        assert!(selector(malformed, "1").is_err());
    }
}

#[test]
fn incomplete_input_evidence_and_report_row_bound_are_explicit() {
    let before = spawn("private/original", 5, 41);
    let mut after = spawn("private/original", 6, 42);
    let rows = after["inputs"].as_array_mut().unwrap();
    rows.extend((0..ROW_LIMIT).map(|i| file(&format!("private/{i}"), 6, "1")));
    let report = diagnose(std::slice::from_ref(&before), std::slice::from_ref(&after)).unwrap();
    assert_eq!(report["changed_inputs"], ROW_LIMIT + 1);
    assert_eq!(report["omitted_changes"], 1);
    assert_eq!(report["changes"].as_array().unwrap().len(), ROW_LIMIT);
    after.as_object_mut().unwrap().remove("inputs");
    let report = diagnose(&[before], &[after]).unwrap();
    assert!(report["changed_inputs"].is_null());
    assert!(report["unknown_inputs"].is_null());
    assert_eq!(report["changes"], json!([]));
}

#[test]
fn changed_output_with_unchanged_recorded_inputs_is_visible() {
    let mut before = spawn("private/original", 5, 41);
    let after = spawn("private/original", 5, 42);
    let report = diagnose(std::slice::from_ref(&before), std::slice::from_ref(&after)).unwrap();
    assert_eq!(report["changed_inputs"], 0);
    assert_eq!(report["output_changed"], true);
    assert_eq!(report["before_output"]["sha256"], format!("{:064x}", 41));
    assert_eq!(report["before_output"]["size"], "677");

    let mut ambiguous = before.clone();
    let duplicate = ambiguous["actualOutputs"][0].clone();
    ambiguous["actualOutputs"]
        .as_array_mut()
        .unwrap()
        .push(duplicate);
    assert!(
        diagnose(&[ambiguous], std::slice::from_ref(&after))
            .unwrap_err()
            .contains("ambiguous matching output path")
    );

    before["actualOutputs"] = json!([]);
    let report = diagnose(&[before], std::slice::from_ref(&after)).unwrap();
    assert!(report["before_output"].is_null());
    assert!(report["output_changed"].is_null());

    let report = diagnose(std::slice::from_ref(&after), std::slice::from_ref(&after)).unwrap();
    assert_eq!(report["output_changed"], false);
}

fn action_digest(pair: &str, size: &str) -> Value {
    json!({
        "hash": pair.repeat(32),
        "sizeBytes": size,
        "hashFunctionName": "SHA256",
    })
}

fn action_evidence(pair: &str, size: &str) -> Value {
    json!({"sha256": pair.repeat(32), "size": size})
}

#[test]
fn output_action_evidence_uses_the_selected_producers_and_redacts_raw_fields() {
    let mut before = spawn("private/original", 5, 41);
    before["digest"] = action_digest("ab", "9007199254740993");
    let mut after = spawn("private/original", 6, 42);
    after["digest"] = action_digest("cd", "9223372036854775807");
    after["digest"]["privateExtra"] = json!("digest-private-value");
    after["commandArgs"] = json!(["command-private-value"]);
    after["environmentVariables"] = json!([{
        "name": "PRIVATE_ENV_NAME",
        "value": "environment-private-value",
    }]);

    let mut unrelated_before = spawn("private/unrelated-before", 7, 43);
    unrelated_before["digest"] = action_digest("ef", "123");
    // File hashes are separate evidence, even if one equals an action hash.
    unrelated_before["actualOutputs"][0]["digest"]["hash"] = json!("ab".repeat(32));
    let mut unrelated_after = spawn("private/unrelated-after", 8, 44);
    unrelated_after["digest"] = action_digest("de", "456");
    unrelated_after["inputs"][0]["digest"]["hash"] = json!("cd".repeat(32));

    let report = diagnose(&[unrelated_before, before], &[after, unrelated_after]).unwrap();
    assert_eq!(report["schema"], "forge-explain-output-v1");
    assert_eq!(
        report["before_action"],
        action_evidence("ab", "9007199254740993")
    );
    assert_eq!(
        report["after_action"],
        action_evidence("cd", "9223372036854775807")
    );
    assert_eq!(report["changed_inputs"], 1);
    let serialized = report.to_string();
    for raw in [
        "private",
        "PrivateMnemonic",
        "PRIVATE_ENV_NAME",
        "hashFunctionName",
        "sizeBytes",
        "privateExtra",
    ] {
        assert!(!serialized.contains(raw), "disclosed {raw}");
    }
}

#[test]
fn output_action_evidence_requires_a_unique_hash_in_each_full_log() {
    let mut before = spawn("private/original", 5, 41);
    before["digest"] = action_digest("ab", "150");
    let mut after = spawn("private/original", 6, 42);
    after["digest"] = action_digest("ab", "150");

    // The same digest is allowed once in each log. A competing claim may
    // have a conflicting size or a case alias, on an unkeyed row.
    let clean = diagnose(std::slice::from_ref(&before), std::slice::from_ref(&after)).unwrap();
    let expected = action_evidence("ab", "150");
    assert_eq!(clean["before_action"], expected);
    assert_eq!(clean["after_action"], expected);

    for spelling in ["ab", "AB"] {
        let unkeyed = json!({"mnemonic": "Unkeyed", "digest": action_digest(spelling, "151")});
        let prior_conflict = diagnose(
            &[before.clone(), unkeyed.clone()],
            std::slice::from_ref(&after),
        )
        .unwrap();
        assert_eq!(prior_conflict.get("before_action"), Some(&Value::Null));
        assert_eq!(prior_conflict["after_action"], expected);

        let next_conflict =
            diagnose(std::slice::from_ref(&before), &[unkeyed, after.clone()]).unwrap();
        assert_eq!(next_conflict["before_action"], expected);
        assert_eq!(next_conflict.get("after_action"), Some(&Value::Null));
    }
}

#[test]
fn output_action_evidence_does_not_substitute_for_missing_or_malformed_digests() {
    let mut before = spawn("private/original", 5, 41);
    before["digest"] = action_digest("ab", "150");
    let after = spawn("private/original", 6, 42);
    let mut unrelated = spawn("private/unrelated", 7, 43);
    unrelated["digest"] = action_digest("cd", "150");
    let report = diagnose(std::slice::from_ref(&before), &[unrelated, after.clone()]).unwrap();
    assert_eq!(report["before_action"], action_evidence("ab", "150"));
    assert_eq!(report.get("after_action"), Some(&Value::Null));

    for (field, invalid) in [
        ("hash", json!("CD".repeat(32))),
        ("hashFunctionName", json!("SHA-256")),
        ("sizeBytes", json!(150)),
        ("sizeBytes", json!("0150")),
        ("sizeBytes", json!("0")),
        ("sizeBytes", json!("9223372036854775808")),
    ] {
        let mut malformed = after.clone();
        malformed["digest"] = action_digest("cd", "150");
        malformed["digest"][field] = invalid;
        let report = diagnose(std::slice::from_ref(&before), &[malformed]).unwrap();
        assert_eq!(report["before_action"], action_evidence("ab", "150"));
        assert_eq!(report.get("after_action"), Some(&Value::Null), "{field}");
        assert_eq!(report["output"]["size"], "677");
    }
}

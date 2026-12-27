use super::*;

fn spawn(id: u8, runner: &str, hit: bool, duration: &str) -> Value {
    json!({
        "targetLabel": format!("//:fixture-secrets-{id}"),
        "mnemonic": "Genrule",
        "listedOutputs": [format!("private/output-{id}")],
        "commandArgs": ["/bin/sh", "-c", "private command"],
        "environmentVariables": [{"name": "SECRET", "value": "private environment"}],
        "platform": {"properties": []},
        "timeoutMillis": "0",
        "inputs": [{
            "path": "private/input",
            "digest": {"hash": format!("{id:064x}"), "sizeBytes": "4", "hashFunctionName": "SHA-256"}
        }],
        "digest": {"hash": format!("{id:064x}"), "sizeBytes": "148", "hashFunctionName": "SHA256"},
        "runner": runner,
        "cacheHit": hit,
        "status": "",
        "exitCode": 0,
        "remotable": true,
        "cacheable": true,
        "remoteCacheable": true,
        "metrics": {"executionWallTime": duration, "totalTime": "99s"},
    })
}

fn sample(rows: &[Value]) -> Sample {
    let text: String = rows.iter().map(|row| format!("{row}\n")).collect();
    parse(&text).unwrap()
}

#[test]
fn weights_the_reference_execution_and_reports_partial_coverage() {
    let reference = sample(&[
        spawn(1, "local", false, "0.100000001s"),
        spawn(2, "processwrapper-sandbox", false, "0.900000002s"),
        spawn(3, "local", false, "1.000000003s"),
        spawn(4, "remote", false, "3s"),
    ]);
    let mut changed = spawn(3, "remote cache hit", true, "0s");
    changed["digest"]["hash"] = json!(format!("{:064x}", 42));
    let candidate = sample(&[
        spawn(2, "local", false, "90s"),
        changed,
        spawn(1, "remote cache hit", true, "0s"),
        spawn(5, "remote cache hit", true, "0s"),
    ]);
    let report = report(&reference, &candidate);
    assert_eq!(report["reference"]["records"], 4);
    assert_eq!(report["reference"]["eligible_actions"], 3);
    assert_eq!(report["reference"]["eligible_execution_ns"], "2000000006");
    assert_eq!(
        report["reference"]["excluded_records"]["not_local_execution"],
        1
    );
    assert_eq!(report["candidate"]["observed_remote_hit_records"], 3);
    assert_eq!(
        report["matched"],
        json!({
            "actions": 2,
            "remote_hits": 1,
            "reference_execution_ns": "1000000003",
            "remote_hit_reference_execution_ns": "100000001",
        })
    );
    assert_eq!(report["matched_reference_time_coverage_ppm"], 500_000);
    assert_eq!(report["matched_weighted_remote_hit_rate_ppm"], 100_000);
    assert_eq!(
        report["unmatched_eligible_reference_actions"]["changed_action"],
        1
    );
    for secret in [
        "fixture-secrets",
        "private/",
        "private command",
        "private environment",
    ] {
        assert!(!report.to_string().contains(secret));
    }
}

#[test]
fn contradictory_rows_and_repeated_actions_get_no_hit_credit() {
    let mut before_succeeded = spawn(5, "local", false, "3s");
    before_succeeded["exitCode"] = json!(1);
    let mut after_failed = spawn(1, "remote cache hit", true, "0s");
    after_failed["status"] = json!("FAILED");
    let mut after_inconsistent = spawn(2, "remote cache hit", true, "0s");
    after_inconsistent["cacheHit"] = json!(false);
    let mut after_changed = spawn(3, "remote cache hit", true, "0s");
    after_changed["commandArgs"] = json!(["different command"]);
    let mut unkeyed_duplicate = spawn(4, "remote cache hit", true, "0s");
    unkeyed_duplicate
        .as_object_mut()
        .unwrap()
        .remove("listedOutputs");
    unkeyed_duplicate["digest"]["sizeBytes"] = json!("149");

    let reference = sample(&[
        spawn(1, "local", false, "1s"),
        spawn(2, "local", false, "1s"),
        spawn(3, "local", false, "1s"),
        spawn(4, "local", false, "1s"),
        before_succeeded,
        spawn(6, "local", false, "0s"),
        spawn(7, "local", false, "1s"),
        spawn(7, "local", false, "2s"),
        spawn(8, "local", false, "1s"),
        spawn(9, "local", false, "1s"),
    ]);
    let candidate = sample(&[
        after_failed,
        after_inconsistent,
        after_changed,
        unkeyed_duplicate,
        spawn(4, "remote cache hit", true, "0s"),
        spawn(7, "remote cache hit", true, "0s"),
        spawn(8, "remote cache hit", true, "0s"),
        spawn(8, "remote cache hit", true, "0s"),
    ]);
    let report = report(&reference, &candidate);
    assert_eq!(report["reference"]["eligible_actions"], 6);
    assert_eq!(
        report["reference"]["excluded_records"],
        json!({
            "unkeyed": 0,
            "duplicate_key": 2,
            "not_local_execution": 0,
            "invalid_evidence": 1,
            "ambiguous_digest": 0,
                "ambiguous_output": 0,
            "missing_positive_duration": 1,
        })
    );
    assert_eq!(
        report["unmatched_eligible_reference_actions"],
        json!({
            "no_candidate_key": 1,
            "ambiguous_candidate": 2,
            "invalid_candidate_evidence": 1,
            "changed_action": 1,
            "unknown_candidate_outcome": 1,
        })
    );
    assert_eq!(report["matched"]["remote_hit_reference_execution_ns"], "0");
    assert_eq!(report["matched_reference_time_coverage_ppm"], 0);
    assert!(report["matched_weighted_remote_hit_rate_ppm"].is_null());
}

#[test]
fn exact_duration_uses_only_positive_protobuf_json_seconds() {
    for (raw, expected) in [
        ("2s", 2_000_000_000),
        ("0.001s", 1_000_000),
        ("0.000001s", 1_000),
        ("0.000000001s", 1),
        ("315576000000.999999999s", 315_576_000_000_999_999_999),
    ] {
        assert_eq!(duration_ns(&json!(raw)), Some(expected), "{raw}");
    }
    for raw in [
        "",
        "3ms",
        "-0.010s",
        "01s",
        "1e3s",
        "1.s",
        "0s",
        "0.000s",
        "0.1s",
        "0.0000000001s",
        "+4s",
        "315576000001s",
    ] {
        assert_eq!(duration_ns(&json!(raw)), None, "{raw}");
    }
    assert_eq!(duration_ns(&json!(1)), None);
    let empty = report(&sample(&[]), &sample(&[]));
    assert!(empty["matched_reference_time_coverage_ppm"].is_null());
    assert!(empty["matched_weighted_remote_hit_rate_ppm"].is_null());
    assert!(parse(r#"{"metrics":{"executionWallTime":"1s","executionWallTime":"2s"}}"#).is_err());
}

#[test]
fn only_complete_reference_evidence_can_supply_a_weight() {
    let mut no_digest = spawn(1, "local", false, "1s");
    no_digest.as_object_mut().unwrap().remove("digest");
    let mut only_total_time = spawn(2, "local", false, "1s");
    only_total_time["metrics"] = json!({"totalTime": "1s"});
    let mut invalid_platform = spawn(3, "local", false, "1s");
    invalid_platform["platform"]["properties"] = json!([{"name": "cpu"}]);
    let mut not_remotely_cacheable = spawn(4, "local", false, "1s");
    not_remotely_cacheable["remoteCacheable"] = json!(false);
    let mut duplicate_digest = spawn(5, "local", false, "1s");
    duplicate_digest["digest"] = spawn(6, "local", false, "1s")["digest"].clone();
    let reference = sample(&[
        no_digest,
        only_total_time,
        invalid_platform,
        not_remotely_cacheable,
        duplicate_digest,
        spawn(6, "local", false, "1s"),
    ]);
    let candidate = sample(&[spawn(6, "remote cache hit", true, "0s")]);
    let report = report(&reference, &candidate);
    assert_eq!(report["reference"]["eligible_actions"], 0);
    assert_eq!(
        report["reference"]["excluded_records"]["invalid_evidence"],
        3
    );
    assert_eq!(
        report["reference"]["excluded_records"]["missing_positive_duration"],
        1
    );
    assert_eq!(
        report["reference"]["excluded_records"]["ambiguous_digest"],
        2
    );
    assert_eq!(report["matched"]["remote_hits"], 0);
    assert!(report["matched_weighted_remote_hit_rate_ppm"].is_null());
}

#[test]
fn same_digest_cannot_hide_a_changed_input_tool_role() {
    let mut local = spawn(1, "linux-sandbox", false, "0.200s");
    local["inputs"][0]["isTool"] = json!(true);
    let mut hit = local.clone();
    hit["runner"] = json!("remote cache hit");
    hit["cacheHit"] = json!(true);
    hit["inputs"][0]["isTool"] = json!(false);

    let result = report(&sample(&[local]), &sample(&[hit]));
    assert_eq!(result["reference"]["eligible_actions"], 1);
    assert_eq!(result["matched"]["remote_hits"], 0);
    assert_eq!(
        result["unmatched_eligible_reference_actions"]["changed_action"],
        1
    );
    assert!(result["matched_weighted_remote_hit_rate_ppm"].is_null());
}

#[test]
fn identically_empty_commands_do_not_supply_execution_evidence() {
    let mut local = spawn(1, "local", false, "1s");
    let mut hit = spawn(1, "remote cache hit", true, "0s");
    for command in [Some(json!([])), Some(json!([""])), None] {
        for row in [&mut local, &mut hit] {
            let fields = row.as_object_mut().unwrap();
            match &command {
                Some(command) => fields.insert("commandArgs".into(), command.clone()),
                None => fields.remove("commandArgs"),
            };
        }
        let result = report(&sample(&[local.clone()]), &sample(&[hit.clone()]));
        assert_eq!(
            result["reference"]["excluded_records"]["invalid_evidence"],
            1
        );
        assert_eq!(result["matched"]["remote_hit_reference_execution_ns"], "0");
        assert!(result["matched_weighted_remote_hit_rate_ppm"].is_null());
    }
}

#[test]
fn disk_hits_and_remote_executions_have_reference_weight_but_no_remote_hit_credit() {
    let local = [
        spawn(1, "sandboxed-worker", false, "0.015s"),
        spawn(2, "processwrapper-sandbox", false, "0.035s"),
    ];
    let candidate = [
        spawn(1, "disk cache hit", true, "100s"),
        spawn(2, "remote", false, "200s"),
    ];
    let result = report(&sample(&local), &sample(&candidate));
    assert_eq!(
        result["matched"],
        json!({
            "actions": 2,
            "remote_hits": 0,
            "reference_execution_ns": "50000000",
            "remote_hit_reference_execution_ns": "0",
        })
    );
    assert_eq!(result["matched_reference_time_coverage_ppm"], 1_000_000);
    assert_eq!(result["matched_weighted_remote_hit_rate_ppm"], 0);
}

#[test]
fn malformed_input_digests_cannot_supply_timing_evidence() {
    let mut local = spawn(1, "local", false, "1s");
    let mut hit = spawn(1, "remote cache hit", true, "0s");
    for digest in [
        json!({"hash": "dead", "sizeBytes": "4", "hashFunctionName": "SHA-256"}),
        json!({"hash": "ab".repeat(32), "sizeBytes": "4", "hashFunctionName": "unknown"}),
    ] {
        local["inputs"][0]["digest"] = digest.clone();
        hit["inputs"][0]["digest"] = digest;
        let result = report(&sample(&[local.clone()]), &sample(&[hit.clone()]));
        assert_eq!(
            result["reference"]["excluded_records"]["invalid_evidence"],
            1
        );
        assert_eq!(result["matched"]["remote_hits"], 0);
    }
}

#[test]
fn matching_timeouts_must_fit_a_nonnegative_signed_duration() {
    for (timeout, hits) in [
        ("9223372036854775807", 1),
        ("9223372036854775808", 0),
        ("18446744073709551615", 0),
        ("-1", 0),
        ("-0", 0),
    ] {
        let mut local = spawn(1, "local", false, "1s");
        let mut hit = spawn(1, "remote cache hit", true, "0s");
        local["timeoutMillis"] = json!(timeout);
        hit["timeoutMillis"] = json!(timeout);
        let result = report(&sample(&[local]), &sample(&[hit]));
        assert_eq!(result["matched"]["remote_hits"], hits, "{timeout}");
    }
}

#[test]
fn optional_defaults_and_unrelated_log_metadata_preserve_identity() {
    let mut local = spawn(1, "local", false, "1s");
    local["commandArgs"] = json!(["/bin/sh", ""]);
    let mut hit = local.clone();
    hit["runner"] = json!("remote cache hit");
    hit["cacheHit"] = json!(true);
    hit["runtimeMetadata"] = json!({"other": 1});
    hit["inputs"][0]["isTool"] = json!(false);
    hit["inputs"][0]["symlinkTargetPath"] = json!("");
    hit["inputs"][0]["digest"]["nonIdentityMetadata"] = json!("ignored");
    for field in ["platform", "timeoutMillis"] {
        hit.as_object_mut().unwrap().remove(field);
    }

    let result = report(&sample(&[local]), &sample(&[hit]));
    assert_eq!(result["matched"]["remote_hits"], 1);
    assert_eq!(
        result["matched"]["remote_hit_reference_execution_ns"],
        "1000000000"
    );
}

#[test]
fn duplicate_or_malformed_identity_entries_leave_the_candidate_unscored() {
    let local = spawn(1, "local", false, "1s");
    let hit = spawn(1, "remote cache hit", true, "0s");
    for (field, value) in [
        (
            "inputs",
            json!([local["inputs"][0].clone(), local["inputs"][0].clone()]),
        ),
        (
            "environmentVariables",
            json!([
                {"name": "SECRET", "value": "one"},
                {"name": "SECRET", "value": "two"}
            ]),
        ),
        (
            "inputs",
            json!([{
                "path": "private/input", "isTool": "false",
                "digest": local["inputs"][0]["digest"].clone()
            }]),
        ),
        (
            "inputs",
            json!([{
                "path": "private/input",
                "digest": {"hash": "0".repeat(64), "sizeBytes": "04", "hashFunctionName": "SHA-256"}
            }]),
        ),
    ] {
        let mut malformed = hit.clone();
        malformed[field] = value;
        let result = report(&sample(std::slice::from_ref(&local)), &sample(&[malformed]));
        assert_eq!(result["reference"]["eligible_actions"], 1);
        assert_eq!(
            result["unmatched_eligible_reference_actions"]["invalid_candidate_evidence"], 1,
            "{field}"
        );
        assert_eq!(result["matched"]["remote_hits"], 0, "{field}");
    }
}

#[test]
fn identity_fields_cannot_alias_through_concatenation_or_noncanonical_digest_spellings() {
    let mut local = spawn(0xab, "local", false, "1s");
    let mut hit = spawn(0xab, "remote cache hit", true, "0s");
    local["inputs"] = json!([{"path":"a","symlinkTargetPath":"bc"}]);
    hit["inputs"] = json!([{"path":"ab","symlinkTargetPath":"c"}]);
    let reference = sample(std::slice::from_ref(&local));
    let changed = report(&reference, &sample(&[hit.clone()]));
    assert_eq!(
        changed["unmatched_eligible_reference_actions"]["changed_action"],
        1
    );

    hit["inputs"] = local["inputs"].clone();
    let mut wrong_size = hit.clone();
    wrong_size["digest"]["sizeBytes"] = json!("149");
    let changed = report(&reference, &sample(&[wrong_size]));
    assert_eq!(
        changed["unmatched_eligible_reference_actions"]["changed_action"],
        1
    );

    let mut alias = hit.clone();
    alias["digest"]["hash"] = json!(hit["digest"]["hash"].as_str().unwrap().to_ascii_uppercase());
    alias["digest"]["sizeBytes"] = json!("149");
    alias.as_object_mut().unwrap().remove("listedOutputs");
    let repeated = report(&reference, &sample(&[hit, alias]));
    assert_eq!(
        repeated["unmatched_eligible_reference_actions"]["ambiguous_candidate"],
        1
    );
    assert_eq!(repeated["matched"]["remote_hits"], 0);
}

#[test]
fn canceled_reference_producer_excludes_the_shared_output_weight() {
    let reference = [
        spawn(1, "local", false, "1s"),
        spawn(2, "local", false, "2s"),
    ];
    let candidate = [
        spawn(1, "remote cache hit", true, "0s"),
        spawn(2, "remote cache hit", true, "0s"),
    ];
    let mut canceled = spawn(3, "local", false, "0s");
    canceled["listedOutputs"] = reference[0]["listedOutputs"].clone();
    canceled["status"] = json!("CANCELLED");
    canceled["exitCode"] = json!(1);
    let result = report(
        &sample(&[reference[0].clone(), canceled, reference[1].clone()]),
        &sample(&candidate),
    );
    assert_eq!(result["reference"]["eligible_actions"], 1);
    assert_eq!(result["reference"]["eligible_execution_ns"], "2000000000");
    assert_eq!(
        result["reference"]["excluded_records"]["ambiguous_output"],
        1
    );
    assert_eq!(result["matched"]["remote_hits"], 1);
    assert_eq!(
        result["matched"]["remote_hit_reference_execution_ns"],
        "2000000000"
    );
}

#[test]
fn unkeyed_or_canceled_candidate_claim_blocks_the_whole_multi_output_match() {
    let mut local = spawn(1, "local", false, "1s");
    local["listedOutputs"] = json!(["private/output-1", "private/second-output"]);
    let mut hit = spawn(1, "remote cache hit", true, "0s");
    hit["listedOutputs"] = local["listedOutputs"].clone();
    let other = spawn(2, "remote cache hit", true, "0s");
    let reference = sample(&[local, spawn(2, "local", false, "2s")]);
    let mut canceled = spawn(3, "local", false, "0s");
    canceled["listedOutputs"] = json!(["private/second-output", "private/separate-output"]);
    canceled["status"] = json!("CANCELLED");
    canceled["exitCode"] = json!(1);
    let mut unkeyed = spawn(3, "unrecognized-runner", false, "0s");
    unkeyed["listedOutputs"] = json!([null, "private/second-output"]);
    for conflict in [canceled, unkeyed] {
        for candidate in [
            vec![conflict.clone(), hit.clone(), other.clone()],
            vec![hit.clone(), other.clone(), conflict],
        ] {
            let result = report(&reference, &sample(&candidate));
            assert_eq!(result["reference"]["eligible_actions"], 2);
            assert_eq!(result["reference"]["eligible_execution_ns"], "3000000000");
            assert_eq!(result["candidate"]["observed_remote_hit_records"], 2);
            assert_eq!(
                result["unmatched_eligible_reference_actions"]["ambiguous_candidate"],
                1
            );
            assert_eq!(result["matched"]["remote_hits"], 1);
            assert_eq!(
                result["matched"]["remote_hit_reference_execution_ns"],
                "2000000000"
            );
            assert_eq!(result["matched_reference_time_coverage_ppm"], 666_666);
        }
    }
}

#[test]
fn repeated_output_claims_count_toward_the_log_budget() {
    let record = format!(
        r#"{{"listedOutputs":[{}"x"]}}"#,
        r#""x","#.repeat(OUTPUT_CLAIM_LIMIT)
    );
    assert_eq!(
        parse(&record).err().as_deref(),
        Some("execution log exceeds 100000 declared output claims")
    );
}

#[test]
fn paired_coverage_uses_only_the_intersection_and_counts_changed_keys() {
    let reference = sample(&[
        spawn(1, "local", false, "6s"),
        spawn(2, "local", false, "3s"),
        spawn(3, "local", false, "1s"),
        spawn(4, "local", false, "10s"),
        spawn(5, "local", false, "2s"),
        spawn(6, "local", false, "4s"),
    ]);
    let baseline = sample(&[
        spawn(1, "remote cache hit", true, "0s"),
        spawn(2, "local", false, "99s"),
        spawn(3, "disk cache hit", true, "0s"),
        spawn(4, "remote cache hit", true, "0s"),
        spawn(5, "remote cache hit", true, "0s"),
        spawn(5, "remote cache hit", true, "0s"),
        spawn(6, "local", false, "99s"),
    ]);
    let mut renamed = spawn(4, "remote cache hit", true, "0s");
    renamed["listedOutputs"] = json!(["private/new-output"]);
    let mut changed = spawn(6, "remote cache hit", true, "0s");
    changed["commandArgs"] = json!(["private changed command"]);
    let candidate = sample(&[
        renamed,
        changed,
        spawn(5, "remote cache hit", true, "0s"),
        spawn(3, "remote cache hit", false, "0s"),
        spawn(2, "remote cache hit", true, "0s"),
        spawn(1, "remote cache hit", true, "0s"),
    ]);

    let result = paired::report(&reference, &baseline, &candidate);
    assert_eq!(result["reference"]["eligible_execution_ns"], "26000000000");
    assert_eq!(
        result["baseline"]["matched"]["reference_execution_ns"],
        "24000000000"
    );
    assert_eq!(
        result["baseline"]["matched"]["remote_hit_reference_execution_ns"],
        "16000000000"
    );
    assert_eq!(
        result["baseline"]["unmatched_eligible_reference_actions"]["ambiguous_candidate"],
        1
    );
    assert_eq!(
        result["candidate"]["observations"]["observed_remote_hit_records"],
        5
    );
    assert_eq!(
        result["candidate"]["matched"],
        json!({
            "actions": 3,
            "remote_hits": 3,
            "reference_execution_ns": "11000000000",
            "remote_hit_reference_execution_ns": "11000000000",
        })
    );
    assert_eq!(
        result["candidate"]["unmatched_eligible_reference_actions"],
        json!({
            "no_candidate_key": 1,
            "ambiguous_candidate": 0,
            "invalid_candidate_evidence": 0,
            "changed_action": 1,
            "unknown_candidate_outcome": 1,
        })
    );
    assert_eq!(
        result["candidate"]["verified_remote_hit_reference_time_share_ppm"],
        423_076
    );
    assert_eq!(
        result["candidate"]["matched_weighted_remote_hit_rate_ppm"],
        1_000_000
    );
    assert_eq!(
        result["paired"],
        json!({
            "actions": 2,
            "reference_execution_ns": "9000000000",
            "reference_time_coverage_ppm": 346_153,
            "baseline": {
                "remote_hits": 1,
                "remote_hit_reference_execution_ns": "6000000000",
                "non_remote_hit_reference_execution_ns": "3000000000",
                "weighted_remote_hit_rate_ppm": 666_666,
            },
            "candidate": {
                "remote_hits": 2,
                "remote_hit_reference_execution_ns": "9000000000",
                "non_remote_hit_reference_execution_ns": "0",
                "weighted_remote_hit_rate_ppm": 1_000_000,
            },
            "candidate_minus_baseline_remote_hit_reference_execution_ns": "3000000000",
        })
    );
    let swapped = paired::report(&reference, &candidate, &baseline);
    assert_eq!(
        swapped["paired"]["candidate_minus_baseline_remote_hit_reference_execution_ns"],
        "-3000000000"
    );

    let text = result.to_string();
    for private in [
        "fixture-secrets",
        "private/",
        "private command",
        "private environment",
    ] {
        assert!(!text.contains(private));
    }
}

#[test]
fn disjoint_equal_weight_matches_have_no_paired_delta() {
    let reference = sample(&[
        spawn(1, "local", false, "1s"),
        spawn(2, "local", false, "1s"),
    ]);
    let baseline = sample(&[spawn(1, "remote cache hit", true, "0s")]);
    let candidate = sample(&[spawn(2, "disk cache hit", true, "0s")]);
    let result = paired::report(&reference, &baseline, &candidate);
    assert_eq!(
        result["baseline"]["matched_reference_time_coverage_ppm"],
        500_000
    );
    assert_eq!(
        result["candidate"]["matched_reference_time_coverage_ppm"],
        500_000
    );
    assert_eq!(
        result["candidate"]["verified_remote_hit_reference_time_share_ppm"],
        0
    );
    assert_eq!(result["paired"]["actions"], 0);
    assert_eq!(result["paired"]["reference_time_coverage_ppm"], 0);
    assert!(result["paired"]["candidate"]["weighted_remote_hit_rate_ppm"].is_null());
    assert!(
        result["paired"]["candidate_minus_baseline_remote_hit_reference_execution_ns"].is_null()
    );

    let no_reference_time = paired::report(&sample(&[]), &baseline, &candidate);
    assert!(no_reference_time["paired"]["reference_time_coverage_ppm"].is_null());
    assert!(
        no_reference_time["baseline"]["verified_remote_hit_reference_time_share_ppm"].is_null()
    );

    let tie = paired::report(&reference, &candidate, &candidate);
    assert_eq!(
        tie["paired"]["candidate_minus_baseline_remote_hit_reference_execution_ns"],
        "0"
    );
}

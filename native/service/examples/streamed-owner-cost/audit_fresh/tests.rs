use super::*;

const OWNER: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const KERNEL: &str = "fixture-kernel";

fn receipt() -> Value {
    let windows = (0..COUNT / WINDOW)
        .map(|i| json!({"start_object": i * WINDOW, "attempted": WINDOW, "upload_ns": 10_000, "prepared_ns": 100}))
        .collect::<Vec<_>>();
    let attempts = (0..COUNT)
        .map(
            |i| json!({"object": i, "elapsed_ns": i + 1, "outcome": "acknowledged", "rpc_code": 0}),
        )
        .collect::<Vec<_>>();
    let mut after = [0; 17];
    after[6] = 819_200;
    let before = [0; 17];
    let io: serde_json::Map<_, _> = IO.iter().map(|name| (name.to_string(), json!(0))).collect();
    let tails = json!({"count": COUNT, "p50_ns": 1600, "p99_ns": 3168});
    json!({
        "passed": true, "acknowledged_objects": COUNT, "attempted_objects": COUNT,
        "unattempted_objects": 0, "acknowledged_bytes": BYTES, "segment_after_sync_bytes": BYTES,
        "acknowledged_calls_per_second": COUNT as f64 * 1e9 / 250_000.0,
        "workload": {
            "version": "owner-stream-fresh-v1", "lanes": 4, "objects": COUNT, "object_bytes": OBJECT,
            "capacity_bytes": 1u64 << 30, "logical_bytes": BYTES, "ordered_sha256": OWNER,
            "unique_chunks": 7200, "frame_pattern_bytes": FRAGMENTS, "window_objects": WINDOW,
        },
        "environment": {"owner_sha256": OWNER, "kernel": KERNEL, "arch": "aarch64", "filesystem_type": 0xef53},
        "timing": {
            "windows": windows, "upload_windows_ns": 250_000, "upload_phase_ns": 252_500,
            "preflight_ns": 1, "owner_ready_ns": 1, "client_connect_ns": 1,
            "initial_sync_ns": 1, "post_upload_sync_ns": 1,
            "all_attempts": tails, "acknowledged_attempts": tails,
        },
        "attempts": attempts,
        "owner_during_upload_phase": {"user_ticks": 3, "system_ticks": 2, "proc_io_delta": io},
        "guest_device_through_post_upload_sync": {
            "device": "vda", "major_minor": "253:0", "before": before, "after": after,
            "read_bytes": 0, "write_bytes": BYTES, "flushes_completed": 0, "flush_ms": 0,
        },
        "strict_reopen": {
            "verified_objects": COUNT, "verified_bytes": BYTES, "unchecked_objects": 0,
            "reopen_segment_bytes": BYTES, "error": null, "elapsed_ns": 1000, "failures": [],
        },
    })
}

#[test]
fn complete_receipt_binds_expected_owner_and_kernel() {
    let parsed = parse(&serde_json::to_vec(&receipt()).unwrap()).unwrap();
    validate(&parsed, OWNER, KERNEL).unwrap();
    assert!(validate(&parsed, &"b".repeat(64), KERNEL).is_err());
    assert!(validate(&parsed, OWNER, "unexpected").is_err());
}

#[test]
fn rejects_missing_or_contradictory_success_evidence() {
    let valid = receipt();
    for (pointer, replacement) in [
        ("/attempts/7/object", json!(6)),
        ("/attempts/7/rpc_code", json!(14)),
        ("/attempts/7/elapsed_ns", json!(10_001)),
        ("/timing/acknowledged_attempts/p99_ns", json!(3167)),
        ("/timing/windows/0/start_object", json!(128)),
        ("/timing/upload_phase_ns", json!(250_000)),
        ("/timing/post_upload_sync_ns", Value::Null),
        ("/strict_reopen/unchecked_objects", json!(1)),
        ("/strict_reopen/failures", json!([{"object": 7}])),
        (
            "/guest_device_through_post_upload_sync/flushes_completed",
            json!(1),
        ),
        ("/guest_device_through_post_upload_sync/after/6", json!(0)),
        ("/owner_during_upload_phase/user_ticks", json!(-1)),
    ] {
        let mut row = valid.clone();
        *row.pointer_mut(pointer).unwrap() = replacement;
        assert!(validate(&row, OWNER, KERNEL).is_err(), "{pointer}");
    }
    let mut incomplete = valid;
    incomplete["attempts"].as_array_mut().unwrap().pop();
    assert!(validate(&incomplete, OWNER, KERNEL).is_err());
}

#[test]
fn bounds_json_and_refuses_duplicate_members() {
    assert!(parse(&vec![b' '; LIMIT as usize + 1]).is_err());
    assert!(parse(br#"{} {}"#).is_err());
    assert!(parse(br#"{"nested":{"passed":false,"p\u0061ssed":true}}"#).is_err());
    assert!(parse(br#"{"comment":"escaped \" : string","array":[{"passed":true}]}"#).is_ok());
}

const CANDIDATE_OWNER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const PAIR: &str = "round-1.lanes-4";

fn compare_cost(base: &Value, cand: &Value) -> Result<Value> {
    device_cost::compare(
        PAIR,
        device_cost::Arm {
            row: base,
            digest: "a",
            expected_owner: OWNER,
        },
        device_cost::Arm {
            row: cand,
            digest: "b",
            expected_owner: CANDIDATE_OWNER,
        },
    )
}

fn cost_receipt(mixed: bool) -> Value {
    let mut row = receipt();
    for window in row["timing"]["windows"].as_array_mut().unwrap() {
        window["upload_ns"] = json!(1_000_000);
    }
    row["timing"]["upload_windows_ns"] = json!(25_000_000);
    row["timing"]["upload_phase_ns"] = json!(25_002_500);
    row["acknowledged_calls_per_second"] = json!(128_000.0);
    row["guest_device_through_post_upload_sync"]["after"][4] = json!(3200);
    row["guest_device_through_post_upload_sync"]["after"][9] = json!(37);
    row["guest_device_through_post_upload_sync"]["after"][15] = json!(800);
    row["guest_device_through_post_upload_sync"]["flushes_completed"] = json!(800);
    if mixed {
        row["workload"]["version"] = json!("owner-stream-mixed-v1");
        for (i, attempt) in row["attempts"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .enumerate()
        {
            attempt["rpc_kind"] = json!(if i % 2 == 0 {
                "bytestream"
            } else {
                "batch_update_blobs"
            });
        }
        let kind = |p50, p99| {
            let tails = json!({"count": 1600, "p50_ns": p50, "p99_ns": p99});
            json!({
                "offered": 1600, "attempted": 1600, "acknowledged": 1600, "unattempted": 0,
                "rpc_errors_by_code": {}, "item_errors_by_code": {},
                "invalid_acknowledgements": 0, "client_timeouts": 0,
                "all_attempts": tails, "acknowledged_attempts": tails,
            })
        };
        row["by_rpc"] = json!({
            "bytestream": kind(1599, 3167),
            "batch_update_blobs": kind(1600, 3168),
        });
        row["owner_uploads"] = json!({
            "mixed_upload_flushes_total": 800,
            "mixed_upload_stream_calls_total": 1200,
            "upload_direct_calls_total": 3,
            "upload_failed_flushes_total": 0,
            "upload_flushes_total": 1200,
            "upload_queue_wait_nanoseconds_total": 1,
            "upload_queued_calls_total": 1597,
            "upload_service_nanoseconds_total": 2,
        });
        row["counters_reconciled"] = json!(true);
    }
    row
}

#[test]
fn cache_device_cost_pairs_complete_runs_without_mixing_modes() {
    for mixed in [false, true] {
        let base = cost_receipt(mixed);
        let mut cand = base.clone();
        cand["environment"]["owner_sha256"] = json!(CANDIDATE_OWNER);
        cand["guest_device_through_post_upload_sync"]["after"][4] = json!(1600);
        let report = compare_cost(&base, &cand).unwrap();
        assert_eq!(report["pair_id"], PAIR);
        assert_eq!(
            report["evidence_scope"],
            "numeric_consistency_of_saved_receipts"
        );
        assert_eq!(report["baseline"]["write_completions"], 3200);
        assert_eq!(report["candidate"]["write_completions"], 1600);
        assert_eq!(report["candidate"]["written_bytes"], BYTES);
        assert_eq!(report["candidate"]["flush_completions"], 800);
        assert_eq!(report["candidate"]["busy_ms"], 37);
        assert_eq!(report["candidate"]["p99_ns"], 3168);
        assert_eq!(report["candidate"]["upload_windows_ns"], 25_000_000);
        assert_eq!(report["acknowledged_calls_per_arm"], COUNT);
        let mut other_mode = cost_receipt(!mixed);
        other_mode["environment"]["owner_sha256"] = json!(CANDIDATE_OWNER);
        assert!(
            compare_cost(&base, &other_mode)
                .unwrap_err()
                .to_string()
                .contains("paired workload")
        );
    }
}

#[test]
fn cache_device_cost_rejects_wrong_device_timing_and_rpc_evidence() {
    let base = cost_receipt(true);
    for (pointer, value, expected) in [
        (
            "/environment/kernel",
            json!("different"),
            "paired environments",
        ),
        ("/workload/lanes", json!(8), "paired workload"),
        (
            "/timing/windows/0/upload_ns",
            json!(1_000_001),
            "windows and phase",
        ),
        (
            "/attempts/1/rpc_kind",
            json!("bytestream"),
            "wrong mixed RPC",
        ),
        (
            "/by_rpc/bytestream/all_attempts/p99_ns",
            json!(0),
            "mixed RPC accounting",
        ),
        (
            "/owner_uploads/upload_queued_calls_total",
            json!(1600),
            "inconsistent mixed owner upload counters",
        ),
        (
            "/guest_device_through_post_upload_sync/major_minor",
            json!("253:1"),
            "paired environments",
        ),
        (
            "/guest_device_through_post_upload_sync/after/8",
            json!(1),
            "not drained",
        ),
        (
            "/guest_device_through_post_upload_sync/after/6",
            json!(u64::MAX),
            "overflows",
        ),
        (
            "/guest_device_through_post_upload_sync/before/14",
            json!(1),
            "counter decreased",
        ),
        ("/strict_reopen/verified_bytes", json!(0), "strict reopen"),
    ] {
        let mut bad = base.clone();
        bad["environment"]["owner_sha256"] = json!(CANDIDATE_OWNER);
        *bad.pointer_mut(pointer)
            .unwrap_or_else(|| panic!("{pointer}")) = value;
        let error = compare_cost(&base, &bad).unwrap_err();
        assert!(error.to_string().contains(expected), "{pointer}: {error}");
    }
}

#[test]
fn cache_device_cost_binds_distinct_arms_even_with_different_receipt_hashes() {
    let base = cost_receipt(false);
    let mut cand = base.clone();
    let compare = |pair: &str, observed: &Value, expected: &str| {
        device_cost::compare(
            pair,
            device_cost::Arm {
                row: &base,
                digest: "first",
                expected_owner: OWNER,
            },
            device_cost::Arm {
                row: observed,
                digest: "different",
                expected_owner: expected,
            },
        )
    };
    assert!(
        compare(PAIR, &cand, CANDIDATE_OWNER)
            .unwrap_err()
            .to_string()
            .contains("candidate:")
    );
    assert!(
        compare(PAIR, &cand, OWNER)
            .unwrap_err()
            .to_string()
            .contains("distinct")
    );
    cand["environment"]["owner_sha256"] = json!(CANDIDATE_OWNER);
    assert!(
        compare("", &cand, CANDIDATE_OWNER)
            .unwrap_err()
            .to_string()
            .contains("pair ID")
    );
    assert!(compare(PAIR, &cand, CANDIDATE_OWNER).is_ok());
}

#[test]
fn cache_device_cost_checks_each_sequential_lane_in_a_mixed_window() {
    let base = cost_receipt(true);
    let mut cand = base.clone();
    cand["environment"]["owner_sha256"] = json!(CANDIDATE_OWNER);
    // The second round switches the two methods. Positions 0 and 5
    // share lane zero, even though the total fits four lane budgets.
    for i in [0, 5] {
        cand["attempts"][i]["elapsed_ns"] = json!(600_000);
    }
    for field in ["all_attempts", "acknowledged_attempts"] {
        cand["timing"][field] = json!({"count": COUNT, "p50_ns": 1602, "p99_ns": 3170});
        cand["by_rpc"]["bytestream"][field] =
            json!({"count": COUNT/2, "p50_ns": 1601, "p99_ns": 3169});
        cand["by_rpc"]["batch_update_blobs"][field] =
            json!({"count": COUNT/2, "p50_ns": 1602, "p99_ns": 3170});
    }
    let error = compare_cost(&base, &cand).unwrap_err();
    assert!(
        error.to_string().contains("window lane-time budget"),
        "{error}"
    );
}

#[test]
fn cache_device_cost_requires_physically_possible_group_counts() {
    let base = cost_receipt(true);
    for (direct, queued, groups, streams, attempts) in [
        (1600, 0, 0, 0, 1),
        (0, 1600, 1, 1600, 1200),
        (1599, 1, 1, 1, 1599),
    ] {
        let mut cand = base.clone();
        cand["environment"]["owner_sha256"] = json!(CANDIDATE_OWNER);
        let c = &mut cand["owner_uploads"];
        c["upload_direct_calls_total"] = json!(direct);
        c["upload_queued_calls_total"] = json!(queued);
        c["upload_flushes_total"] = json!(attempts);
        c["mixed_upload_flushes_total"] = json!(groups);
        c["mixed_upload_stream_calls_total"] = json!(streams);
        assert!(compare_cost(&base, &cand).is_err());
    }
}

#[test]
fn cache_device_cost_rejects_impossible_serial_window_with_consistent_tails() {
    let mut base = cost_receipt(false);
    base["workload"]["lanes"] = json!(1);
    let mut cand = base.clone();
    cand["environment"]["owner_sha256"] = json!(CANDIDATE_OWNER);
    for attempt in &mut cand["attempts"].as_array_mut().unwrap()[..WINDOW] {
        attempt["elapsed_ns"] = json!(1_000_000);
    }
    // All 128 calls individually fit. Repair the aggregate percentiles so
    // only the total time for the single sequential lane violates the run.
    let tails = json!({"count": COUNT, "p50_ns": 1728, "p99_ns": 1_000_000});
    cand["timing"]["all_attempts"] = tails.clone();
    cand["timing"]["acknowledged_attempts"] = tails;
    validate(&base, OWNER, KERNEL).unwrap();
    validate(&cand, CANDIDATE_OWNER, KERNEL).unwrap();
    let error = compare_cost(&base, &cand).unwrap_err();
    assert!(
        error.to_string().contains("window lane-time budget"),
        "{error}"
    );
}

#[test]
fn cache_device_cost_rejects_a_truncated_but_self_consistent_ext4_write_delta() {
    let base = cost_receipt(false);
    let mut cand = base.clone();
    cand["environment"]["owner_sha256"] = json!(CANDIDATE_OWNER);
    let block = &mut cand["guest_device_through_post_upload_sync"];
    block["after"][4] = json!(1);
    block["after"][6] = json!(1);
    block["write_bytes"] = json!(512);
    validate(&cand, CANDIDATE_OWNER, KERNEL).unwrap();
    let error = compare_cost(&base, &cand).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("cannot cover the fresh ext4 payload"),
        "{error}"
    );
}

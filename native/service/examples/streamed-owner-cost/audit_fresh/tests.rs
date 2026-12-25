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

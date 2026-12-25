use super::*;

const SIZE: u64 = 134_217_728;
const BLOCK_BEFORE: &str = "FORGE_BLOCK_STAT_BEFORE=vda 54 0 426 3 1 0 8 5 1 8 13 0 0 0 0 1 4";
const BLOCK_AFTER: &str =
    "FORGE_BLOCK_STAT_AFTER=vda 58 3 482 3 380 449 473400 930 0 904 1711 0 0 0 0 221 777";

fn records(service: char, elapsed: u64) -> [Value; 2] {
    let phases: Vec<_> = ["unique_write", "duplicate_write", "range_read", "reopened_full_read", "reopened_replay"]
        .into_iter().enumerate().map(|(i, name)| json!({
            "phase": name, "logical_bytes": if i == 2 { 262_181 } else { SIZE }, "elapsed_ns": elapsed,
            "owner": {
                "segment_before_bytes": if i == 0 { 0 } else { SIZE }, "segment_after_bytes": SIZE,
                "rss_before_kib": 7000, "rss_after_kib": 7100,
                "lifetime_hwm_before_kib": if i == 0 || i == 3 { 8000 } else { 9000 },
                "lifetime_hwm_after_kib": 9000,
                "proc_io_delta": { "rchar": 2 * SIZE, "wchar": SIZE, "syscr": 100, "syscw": 100,
                    "read_bytes": 0, "write_bytes": SIZE, "cancelled_write_bytes": SIZE },
            }
        })).collect();
    [
        json!({
            "type": "workload", "version": "streamed-owner-cost-v1", "seed": "0x4da5f90731cbd924",
            "upload_frame_pattern_bytes": [23557,62453,8197], "service_sha256": service.to_string().repeat(64),
            "restart": "kill_reap_then_require_existing_store", "max_segment_bytes": 268435456,
            "max_blob_bytes": SIZE, "arch": "aarch64", "kernel": "7.3.9-0-virt", "cases": ["128"],
        }),
        json!({"type": "case", "version": "streamed-owner-cost-v1", "result": {
            "case": "128", "object_bytes": SIZE, "object_path": "staged", "filesystem_type": 61267,
            "fixture_hash_ns": 42, "initial_start_ns": 42, "stop_reap_ns": 42, "strict_start_ns": 42,
            "range_offset": 67108833, "range_bytes": 262181,
            "object_sha256": "d416714cb0ab5f679feaa3209e603dc487a38242f1aa77a52a48fdc8f3cea699", "phases": phases,
        }}),
    ]
}

fn log(records: [Value; 2], exit: &str) -> String {
    let [header, case] = records;
    format!("Linux guest\n{header}\n{case}\n{exit}\n")
}

fn parsed(service: char, elapsed: u64) -> Trial {
    report::parse(log(records(service, elapsed), "FORGE_VM_EXIT=0").as_bytes()).unwrap()
}

#[test]
fn preserves_regressions_negative_deltas_null_and_zero() {
    let base = parsed('a', 40);
    let mut other = records('b', 50);
    other[1]["result"]["phases"][0]["owner"]["proc_io_delta"]["rchar"] = json!(SIZE);
    other[1]["result"]["phases"][1]["owner"]["proc_io_delta"] = Value::Null;
    let new = report::parse(log(other, "FORGE_VM_EXIT=0").as_bytes()).unwrap();
    let out = compare(&[base, new]).unwrap();
    let rows = &out["pairs"][0]["deltas"][0]["candidate_minus_baseline"];
    assert_eq!(rows[0]["elapsed_ns"], 10);
    assert_eq!(rows[0]["proc_io_delta"]["rchar"], -(SIZE as i64));
    assert_eq!(rows[0]["proc_io_delta"]["read_bytes"], 0);
    assert!(rows[1]["proc_io_delta"].is_null());
}

#[test]
fn rejects_duplicate_and_unmatched_pairs() {
    assert!(
        compare(&[
            parsed('a', 40),
            parsed('b', 50),
            parsed('a', 40),
            parsed('b', 55)
        ])
        .is_err()
    );
    assert!(compare(&[parsed('a', 40), parsed('a', 50)]).is_err());
    assert!(
        compare(&[
            parsed('a', 40),
            parsed('b', 50),
            parsed('c', 60),
            parsed('b', 70)
        ])
        .is_err()
    );
    let mut records = records('b', 50);
    records[1]["result"]["filesystem_type"] = json!(16914836);
    let new = report::parse(log(records, "FORGE_VM_EXIT=0").as_bytes()).unwrap();
    assert!(compare(&[parsed('a', 40), new]).is_err());
}

#[test]
fn keeps_all_five_pairs_in_input_order() {
    let trials: Vec<_> = (1..=5)
        .flat_map(|i| [parsed('a', i), parsed('b', i + 10)])
        .collect();
    let report = compare(&trials).unwrap();
    let pairs = report["pairs"].as_array().unwrap();
    assert_eq!(pairs.len(), 5);
    for (i, pair) in (1..=5).zip(pairs) {
        assert_eq!(pair["pair"], i);
        assert_eq!(pair["baseline"]["cases"][0]["phases"][0]["elapsed_ns"], i);
        assert_eq!(
            pair["candidate"]["cases"][0]["phases"][0]["elapsed_ns"],
            i + 10
        );
    }
}

#[test]
fn rejects_wrong_fingerprint_missing_retry_and_wrong_ledger() {
    for (pointer, value) in [
        ("/result/object_sha256", json!("0".repeat(64))),
        ("/result/range_offset", json!(32)),
        ("/result/phases/4/phase", json!("duplicate_write")),
        (
            "/result/phases/4/owner/segment_after_bytes",
            json!(SIZE + 1),
        ),
        ("/result/phases/2/logical_bytes", json!(SIZE)),
        ("/result/phases/3/logical_bytes", json!(SIZE - 1)),
        ("/result/phases/3/elapsed_ns", json!(35_000_000_001u64)),
        (
            "/result/phases/2/owner/lifetime_hwm_before_kib",
            json!(8999),
        ),
        ("/result/phases/3/owner/proc_io_delta/rchar", json!(-1)),
    ] {
        let mut rows = records('a', 40);
        *rows[1].pointer_mut(pointer).unwrap() = value;
        assert!(
            report::parse(log(rows, "FORGE_VM_EXIT=0").as_bytes()).is_err(),
            "{pointer}"
        );
    }
    let mut rows = records('a', 40);
    rows[0]["upload_frame_pattern_bytes"][1] = json!(1);
    assert!(report::parse(log(rows, "FORGE_VM_EXIT=0").as_bytes()).is_err());
}

#[test]
fn requires_complete_report_success_and_bounded_input() {
    for exit in [
        "",
        "FORGE_VM_EXIT=1",
        "FORGE_VM_EXIT=0\nFORGE_VM_EXIT=0",
        "FORGE_VM_EXIT=0\n{broken",
    ] {
        assert!(report::parse(log(records('a', 40), exit).as_bytes()).is_err());
    }
    let [header, _] = records('a', 40);
    assert!(report::parse(format!("{header}\nFORGE_VM_EXIT=0\n").as_bytes()).is_err());
    assert!(report::parse(&vec![b'a'; 256 * 1024 + 1][..]).is_err());
    assert!(report::parse(&vec![b'a'; 16 * 1024 + 1][..]).is_err());
}

#[test]
fn keeps_guest_block_accounting_separate_and_validates_source() {
    let [header, case] = records('a', 40);
    let capture = |before: &str, after: &str| {
        format!("{before}\n{header}\n{case}\n{after}\nFORGE_VM_EXIT=0\n")
    };
    let text = capture(BLOCK_BEFORE, BLOCK_AFTER);
    let trial = report::parse(text.as_bytes()).unwrap();
    assert_eq!(
        trial.raw()["guest_block_accounting"]["guest_read_bytes"],
        56 * 512
    );
    assert_eq!(
        trial.raw()["guest_block_accounting"]["guest_write_bytes"],
        473_392 * 512
    );
    let unlabeled = text
        .replace("FORGE_BLOCK_STAT_BEFORE=vda ", "")
        .replace("FORGE_BLOCK_STAT_AFTER=vda ", "");
    let trial = report::parse(unlabeled.as_bytes()).unwrap();
    assert!(trial.raw()["guest_block_accounting"].is_null());
    assert_eq!(
        trial.raw()["unlabeled_guest_rows"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert!(report::parse(capture(BLOCK_BEFORE, "").as_bytes()).is_err());
    for after in [
        BLOCK_AFTER.replace("vda", "vdb"),
        BLOCK_AFTER.replace("482", "425"),
    ] {
        assert!(report::parse(capture(BLOCK_BEFORE, &after).as_bytes()).is_err());
    }
}

#[test]
fn rejects_recycled_case_measurements_with_a_different_service_or_extra_fields() {
    let error = compare(&[parsed('a', 40), parsed('b', 40)]).unwrap_err();
    assert!(
        error.to_string().contains("repeats an earlier report"),
        "{error}"
    );

    let mut copied = records('a', 40);
    copied[0]["note"] = json!("new header metadata");
    copied[1]["result"]["note"] = json!("new case metadata");
    copied[1]["result"]["phases"][0]["owner"]["proc_io_delta"]["note"] = json!(10);
    let recycled = report::parse(log(copied, "FORGE_VM_EXIT=0").as_bytes()).unwrap();
    let error =
        compare(&[parsed('a', 40), parsed('b', 50), recycled, parsed('b', 55)]).unwrap_err();
    assert!(
        error.to_string().contains("repeats an earlier report"),
        "{error}"
    );
}

#[test]
fn equal_elapsed_phases_can_have_distinct_validated_case_measurements() {
    for (field, value) in [
        ("/result/initial_start_ns", 41),
        ("/result/phases/0/owner/rss_after_kib", 7101),
        ("/result/phases/0/owner/proc_io_delta/wchar", SIZE + 1),
    ] {
        let mut records = records('b', 40);
        *records[1].pointer_mut(field).unwrap() = json!(value);
        let different = report::parse(log(records, "FORGE_VM_EXIT=0").as_bytes()).unwrap();
        assert!(compare(&[parsed('a', 40), different]).is_ok(), "{field}");
    }
}

#[test]
fn requires_both_or_neither_device_windows_in_each_pair() {
    let with_window = |service, elapsed| {
        let [header, case] = records(service, elapsed);
        let log = format!("{BLOCK_BEFORE}\n{header}\n{case}\n{BLOCK_AFTER}\nFORGE_VM_EXIT=0\n");
        report::parse(log.as_bytes()).unwrap()
    };
    for trials in [
        [with_window('a', 40), parsed('b', 50)],
        [parsed('a', 40), with_window('b', 50)],
    ] {
        let error = compare(&trials).unwrap_err();
        assert!(error.to_string().contains("block-stat window"), "{error}");
    }

    let comparison = compare(&[
        with_window('a', 40),
        with_window('b', 50),
        parsed('a', 41),
        parsed('b', 51),
    ])
    .unwrap();
    for arm in ["baseline", "candidate"] {
        let first = &comparison["pairs"][0][arm]["guest_block_accounting"];
        assert_eq!(first["guest_write_bytes"], 473_392 * 512);
        assert!(comparison["pairs"][1][arm]["guest_block_accounting"].is_null());
    }
}

#[test]
fn rejects_a_recycled_case_inside_an_otherwise_distinct_full_trial() {
    use std::fmt::Write;
    let full_trial = |service, time, large_time| {
        let [mut header, large] = records(service, large_time);
        header["cases"] = json!(["16", "16+37", "64+37", "128"]);
        let mut log = format!("{header}\n");
        for (name, size, hash) in [
            (
                "16",
                16_777_216,
                "62516d4721593ce40ec2c9d51f2d72113d0a2d99f4afd492824b285cec333b98",
            ),
            (
                "16+37",
                16_777_253,
                "db66761a9e7601ea3f485dfc83166672fe0b35c4e5b177d26bbd28c27932132e",
            ),
            (
                "64+37",
                67_108_901,
                "d3666509dec8fa483edfc3d546735175ceff1951486ed6f06459ff7406d4747e",
            ),
        ] {
            let [_, mut row] = records(service, time);
            let case = &mut row["result"];
            case["case"] = json!(name);
            case["object_bytes"] = json!(size);
            case["object_sha256"] = json!(hash);
            if name == "16" {
                case["object_path"] = json!("buffered");
            }
            case["range_offset"] = json!(size / 2 - 31);
            for (i, phase) in case["phases"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .enumerate()
            {
                if i != 2 {
                    phase["logical_bytes"] = json!(size);
                }
                phase["owner"]["segment_after_bytes"] = json!(size);
                if i != 0 {
                    phase["owner"]["segment_before_bytes"] = json!(size);
                }
            }
            writeln!(log, "{row}").unwrap();
        }
        writeln!(log, "{large}\nFORGE_VM_EXIT=0").unwrap();
        report::parse(log.as_bytes()).unwrap()
    };
    assert!(compare(&[full_trial('a', 40, 100), full_trial('b', 50, 101)]).is_ok());
    let error = compare(&[full_trial('a', 40, 100), full_trial('b', 50, 100)]).unwrap_err();
    assert!(error.to_string().contains("case measurements"), "{error}");
}

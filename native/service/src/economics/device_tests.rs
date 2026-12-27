//! Independent economics report expectations for whole-device Linux counters.

use super::*;

const BEFORE: [u64; 17] = [
    100, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 115, 116,
];

fn input() -> Value {
    json!({
        "schema": "forge-economics-input-v1",
        "window": {"start_unix_seconds": 11, "end_unix_seconds": 13},
        "successful_builds": 3, "failed_attempts": 2,
        "currency": "USD", "spend_micros": {}, "bytes": {}
    })
}

fn row(slot: u64, before: [u64; 17], after: [u64; 17]) -> Value {
    json!({"slot": slot, "before": before, "after": after})
}

fn parse(value: &Value) -> Result<Report, String> {
    let bytes = serde_json::to_vec(value).unwrap();
    read_report(bytes.as_slice())
}

fn refused(value: &Value, case: &str) {
    assert!(parse(value).is_err(), "accepted {case}: {value}");
}

fn exact(numerator: u64, denominator: u64) -> Value {
    json!({"numerator": numerator, "denominator": denominator})
}

#[test]
fn exact_device_deltas_and_ratios_use_one_window_for_all_slots() {
    let mut value = input();
    value["bytes"]["device_written"] = json!(18_432);
    // Both devices have merged I/O, discards and flushes. Only completed
    // reads and writes count as data I/O. The in-flight gauge moves both ways.
    value["device_io"] = json!([
        row(
            23,
            BEFORE,
            [
                102, 112, 105, 108, 108, 112, 119, 124, 117, 609, 1011, 128, 135, 142, 145, 116,
                153
            ]
        ),
        row(
            0,
            BEFORE,
            [
                105, 114, 113, 120, 111, 124, 129, 136, 1, 2610, 3311, 142, 149, 154, 157, 118, 163
            ]
        ),
    ]);
    let report = parse(&value).unwrap();
    assert_eq!(
        report.json()["device_io"],
        json!({
            "devices": [
                {
                    "slot": 0, "reads": 5, "writes": 7, "flushes": 3,
                    "read_bytes": 5632, "write_bytes": 11776,
                    "read_ms": 17, "write_ms": 29, "busy_ms": 2501, "weighted_ms": 3201,
                    "data_iops": exact(12, 2), "read_iops": exact(5, 2), "write_iops": exact(7, 2),
                    "reads_per_success": exact(5, 3), "writes_per_success": exact(7, 3),
                    "flushes_per_success": exact(3, 3),
                    "read_await_ms": exact(17, 5), "write_await_ms": exact(29, 7),
                    "mean_in_flight": exact(3201, 2000), "busy_fraction": exact(2501, 2000)
                },
                {
                    "slot": 23, "reads": 2, "writes": 4, "flushes": 1,
                    "read_bytes": 1536, "write_bytes": 6656,
                    "read_ms": 5, "write_ms": 17, "busy_ms": 500, "weighted_ms": 901,
                    "data_iops": exact(6, 2), "read_iops": exact(2, 2), "write_iops": exact(4, 2),
                    "reads_per_success": exact(2, 3), "writes_per_success": exact(4, 3),
                    "flushes_per_success": exact(1, 3),
                    "read_await_ms": exact(5, 2), "write_await_ms": exact(17, 4),
                    "mean_in_flight": exact(901, 2000), "busy_fraction": exact(500, 2000)
                }
            ],
            "total": {
                "reads": 7, "writes": 11, "flushes": 4,
                "read_bytes": 7168, "write_bytes": 18432,
                "read_ms": 22, "write_ms": 46, "busy_ms": 3001, "weighted_ms": 4102,
                "data_iops": exact(18, 2), "read_iops": exact(7, 2), "write_iops": exact(11, 2),
                "reads_per_success": exact(7, 3), "writes_per_success": exact(11, 3),
                "flushes_per_success": exact(4, 3),
                "read_await_ms": exact(22, 7), "write_await_ms": exact(46, 11),
                "mean_in_flight": exact(4102, 2000)
            }
        })
    );
    assert_eq!(report.json()["bytes"]["device_written"], 18_432);
    let mut text = Vec::new();
    let mut html = Vec::new();
    report.write_text(&mut text).unwrap();
    super::html::write_report(&mut html, &report, None).unwrap();
    for output in [text, html] {
        let output = String::from_utf8(output).unwrap();
        for name in [
            "Device I/O",
            "Writes per success",
            "Data IOPS",
            "Busy time exceeds",
        ] {
            assert!(output.contains(name), "missing {name}");
        }
    }

    // Per-device bytes and logical payload are different quantities. The
    // supplied figure must reconcile with the sum of physical write bytes.
    for incorrect in [11_776, 18_431, 18_433] {
        value["bytes"]["device_written"] = json!(incorrect);
        refused(&value, "mismatched supplied device bytes");
    }
    value["bytes"]["device_written"] = Value::Null;
    assert_eq!(
        parse(&value).unwrap().json()["device_io"]["total"]["write_bytes"],
        18_432
    );
}

#[test]
fn a_whole_busy_window_or_parallel_io_alone_does_not_trigger_a_warning() {
    let mut value = input();
    let mut after = BEFORE;
    after[9] += 2000;
    after[10] += 5000;
    value["device_io"] = json!([row(1, BEFORE, after)]);
    let report = parse(&value).unwrap();
    let mut text = Vec::new();
    let mut html = Vec::new();
    report.write_text(&mut text).unwrap();
    super::html::write_report(&mut html, &report, None).unwrap();
    for output in [text, html] {
        assert!(
            !String::from_utf8(output)
                .unwrap()
                .contains("Busy time exceeds")
        );
    }
}

#[test]
fn absent_null_and_idle_device_windows_are_distinct() {
    let mut value = input();
    let original = parse(&value).unwrap().json();
    assert!(original.get("device_io").is_none());
    value["device_io"] = Value::Null;
    assert_eq!(parse(&value).unwrap().json(), original);

    value["successful_builds"] = json!(0);
    value["device_io"] = json!([row(3, BEFORE, BEFORE)]);
    let report = parse(&value).unwrap().json();
    for counts in [
        &report["device_io"]["devices"][0],
        &report["device_io"]["total"],
    ] {
        for name in [
            "reads_per_success",
            "writes_per_success",
            "flushes_per_success",
            "read_await_ms",
            "write_await_ms",
        ] {
            assert_eq!(counts.get(name), Some(&Value::Null), "{name}");
        }
        for name in ["data_iops", "read_iops", "write_iops"] {
            assert_eq!(counts[name], exact(0, 2), "{name}");
        }
        assert_eq!(counts["mean_in_flight"], exact(0, 2000));
    }
    assert_eq!(
        report["device_io"]["devices"][0]["busy_fraction"],
        exact(0, 2000)
    );
    assert!(report["device_io"]["total"].get("busy_fraction").is_none());
}

#[test]
fn device_rows_require_exact_shape_and_unique_bounded_slots() {
    let mut value = input();
    let full = (0..24)
        .rev()
        .map(|slot| row(slot, BEFORE, BEFORE))
        .collect::<Vec<_>>();
    value["device_io"] = json!(full);
    let output = parse(&value).unwrap().json();
    let rows = output["device_io"]["devices"].as_array().unwrap();
    assert_eq!(rows.len(), 24);
    for (slot, row) in rows.iter().enumerate() {
        assert_eq!(row["slot"], slot as u64);
    }

    let valid = row(0, BEFORE, BEFORE);
    for invalid in [
        json!([]),
        json!(vec![valid.clone(); 25]),
        json!({}),
        json!(true),
        json!([Value::Null]),
        json!([valid.clone(), valid.clone()]),
        json!([row(24, BEFORE, BEFORE)]),
    ] {
        value["device_io"] = invalid;
        refused(&value, "invalid device list");
    }
    for field in ["slot", "before", "after"] {
        let mut invalid = valid.clone();
        invalid.as_object_mut().unwrap().remove(field);
        value["device_io"] = json!([invalid]);
        refused(&value, field);
    }
    let mut invalid = valid.clone();
    invalid["extra"] = json!(0);
    value["device_io"] = json!([invalid]);
    refused(&value, "unknown device row field");

    value["device_io"] = json!([valid]);
    for token in ["null", "-1", "0.0", "\"0\""] {
        let invalid: Value = serde_json::from_str(token).unwrap();
        let mut candidate = value.clone();
        candidate["device_io"][0]["slot"] = invalid;
        refused(&candidate, "malformed slot");
    }
    for field in ["before", "after"] {
        for len in [0, 16, 18] {
            let mut candidate = value.clone();
            candidate["device_io"][0][field] = json!(vec![0; len]);
            refused(&candidate, "wrong stat width");
        }
        for invalid in [Value::Null, json!(-1), json!(1.5), json!("1"), json!(true)] {
            let mut candidate = value.clone();
            candidate["device_io"][0][field][8] = invalid;
            refused(&candidate, "malformed in-flight gauge");
        }
    }

    let text = value.to_string();
    for (single, duplicate) in [
        ("\"slot\":0", "\"slot\":0,\"slot\":0"),
        ("\"before\":[", "\"before\":null,\"before\":["),
        ("\"after\":[", "\"after\":null,\"after\":["),
        ("\"device_io\":[", "\"device_io\":null,\"device_io\":["),
        ("\"slot\":0", "\"slot\":18446744073709551616"),
    ] {
        let malformed = text.replacen(single, duplicate, 1);
        assert_ne!(malformed, text);
        assert!(read_report(malformed.as_bytes()).is_err(), "{duplicate}");
    }
}

#[test]
fn every_cumulative_counter_refuses_a_decrease() {
    let mut value = input();
    for index in 0..BEFORE.len() {
        let mut after = BEFORE;
        after[index] -= 1;
        value["device_io"] = json!([row(0, BEFORE, after)]);
        let result = parse(&value);
        if index == 8 {
            let report = result.unwrap().json();
            assert_eq!(
                report["device_io"]["total"]["mean_in_flight"],
                exact(0, 2000)
            );
        } else {
            assert!(result.is_err(), "accepted reset at stat index {index}");
        }
    }
}

#[test]
fn device_arithmetic_and_report_size_have_checked_bounds() {
    let mut value = input();
    for index in [2, 6] {
        let mut after = [0; 17];
        after[index] = u64::MAX / 512;
        let one = row(0, [0; 17], after);
        value["device_io"] = json!([one.clone()]);
        assert!(parse(&value).is_ok(), "largest convertible sector delta");

        value["device_io"] = json!([one, row(1, [0; 17], after)]);
        refused(&value, "aggregate sector bytes overflow");

        after[index] += 1;
        value["device_io"] = json!([row(0, [0; 17], after)]);
        refused(&value, "single device sector bytes overflow");
    }
    for index in [0, 3, 4, 7, 9, 10, 15] {
        let mut max = [0; 17];
        max[index] = u64::MAX;
        let mut extra = [0; 17];
        extra[index] = 1;
        value["device_io"] = json!([row(0, [0; 17], max), row(1, [0; 17], extra)]);
        refused(&value, "aggregate raw delta overflow");
    }
    let mut reads = [0; 17];
    let mut writes = [0; 17];
    reads[0] = u64::MAX;
    writes[4] = 1;
    value["device_io"] = json!([row(0, [0; 17], reads), row(1, [0; 17], writes)]);
    refused(&value, "aggregate data IOPS numerator overflow");
    reads[4] = 1;
    value["device_io"] = json!([row(0, [0; 17], reads)]);
    refused(&value, "single device data IOPS numerator overflow");

    value["device_io"] = json!([row(0, BEFORE, BEFORE)]);
    value["window"] = json!({"start_unix_seconds": 0, "end_unix_seconds": u64::MAX / 1000});
    assert!(parse(&value).is_ok(), "largest convertible duration");
    value["window"]["end_unix_seconds"] = json!(u64::MAX / 1000 + 1);
    refused(&value, "duration overflows milliseconds");
    value["window"]["end_unix_seconds"] = json!(0);
    refused(&value, "zero report duration");

    value["window"]["end_unix_seconds"] = json!(2);
    let mut data = serde_json::to_vec(&value).unwrap();
    const LIMIT: usize = 16 * 1024;
    assert!(data.len() < LIMIT);
    data.resize(LIMIT, b' ');
    assert!(read_report(data.as_slice()).is_ok());
    data.push(b' ');
    assert!(read_report(data.as_slice()).is_err());
}

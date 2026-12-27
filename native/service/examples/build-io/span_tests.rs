use super::{parse::parse, report::report};
use serde_json::Value;
use std::fmt::Write as _;

const PHASES: [&str; 12] = [
    "warmup",
    "warm-hit",
    "published",
    "outage-hit",
    "during",
    "during-hit",
    "spare-warm",
    "spare-fresh",
    "spare-during",
    "cold-hit",
    "cold-during",
    "cold-large",
];
const COUNT_FIELDS: [&str; 10] = [
    "reads",
    "writes",
    "flushes",
    "read_bytes",
    "write_bytes",
    "read_ms",
    "write_ms",
    "busy_ms",
    "weighted_ms",
    "device_ms",
];

// Raw Linux stat deltas. The gauge is populated separately. Keep discard
// activity distinct from flushes and data I/O in both kinds of interval.
const WINDOW: [u64; 17] = [1, 0, 3, 4, 2, 0, 5, 6, 0, 10, 12, 1, 0, 2, 0, 1, 0];
const GAPS: [[u64; 17]; 5] = [
    [0, 0, 0, 0, 9, 0, 10, 27, 0, 18, 40, 1, 0, 3, 0, 3, 0],
    [1, 0, 2, 3, 0, 0, 0, 0, 0, 5, 15, 2, 0, 4, 0, 2, 0],
    [0, 0, 0, 0, 3, 0, 4, 9, 0, 10, 20, 3, 0, 5, 0, 5, 0],
    [0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 6, 4, 0, 6, 0, 4, 0],
    [0; 17],
];

fn fixture(gap: impl Fn(usize, usize) -> [u64; 17]) -> String {
    let mut text = String::new();
    let mut counters = [[100; 17]; 5];
    for (i, phase) in PHASES.into_iter().enumerate() {
        // The first after/before pair shares a clock tick. The remaining
        // gaps last 20 ms. Slot 2 is gone before those gaps begin.
        let begin_ms = 1000 + i * 100 + i.saturating_sub(1) * 20;
        for (after, edge) in [(false, "before"), (true, "after")] {
            let ms = begin_ms + if after { 100 } else { 0 };
            for (slot, counters) in counters.iter_mut().enumerate() {
                if slot == 2 && i >= 2 {
                    continue;
                }
                let delta = if after {
                    WINDOW
                } else if i == 0 {
                    [0; 17]
                } else {
                    gap(i, slot)
                };
                write!(
                    text,
                    "{phase} {edge} {slot} 252:{} {}.{:02}",
                    slot * 16,
                    ms / 1000,
                    ms % 1000 / 10
                )
                .unwrap();
                for (index, (counter, step)) in counters.iter_mut().zip(delta).enumerate() {
                    if index == 8 {
                        *counter = if after { 1 } else { 3 };
                    } else {
                        *counter += step;
                    }
                    write!(text, " {counter}").unwrap();
                }
                text.push('\n');
            }
        }
    }
    text.push_str("FORGE_DISPOSABLE_OWNER_PASS generation=2 builds=12 hits=9 repairs=0\n");
    text
}

fn assert_span(builds: &Value, between: &Value, observed: &Value, expected_gap: [u64; 10]) {
    for (field, expected_gap) in COUNT_FIELDS.into_iter().zip(expected_gap) {
        assert_eq!(between[field].as_u64(), Some(expected_gap), "gap {field}");
        let build_count = builds[field]
            .as_u64()
            .unwrap_or_else(|| panic!("missing in-build {field}"));
        assert_eq!(
            observed[field].as_u64(),
            Some(build_count + expected_gap),
            "observed {field}"
        );
    }
}

fn assert_ratio(value: &Value, field: &str, expected: f64) {
    let actual = value[field]
        .as_f64()
        .unwrap_or_else(|| panic!("expected numeric {field}: {value}"));
    assert!(
        (actual - expected).abs() < 1e-12,
        "{field}: {actual} != {expected}"
    );
}

#[test]
fn observed_span_accounts_for_all_gaps_without_crossing_devices() {
    let input = fixture(|_, slot| GAPS[slot]);
    let windows = parse(input.as_bytes()).expect("complete device evidence");
    assert_eq!(windows.len(), 50);
    let report = report(&windows).unwrap();
    let observed = &report["observed"];
    let between = &report["between"];

    // Only one owner has a gap with reads and only the withdrawn owner
    // has a gap with writes. The stable device has its own write stream.
    assert_span(
        &report["owners"],
        &between["owners"],
        &observed["owners"],
        [11, 3, 71, 11_264, 2048, 33, 9, 87, 251, 600],
    );
    assert_span(
        &report["stable"],
        &between["stable"],
        &observed["stable"],
        [0, 99, 33, 0, 56_320, 0, 297, 198, 440, 200],
    );
    assert_ratio(&between["owners"], "data_ops_per_build", 14.0 / 12.0);
    assert_ratio(&between["owners"], "busy_fraction", 87.0 / 600.0);
    assert_ratio(&between["owners"], "mean_in_flight", 251.0 / 600.0);
    assert_ratio(&observed["owners"], "data_ops_per_build", 128.0 / 12.0);
    assert_ratio(&observed["owners"], "mean_in_flight", 707.0 / 4400.0);
    assert_ratio(&between["stable"], "data_ops_per_build", 99.0 / 12.0);

    let slots = report["slots"].as_array().unwrap();
    assert_eq!(slots.len(), 5);
    for (slot, (row, expected_gap)) in slots
        .iter()
        .zip([
            [0, 99, 33, 0, 56_320, 0, 297, 198, 440, 200],
            [11, 0, 22, 11_264, 0, 33, 0, 55, 165, 200],
            [0, 3, 5, 0, 2048, 0, 9, 10, 20, 0],
            [0, 0, 44, 0, 0, 0, 0, 22, 66, 200],
            [0, 0, 0, 0, 0, 0, 0, 0, 0, 200],
        ])
        .enumerate()
    {
        assert_eq!(row["slot"].as_u64(), Some(slot as u64));
        assert_span(row, &row["between"], &row["observed"], expected_gap);
    }

    let withdrawn = &slots[2];
    assert_eq!(withdrawn["builds"], 2);
    assert_eq!(withdrawn["observed"]["device_ms"], 200);
    assert_ratio(&withdrawn["observed"], "data_ops_per_build", 4.5);
    assert_ratio(&withdrawn["between"], "data_ops_per_build", 1.5);
    assert_eq!(
        withdrawn["between"].get("busy_fraction"),
        Some(&Value::Null)
    );
    assert_eq!(
        withdrawn["between"].get("mean_in_flight"),
        Some(&Value::Null)
    );
    assert_ratio(&withdrawn["between"], "mean_write_ms", 3.0);

    let flush_only = &slots[3]["between"];
    assert_ratio(flush_only, "data_ops_per_build", 0.0);
    assert_ratio(flush_only, "busy_fraction", 0.11);
    assert_eq!(flush_only.get("mean_read_ms"), Some(&Value::Null));
    assert_eq!(flush_only.get("mean_write_ms"), Some(&Value::Null));
}

#[test]
fn rejects_overflow_in_gaps_with_small_build_deltas() {
    for (field, gaps, delta, description) in [
        (2, &[(1, 2)][..], 1 << 55, "gap sector conversion"),
        (
            15,
            &[(2, 1), (3, 4)][..],
            1 << 63,
            "sum of owner gap flushes",
        ),
    ] {
        let input = fixture(|phase, slot| {
            let mut counters = [0; 17];
            if gaps.contains(&(phase, slot)) {
                counters[field] = delta;
            }
            counters
        });
        let windows = parse(input.as_bytes()).expect("gap counters remain valid u64 samples");
        assert!(windows.iter().all(|window| {
            window
                .before
                .iter()
                .zip(window.after)
                .enumerate()
                .all(|(field, (&before, after))| field == 8 || after - before == WINDOW[field])
        }));
        assert!(
            report(&windows).is_err(),
            "accepted overflow in {description}"
        );
    }
}

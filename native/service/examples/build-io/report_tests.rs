use super::{parse::parse, report::report};
use serde_json::Value;
use std::fmt::Write as _;

const BUILDS: [&str; 12] = [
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

// Linux block stat field order. Include unrelated completions and a falling
// in-flight gauge so counting more than reads, writes or flushes is visible.
const DELTAS: [[u64; 17]; 5] = [
    [0, 0, 0, 0, 20, 9, 40, 100, 0, 200, 600, 8, 7, 6, 5, 7, 21],
    [4, 9, 8, 12, 1, 8, 6, 10, 0, 100, 140, 7, 6, 5, 4, 2, 20],
    [5, 8, 10, 25, 6, 7, 12, 24, 0, 150, 180, 6, 5, 4, 3, 3, 19],
    [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 5, 4, 3, 2, 0, 0],
    [1, 0, 3, 9, 0, 0, 0, 0, 0, 50, 100, 4, 3, 2, 1, 1, 17],
];

fn transcript(delta: impl Fn(usize, usize) -> [u64; 17]) -> String {
    let mut text = String::new();
    let mut counters = [[100; 17]; 5];
    for (i, phase) in BUILDS.into_iter().enumerate() {
        for (after, edge) in [(false, "before"), (true, "after")] {
            for (slot, counters) in counters.iter_mut().enumerate() {
                if i >= 2 && slot == 2 {
                    continue;
                }
                let begin_ms = 1000 + i * 1000 + slot * 10;
                let ms = begin_ms + if after { 400 + slot * 100 } else { 0 };
                write!(
                    text,
                    "{phase} {edge} {slot} 252:{} {}.{:02}",
                    slot * 16,
                    ms / 1000,
                    ms % 1000 / 10
                )
                .unwrap();
                let increment = if after { delta(i, slot) } else { [13; 17] };
                for (field, (counter, increment)) in counters.iter_mut().zip(increment).enumerate()
                {
                    *counter = if field == 8 {
                        if after { 0 } else { 3 }
                    } else {
                        *counter + increment
                    };
                    write!(text, " {counter}").unwrap();
                }
                text.push('\n');
            }
        }
    }
    text.push_str("FORGE_DISPOSABLE_OWNER_PASS generation=2 builds=12 hits=9 repairs=0\n");
    text
}

fn assert_counts(value: &Value, expected: [u64; 10]) {
    let fields = [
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
    for (field, expected) in fields.into_iter().zip(expected) {
        assert_eq!(value[field].as_u64(), Some(expected), "{field}: {value}");
    }
}

fn assert_ratios(value: &Value, expected: [Option<f64>; 5]) {
    let fields = [
        "data_ops_per_build",
        "busy_fraction",
        "mean_in_flight",
        "mean_read_ms",
        "mean_write_ms",
    ];
    for (field, expected) in fields.into_iter().zip(expected) {
        let actual = value
            .get(field)
            .unwrap_or_else(|| panic!("missing {field}"));
        if let Some(expected) = expected {
            let actual = actual
                .as_f64()
                .unwrap_or_else(|| panic!("{field}: {actual}"));
            assert!(
                (actual - expected).abs() < 1e-12,
                "{field}: {actual} != {expected}"
            );
        } else {
            assert!(actual.is_null(), "{field}: {actual}");
        }
    }
}

#[test]
fn separates_devices_and_normalizes_by_elapsed_device_time() {
    let input = transcript(|_, slot| DELTAS[slot]);
    assert_eq!(input.lines().count(), 101);
    let windows = parse(input.as_bytes()).unwrap();
    assert_eq!(windows.len(), 50);
    let value = report(&windows).unwrap();
    assert_eq!(value["schema"], "forge-build-io-v1");
    assert_eq!(value["successful_builds"], 12);

    let owners = &value["owners"];
    assert_counts(
        owners,
        [70, 24, 42, 77_824, 49_152, 302, 168, 2100, 3240, 25200],
    );
    assert_ratios(
        owners,
        [
            Some(94.0 / 12.0),
            Some(2100.0 / 25200.0),
            Some(3240.0 / 25200.0),
            Some(302.0 / 70.0),
            Some(7.0),
        ],
    );
    let stable = &value["stable"];
    assert_counts(stable, [0, 240, 84, 0, 245_760, 0, 1200, 2400, 7200, 4800]);
    assert_ratios(stable, [Some(20.0), Some(0.5), Some(1.5), None, Some(5.0)]);

    let slots = value["slots"].as_array().unwrap();
    assert_eq!(slots.len(), 5);
    for (i, (row, builds)) in slots.iter().zip([12, 12, 2, 12, 12]).enumerate() {
        assert_eq!(row["slot"].as_u64(), Some(i as u64));
        assert_eq!(
            row["device"].as_str(),
            Some(format!("252:{}", i * 16).as_str())
        );
        assert_eq!(row["builds"].as_u64(), Some(builds));
    }
    assert_counts(
        &slots[2],
        [10, 12, 6, 10_240, 12_288, 50, 48, 300, 360, 1200],
    );
    assert_ratios(
        &slots[2],
        [Some(11.0), Some(0.25), Some(0.3), Some(5.0), Some(4.0)],
    );
    assert_counts(&slots[3], [0, 0, 0, 0, 0, 0, 0, 0, 0, 8400]);
    assert_ratios(&slots[3], [Some(0.0), Some(0.0), Some(0.0), None, None]);

    let phases = value["phases"].as_array().unwrap();
    assert_eq!(phases.len(), 12);
    for (i, (phase, name)) in phases.iter().zip(BUILDS).enumerate() {
        assert_eq!(phase["phase"], name);
        assert_counts(
            &phase["stable"],
            [0, 20, 7, 0, 20_480, 0, 100, 200, 600, 400],
        );
        let owners = &phase["owners"];
        if i < 2 {
            assert_counts(owners, [10, 7, 6, 10_752, 9216, 46, 34, 300, 420, 2600]);
        } else {
            assert_counts(owners, [5, 1, 3, 5632, 3072, 21, 10, 150, 240, 2000]);
            assert_ratios(
                owners,
                [Some(6.0), Some(0.075), Some(0.12), Some(4.2), Some(10.0)],
            );
        }
    }
}

#[test]
fn refuses_overflow_from_legal_device_samples() {
    // Different phases and slots in the second case keep every partial
    // aggregate representable until their write counts are combined.
    for (field, windows, value, description) in [
        (2, &[(0, 1)][..], 1 << 55, "sector conversion"),
        (4, &[(0, 1), (1, 4)][..], 1 << 63, "aggregate writes"),
    ] {
        let input = transcript(|phase, slot| {
            let mut delta = DELTAS[slot];
            if windows.contains(&(phase, slot)) {
                delta[field] = value;
            }
            delta
        });
        let windows = parse(input.as_bytes()).expect("each input counter is a legal u64");
        assert!(report(&windows).is_err(), "accepted {description} overflow");
    }
}

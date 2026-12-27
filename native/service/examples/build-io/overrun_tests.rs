use super::{Window, report::report};
use serde_json::Value;

fn window(
    phase: &'static str,
    slot: u8,
    begin_ms: u64,
    end_ms: u64,
    before_busy_ms: u64,
    after_busy_ms: u64,
) -> Window {
    let mut before = [0; 17];
    let mut after = [0; 17];
    before[9] = before_busy_ms;
    after[9] = after_busy_ms;
    Window {
        phase,
        slot,
        device: format!("252:{}", u16::from(slot) * 16),
        begin_ms,
        end_ms,
        before,
        after,
    }
}

fn overrun_count(value: &Value) -> u64 {
    value["busy_overruns"]
        .as_u64()
        .unwrap_or_else(|| panic!("missing integer busy_overruns: {value}"))
}

#[test]
fn counts_busy_overruns_per_interval_including_gap_but_not_zero_duration() {
    let mut windows: Vec<_> = (0..5)
        .map(|slot| {
            let busy = if slot == 0 {
                100
            } else if slot == 1 {
                101
            } else {
                0
            };
            window("warmup", slot, 100, 200, 0, busy)
        })
        .collect();
    // Slot 0 has 5,892 busy milliseconds in the 3,620 ms gap between
    // measured windows, while each adjacent positive-duration window is
    // exactly at or below its duration.
    windows.push(window("warm-hit", 0, 3_820, 3_920, 5_992, 6_092));
    // Slot 2 sits exactly at the boundary in its gap as well as in-window.
    windows.push(window("warm-hit", 2, 3_820, 3_920, 3_620, 3_720));
    // One busy millisecond at a zero-duration gap must not count as an
    // overrun. The long quiet window keeps the observed aggregate below 1.
    windows.push(window("published", 0, 3_920, 13_920, 6_093, 6_093));

    let result = report(&windows).expect("valid synthetic windows");
    assert_eq!(overrun_count(&result["owners"]), 1);
    // The stable device crosses the limit only between builds.
    assert_eq!(overrun_count(&result["stable"]), 0);
    assert_eq!(overrun_count(&result["between"]["owners"]), 0);
    assert_eq!(overrun_count(&result["between"]["stable"]), 1);
    assert_eq!(overrun_count(&result["observed"]["owners"]), 1);
    assert_eq!(overrun_count(&result["observed"]["stable"]), 1);

    let slots = result["slots"].as_array().expect("slot rows");
    assert_eq!(overrun_count(&slots[0]), 0);
    assert_eq!(overrun_count(&slots[0]["between"]), 1);
    assert_eq!(overrun_count(&slots[0]["observed"]), 1);
    assert_eq!(overrun_count(&slots[1]), 1);
    assert_eq!(overrun_count(&slots[1]["between"]), 0);
    assert_eq!(overrun_count(&slots[1]["observed"]), 1);
    assert_eq!(overrun_count(&slots[2]), 0);
    assert_eq!(overrun_count(&slots[2]["between"]), 0);
    assert_eq!(overrun_count(&slots[2]["observed"]), 0);
    for slot in &slots[3..] {
        assert_eq!(overrun_count(slot), 0);
        assert_eq!(overrun_count(&slot["between"]), 0);
        assert_eq!(overrun_count(&slot["observed"]), 0);
    }

    let phases = result["phases"].as_array().expect("phase rows");
    for phase in phases {
        assert!(phase["owners"]["busy_overruns"].as_u64().is_some());
        assert!(phase["stable"]["busy_overruns"].as_u64().is_some());
    }

    assert!(result["owners"]["busy_fraction"].as_f64().unwrap() <= 1.0);
    assert!(result["stable"]["busy_fraction"].as_f64().unwrap() < 1.0);
    assert_eq!(result["between"]["stable"]["busy_ms"], 5_893);
    assert_eq!(result["between"]["stable"]["device_ms"], 3_620);
    assert!(
        result["between"]["stable"]["busy_fraction"]
            .as_f64()
            .unwrap()
            > 1.0
    );
}

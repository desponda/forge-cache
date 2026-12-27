use super::{PHASES, parse::parse};
use std::fmt::Write as _;

// All before samples are in slot order. Capture the after boundary in
// reverse order, with a distinct capture time for every device sample.
fn skewed_capture(zero_slot_window: bool) -> String {
    let mut text = String::new();
    for (index, phase) in PHASES.iter().enumerate() {
        let slots: &[u8] = if index < 2 {
            &[0, 1, 2, 3, 4]
        } else {
            &[0, 1, 3, 4]
        };
        let start = 100 + 20 * index;
        for (offset, &slot) in slots.iter().enumerate() {
            sample(
                &mut text,
                phase,
                "before",
                slot,
                start + offset,
                index as u64,
            );
        }
        for (offset, &slot) in slots.iter().rev().enumerate() {
            let timestamp = if zero_slot_window && *phase == "published" && offset == 0 {
                // Slot 4 is last before and first after. Only its own
                // elapsed time is zero, while the phase has elapsed time.
                start + slots.len() - 1
            } else {
                start + slots.len() + offset
            };
            sample(&mut text, phase, "after", slot, timestamp, index as u64 + 1);
        }
    }
    text.push_str("FORGE_DISPOSABLE_OWNER_PASS generation=2 builds=12 hits=9 repairs=0\n");
    text
}

fn sample(text: &mut String, phase: &str, edge: &str, slot: u8, centis: usize, delta: u64) {
    write!(
        text,
        "{phase} {edge} {slot} 252:{slot} {}.{:02}",
        centis / 100,
        centis % 100,
    )
    .unwrap();
    for field in 0..17 {
        write!(text, " {}", u64::from(slot) * 100 + field + delta).unwrap();
    }
    text.push('\n');
}

#[test]
fn matches_each_device_across_skewed_and_reordered_boundaries() {
    let windows =
        parse(skewed_capture(false).as_bytes()).expect("complete capture with sample skew");
    let owner_one = windows
        .iter()
        .find(|window| window.phase == "published" && window.slot == 1)
        .expect("surviving owner window");
    assert_eq!(owner_one.device, "252:1");
    assert_eq!((owner_one.begin_ms, owner_one.end_ms), (1410, 1460));
    assert_eq!((owner_one.before[0], owner_one.after[0]), (102, 103));
    let spare = windows
        .iter()
        .find(|window| window.phase == "published" && window.slot == 4)
        .expect("spare window");
    assert_eq!(spare.device, "252:4");
    assert_eq!((spare.begin_ms, spare.end_ms), (1430, 1440));
    assert_eq!((spare.before[0], spare.after[0]), (402, 403));
}

#[test]
fn rejects_one_zero_duration_device_in_a_complete_nonzero_phase() {
    assert!(
        parse(skewed_capture(true).as_bytes())
            .unwrap_err()
            .contains("published slot 4: window must have positive elapsed time"),
        "a phase-wide interval masked slot 4's zero-duration window"
    );
}

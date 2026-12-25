use super::{Key, PAGE_TIMEOUT, page_prefix};
use std::time::Duration;

type Row = (Key, u64, [Option<bool>; 3]);

const MIB: u64 = 1 << 20;
const MAX_ROW: u64 = 16 * MIB;
const PAGE_BYTES: u64 = 32 * MIB;
const SURVIVORS: [Option<bool>; 3] = [Some(true), Some(true), None];

fn row(id: u8, bytes: u64) -> Row {
    ([id; 32], bytes, SURVIVORS)
}

fn worst_case_pace(rows: &[Row]) -> Duration {
    // Charge seven payload lengths at 32 MiB/s plus 1 ms for every row.
    let micros = rows
        .iter()
        .map(|(_, size, _)| (7 * size * 1_000_000).div_ceil(PAGE_BYTES) + 1_000)
        .sum();
    Duration::from_micros(micros)
}

#[test]
fn eight_maximum_rows_fit_in_four_paced_prefixes() {
    let mut rows = std::array::from_fn::<_, 8, _>(|i| row(i as u8 + 1, MAX_ROW));
    // Presence at verification time can differ from inventory evidence.
    // Fully present and single-survivor rows consume the same byte budget.
    rows[1].2 = [Some(true), Some(true), Some(true)];
    rows[2].2 = [Some(false), Some(true), None];
    assert_eq!(worst_case_pace(&rows), Duration::from_millis(28_008));

    let mut unprocessed = rows.as_slice();
    for _ in 0..4 {
        let end = page_prefix(unprocessed, |_| true);
        assert_eq!(end, 2);
        let (page, rest) = unprocessed.split_at(end);
        assert_eq!(
            page.iter().map(|(_, size, _)| size).sum::<u64>(),
            PAGE_BYTES
        );
        let pace = worst_case_pace(page);
        assert_eq!(pace, Duration::from_millis(7_002));
        assert!(pace < PAGE_TIMEOUT);
        unprocessed = rest;
    }
    assert!(unprocessed.is_empty());
    assert_eq!(page_prefix(unprocessed, |_| true), 0);

    // More included rows can still fit if they are smaller.
    let smaller = std::array::from_fn::<_, 8, _>(|i| row(i as u8 + 1, 4 * MIB));
    assert_eq!(page_prefix(&smaller, |_| true), smaller.len());
    assert_eq!(worst_case_pace(&smaller), Duration::from_millis(7_008));
    assert!(worst_case_pace(&smaller) < PAGE_TIMEOUT);
}

#[test]
fn cursor_advances_through_historical_rows_without_skipping_a_charged_row() {
    let rows = [
        row(1, MAX_ROW), // Historical at the start.
        row(2, MAX_ROW),
        row(3, MAX_ROW),
        row(4, MAX_ROW), // Historical after the budget is full.
        row(5, MAX_ROW),
        row(6, MAX_ROW - 1),
        row(7, 1),       // Exact limit.
        row(8, 1),       // One byte too many.
        row(9, MAX_ROW), // Historical at the end.
    ];
    let include = |key: &Key| !matches!(key[0], 1 | 4 | 9);
    let mut cursor = None;
    for (last, expected) in [(4, 4), (7, 3), (9, 2)] {
        let start = rows.partition_point(|row| cursor.is_some_and(|key| row.0 <= key));
        // Mirror the inventory row cap and exclusive cursor. If a prefix
        // truncates the offered page, its last raw key controls continuation.
        let offered = &rows[start..(start + 8).min(rows.len())];
        let end = page_prefix(offered, include);
        assert_eq!(end, expected);
        assert_eq!(offered[end - 1].0, [last; 32]);
        cursor = Some(offered[end - 1].0);
    }
    assert_eq!(
        rows.partition_point(|row| Some(row.0) <= cursor),
        rows.len()
    );
    assert_eq!(page_prefix(&rows, |_| false), rows.len());
    assert_eq!(page_prefix(&[row(1, MAX_ROW)], |_| true), 1);
}

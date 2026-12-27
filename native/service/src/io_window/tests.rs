use super::IoCounts;

// Keep the oracle in report field order. Fixture stat arrays use Linux's
// wire order and include unreported counters with distinct deltas.
fn fields(counts: IoCounts) -> [u64; 9] {
    [
        counts.reads,
        counts.writes,
        counts.flushes,
        counts.read_bytes,
        counts.write_bytes,
        counts.read_ms,
        counts.write_ms,
        counts.busy_ms,
        counts.weighted_ms,
    ]
}

#[test]
fn exact_window_uses_completed_reads_and_writes_and_512_byte_sectors() {
    let before = [
        100, 200, 300, 400, 500, 600, 700, 800, 9, 900, 1000, 1100, 1200, 1300, 1400, 1500, 1600,
    ];
    let after = [
        107, 211, 313, 417, 519, 623, 729, 831, 2, 937, 1041, 1143, 1247, 1353, 1459, 1561, 1667,
    ];
    let actual = IoCounts::between(before, after).unwrap();
    assert_eq!(fields(actual), [7, 19, 61, 6656, 14848, 17, 31, 37, 41]);
}

#[test]
fn zero_work_and_both_directions_of_gauge_movement() {
    assert_eq!(fields(IoCounts::between([0; 17], [0; 17]).unwrap()), [0; 9]);

    let mut empty_gauge = [u64::MAX; 17];
    empty_gauge[8] = 0;
    let full_gauge = [u64::MAX; 17];
    for (before, after) in [(full_gauge, empty_gauge), (empty_gauge, full_gauge)] {
        assert_eq!(fields(IoCounts::between(before, after).unwrap()), [0; 9]);
    }
}

#[test]
fn rejects_a_decrease_in_every_counter_except_the_in_flight_gauge() {
    let before = [u64::MAX; 17];
    for index in (0..17).filter(|&i| i != 8) {
        let mut after = before;
        after[index] = 0;
        assert!(
            IoCounts::between(before, after).is_err(),
            "wrapping field {index} was accepted",
        );
        after[index] = u64::MAX - 1;
        assert!(
            IoCounts::between(before, after).is_err(),
            "one-step decrease in field {index} was accepted",
        );
    }
}

#[test]
fn checks_sector_delta_bound_before_converting_to_bytes() {
    let max_sectors = u64::MAX / 512;
    for index in [2, 6] {
        let before = [0; 17];
        let mut after = before;
        after[index] = max_sectors;
        let counts = IoCounts::between(before, after).unwrap();
        let [read, write] = if index == 2 {
            [u64::MAX - 511, 0]
        } else {
            [0, u64::MAX - 511]
        };
        assert_eq!(fields(counts), [0, 0, 0, read, write, 0, 0, 0, 0]);

        after[index] += 1;
        assert!(IoCounts::between(before, after).is_err());
    }

    assert_eq!(
        fields(IoCounts::between([u64::MAX - 1; 17], [u64::MAX; 17]).unwrap()),
        [1, 1, 1, 512, 512, 1, 1, 1, 1],
    );
}

#[test]
fn aggregates_all_fields_and_does_not_add_ignored_activity() {
    let first = [
        2, 79, 3, 5, 7, 83, 11, 13, 89, 17, 19, 97, 101, 103, 107, 23, 109,
    ];
    let second = [
        29, 113, 31, 37, 41, 127, 43, 47, 131, 53, 59, 137, 139, 149, 151, 61, 157,
    ];
    let a = IoCounts::between([0; 17], first).unwrap();
    let b = IoCounts::between([0; 17], second).unwrap();
    let empty = IoCounts::between([0; 17], [0; 17]).unwrap();
    let combined = a.checked_add(b).unwrap().checked_add(empty).unwrap();
    assert_eq!(fields(combined), [31, 48, 84, 17408, 27648, 42, 60, 70, 78]);
}

#[test]
fn rejects_aggregation_overflow_for_each_reported_field() {
    for index in [0, 2, 3, 4, 6, 7, 9, 10, 15] {
        let mut first = [0; 17];
        let mut second = [0; 17];
        first[index] = if matches!(index, 2 | 6) {
            u64::MAX / 512
        } else {
            u64::MAX
        };
        second[index] = 1;
        let a = IoCounts::between([0; 17], first).unwrap();
        let b = IoCounts::between([0; 17], second).unwrap();
        assert!(
            a.checked_add(b).is_err(),
            "overflow in reported field {index}"
        );
    }
}

#[test]
fn validates_combined_data_io_count_for_one_window_and_totals() {
    let mut stat = [0; 17];
    stat[0] = u64::MAX - 1;
    stat[4] = 1;
    stat[15] = u64::MAX;
    // Exactly MAX data operations is representable even with flush activity.
    assert_eq!(
        fields(IoCounts::between([0; 17], stat).unwrap()),
        [u64::MAX - 1, 1, u64::MAX, 0, 0, 0, 0, 0, 0],
    );
    stat[4] = 2;
    assert!(IoCounts::between([0; 17], stat).is_err());

    let mut read_stat = [0; 17];
    read_stat[0] = u64::MAX;
    let mut write_stat = [0; 17];
    write_stat[4] = 1;
    let reads = IoCounts::between([0; 17], read_stat).unwrap();
    let writes = IoCounts::between([0; 17], write_stat).unwrap();
    // Neither field overflows by itself.
    assert!(reads.checked_add(writes).is_err());
}

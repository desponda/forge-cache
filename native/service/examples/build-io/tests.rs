use super::{PHASES, parse::parse};

const EXPECTED_PHASES: [&str; 12] = [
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
const PASS: &str = "FORGE_DISPOSABLE_OWNER_PASS generation=2 builds=12 hits=9 repairs=0";

fn fixture() -> Vec<String> {
    let mut rows = Vec::new();
    for (phase_index, phase) in EXPECTED_PHASES.iter().enumerate() {
        let slots: &[u8] = if phase_index < 2 {
            &[0, 1, 2, 3, 4]
        } else {
            &[0, 1, 3, 4]
        };
        for (boundary, stage) in [(0, "before"), (1, "after")] {
            for slot in slots {
                let seconds = 10 + phase_index * 2 + boundary;
                let mut row = format!("{phase} {stage} {slot} 252:{} {seconds}.07", slot * 16);
                for field in 0..17 {
                    // Distinguish all counters and drives. The gauge falls
                    // within each build and can rise again in the next build.
                    let value = if field == 8 {
                        3 - boundary * 2
                    } else {
                        usize::from(*slot) * 1000 + field * 30 + phase_index * 2 + boundary
                    };
                    row.push_str(&format!(" {value}"));
                }
                rows.push(row);
            }
        }
    }
    rows.push(PASS.to_owned());
    rows
}

fn transcript(rows: &[String]) -> String {
    let mut text = rows.join("\n");
    text.push('\n');
    text
}

fn field(rows: &mut [String], row: usize, column: usize, replacement: &str) {
    let mut fields: Vec<_> = rows[row].split(' ').collect();
    fields[column] = replacement;
    rows[row] = fields.join(" ");
}

fn rejects(text: &[u8], case: &str) {
    assert!(parse(text).is_err(), "accepted {case}");
}

#[test]
fn complete_transcript_preserves_windows_and_distinct_disks() {
    assert_eq!(PHASES, EXPECTED_PHASES);
    let rows = fixture();
    assert_eq!(rows.len(), 101);
    let windows = parse(transcript(&rows).as_bytes()).expect("complete trial transcript");
    assert_eq!(windows.len(), 50);

    for (phase_index, phase) in EXPECTED_PHASES.iter().enumerate() {
        let slots: &[u8] = if phase_index < 2 {
            &[0, 1, 2, 3, 4]
        } else {
            &[0, 1, 3, 4]
        };
        let phase_windows: Vec<_> = windows
            .iter()
            .filter(|window| window.phase == *phase)
            .collect();
        assert_eq!(phase_windows.len(), slots.len(), "{phase}");
        for &slot in slots {
            let window = phase_windows
                .iter()
                .find(|window| window.slot == slot)
                .expect("one window for each scheduled device");
            assert_eq!(window.device, format!("252:{}", slot * 16));
            assert_eq!(window.begin_ms, 10_070 + phase_index as u64 * 2000);
            assert_eq!(window.end_ms, window.begin_ms + 1000);
            for index in 0..17 {
                let before = u64::from(slot) * 1000 + index as u64 * 30 + phase_index as u64 * 2;
                let expected = if index == 8 {
                    (3, 1)
                } else {
                    (before, before + 1)
                };
                assert_eq!((window.before[index], window.after[index]), expected);
            }
        }
    }
}

#[test]
fn requires_exact_complete_pass_framing() {
    let rows = fixture();
    let text = transcript(&rows);
    rejects(text.trim_end().as_bytes(), "missing final LF");
    rejects(
        transcript(&rows[..100]).as_bytes(),
        "missing completion record",
    );
    rejects(transcript(&rows[..51]).as_bytes(), "partial trial");
    rejects(
        text.replacen(
            PASS,
            "FORGE_DISPOSABLE_OWNER_PASS generation=2 builds=12 hits=8 repairs=0",
            1,
        )
        .as_bytes(),
        "incorrect pass counts",
    );
    rejects(
        text.replacen(PASS, &format!("{PASS}\n{PASS}"), 1)
            .as_bytes(),
        "two completion records",
    );
    rejects(format!("{text}\n").as_bytes(), "trailing blank line");
    rejects(text.replacen('\n', "\r\n", 1).as_bytes(), "CRLF");
    rejects(
        text.replacen("warmup before", "warmup  before", 1)
            .as_bytes(),
        "double space",
    );
    rejects(
        text.replacen("warmup before", "warmup\tbefore", 1)
            .as_bytes(),
        "tab",
    );
    rejects(&vec![b'x'; (128 << 10) + 1], "over-limit input");
    let mut invalid = text.into_bytes();
    invalid[0] = 0xff;
    rejects(&invalid, "non-ASCII input");
}

#[test]
fn refuses_ambiguous_or_wrong_device_coverage() {
    for (row, column, replacement, case) in [
        (1, 2, "0", "duplicate boundary slot"),
        (5, 3, "252:80", "device changed during a build"),
        (20, 2, "2", "withdrawn owner sampled after loss"),
        (2, 2, "5", "unexpected slot before loss"),
        (10, 0, "published", "phase out of order"),
        (10, 1, "after", "phase starts with an after sample"),
    ] {
        let mut rows = fixture();
        field(&mut rows, row, column, replacement);
        rejects(transcript(&rows).as_bytes(), case);
    }
    let rows = fixture();
    let aliased = transcript(&rows).replace(" 1 252:16 ", " 1 252:0 ");
    rejects(aliased.as_bytes(), "same device on two slots");

    let mut rows = fixture();
    for row in [92, 96] {
        field(&mut rows, row, 3, "252:80");
    }
    rejects(transcript(&rows).as_bytes(), "device changed across builds");

    let mut rows = fixture();
    rows.remove(21);
    rejects(
        transcript(&rows).as_bytes(),
        "missing required owner sample",
    );
}

#[test]
fn rejects_noncanonical_or_unbounded_sample_fields() {
    for (column, replacement, case) in [
        (2, "00", "aliased slot"),
        (3, "0252:0", "aliased device"),
        (3, "252:0:1", "extra device component"),
        (4, "010.07", "noncanonical uptime"),
        (4, "10.7", "one fractional digit"),
        (4, "10.070", "three fractional digits"),
        (4, "18446744073709552.00", "uptime milliseconds overflow"),
        (5, "+0", "signed counter"),
        (5, "00", "noncanonical counter"),
        (5, "18446744073709551616", "counter overflow"),
    ] {
        let mut rows = fixture();
        field(&mut rows, 0, column, replacement);
        rejects(transcript(&rows).as_bytes(), case);
    }
    for (line, case) in [
        (
            fixture()[0].rsplit_once(' ').unwrap().0.to_owned(),
            "missing stat field",
        ),
        (format!("{} 0", fixture()[0]), "extra stat field"),
    ] {
        let mut rows = fixture();
        rows[0] = line;
        rejects(transcript(&rows).as_bytes(), case);
    }
}

#[test]
fn refuses_regression_within_and_across_windows() {
    let mut rows = fixture();
    field(&mut rows, 1, 4, "10.06");
    rejects(
        transcript(&rows).as_bytes(),
        "uptime moved back between devices",
    );

    let mut rows = fixture();
    for row in 5..10 {
        field(&mut rows, row, 4, "10.07");
    }
    rejects(transcript(&rows).as_bytes(), "zero-duration build");

    for counter in (0..17).filter(|&index| index != 8) {
        let mut rows = fixture();
        let before = counter * 30 + 1000;
        field(&mut rows, 6, 5 + counter, &(before - 1).to_string());
        rejects(transcript(&rows).as_bytes(), "counter reset within build");

        let mut rows = fixture();
        // Remain monotonic within this second window. The reset is only
        // visible when comparing with the first window for the same slot.
        field(&mut rows, 11, 5 + counter, &before.to_string());
        rejects(transcript(&rows).as_bytes(), "counter reset between builds");
    }
}

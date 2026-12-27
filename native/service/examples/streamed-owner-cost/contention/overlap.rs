//! Compare read outcomes by scheduled arrival relative to observed writes.
use super::{Outcome, Sample, Upload, summary::percentiles};
use serde_json::{Value, json};
use std::ops::Range;

const WRITE_SLOTS: usize = 8;
const WINDOW_NS: u64 = 8_000_000_000;
const FIRST_WRITE_NS: u64 = 250_000_000;
const WRITE_PERIOD_NS: u64 = 1_000_000_000;
const READ_PERIOD_NS: u64 = 10_000_000;

fn intervals(writes: &[Upload], fresh: bool) -> crate::Result<Vec<Range<u64>>> {
    if writes.len() != WRITE_SLOTS {
        return Err(format!("expected {WRITE_SLOTS} writer slots, got {}", writes.len()).into());
    }
    let mut intervals = Vec::with_capacity(WRITE_SLOTS);
    let mut previous_finish = 0;
    for (index, row) in writes.iter().enumerate() {
        let due = FIRST_WRITE_NS + index as u64 * WRITE_PERIOD_NS;
        let late = (due + WRITE_PERIOD_NS).min(WINDOW_NS);
        if row.index != index {
            return Err(format!("expected writer slot {index}, got {}", row.index).into());
        }
        match (row.issued_ns, &row.pause) {
            (Some(issue), pause)
                if pause.is_none() == fresh
                    && (due..late).contains(&issue)
                    && issue >= previous_finish
                    && row.finished_ns >= issue =>
            {
                intervals.push(issue..row.finished_ns);
            }
            (None, None) if row.finished_ns >= late && row.finished_ns >= previous_finish => {}
            _ => return Err(format!("invalid timing or receipt for writer slot {index}").into()),
        }
        previous_finish = row.finished_ns;
    }
    Ok(intervals)
}

#[derive(Default)]
struct ReadGroup {
    success_ns: Vec<u64>,
    busy: usize,
    late: usize,
    timeout: usize,
    error: usize,
}

impl ReadGroup {
    fn record(&mut self, row: &Sample, due: u64) -> crate::Result<()> {
        match row.outcome {
            Outcome::Ok => {
                self.success_ns
                    .push(row.finished_ns.checked_sub(due).ok_or_else(|| {
                        format!("read slot {} finished before its due time", row.index)
                    })?)
            }
            Outcome::Busy => self.busy += 1,
            Outcome::Late => self.late += 1,
            Outcome::Timeout => self.timeout += 1,
            Outcome::Error => self.error += 1,
        }
        Ok(())
    }

    fn report(mut self) -> Value {
        let ok = self.success_ns.len();
        json!({
            "offered": ok + self.busy + self.late + self.timeout + self.error,
            "ok": ok,
            "busy": self.busy,
            "late": self.late,
            "timeout": self.timeout,
            "error": self.error,
            "due_to_finish": percentiles(&mut self.success_ns),
        })
    }
}

/// The parent validates the full read schedule. A delayed or dropped read
/// keeps its scheduled cohort irrespective of its issue or completion time.
pub(super) fn summarize(rows: &[Sample], writes: &[Upload], fresh: bool) -> crate::Result<Value> {
    let writes = intervals(writes, fresh)?;
    let mut during = ReadGroup::default();
    let mut outside = ReadGroup::default();
    for row in rows {
        let due = row.index as u64 * READ_PERIOD_NS;
        let group = if writes.iter().any(|write| write.contains(&due)) {
            &mut during
        } else {
            &mut outside
        };
        group.record(row, due)?;
    }
    Ok(json!({
        "during_write": during.report(),
        "outside_write": outside.report(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn skipped_writes() -> Vec<Upload> {
        (0..8)
            .map(|index| Upload {
                index,
                issued_ns: None,
                finished_ns: (1250 + 1000 * index as u64).min(8000) * 1_000_000,
                pause: None,
            })
            .collect()
    }

    fn writer(index: usize, issue_ms: u64, finish_ms: u64) -> Upload {
        Upload {
            index,
            issued_ns: Some(issue_ms * 1_000_000),
            finished_ns: finish_ms * 1_000_000,
            pause: Some(json!({})),
        }
    }

    fn read(index: usize, issue_ms: Option<u64>, finish_ms: u64, outcome: Outcome) -> Sample {
        Sample {
            index,
            issued_ns: issue_ms.map(|ms| ms * 1_000_000),
            finished_ns: finish_ms * 1_000_000,
            outcome,
        }
    }

    #[test]
    fn cohorts_use_due_time_and_keep_drops_at_half_open_boundaries() {
        let mut writes = skipped_writes();
        writes[0] = writer(0, 255, 280);
        writes[1] = writer(1, 1250, 1270);
        let rows = [
            read(24, Some(249), 267, Outcome::Ok),
            // Dispatched during the write, but was due before it.
            read(25, Some(257), 310, Outcome::Ok),
            // Completes after the write has ended, but was due inside it.
            read(26, Some(261), 310, Outcome::Ok),
            read(27, None, 310, Outcome::Late),
            // Due exactly at finish.
            read(28, Some(280), 1280, Outcome::Timeout),
            // Due exactly at issue.
            read(125, None, 1257, Outcome::Busy),
            read(126, Some(1261), 1268, Outcome::Error),
            read(127, Some(1270), 1271, Outcome::Ok),
            // A skip produces no interval.
            read(225, Some(2250), 2252, Outcome::Ok),
        ];
        let report = summarize(&rows, &writes, false).unwrap();
        assert_eq!(
            report["during_write"],
            json!({
                "offered": 4, "ok": 1, "busy": 1, "late": 1, "timeout": 0, "error": 1,
                "due_to_finish": {
                    "p50_ns": 50_000_000, "p95_ns": 50_000_000,
                    "p99_ns": 50_000_000, "max_ns": 50_000_000,
                },
            })
        );
        assert_eq!(
            report["outside_write"],
            json!({
                "offered": 5, "ok": 4, "busy": 0, "late": 0, "timeout": 1, "error": 0,
                "due_to_finish": {
                    "p50_ns": 2_000_000, "p95_ns": 60_000_000,
                    "p99_ns": 60_000_000, "max_ns": 60_000_000,
                },
            })
        );
    }

    #[test]
    fn last_write_can_finish_after_window_and_empty_group_has_null_tails() {
        let mut writes = skipped_writes();
        writes[7] = writer(7, 7990, 8200);
        let report = summarize(&[read(799, None, 7991, Outcome::Busy)], &writes, false).unwrap();
        assert_eq!(report["during_write"]["offered"], 1);
        assert_eq!(report["during_write"]["busy"], 1);
        assert_eq!(report["outside_write"]["offered"], 0);
        for group in ["during_write", "outside_write"] {
            assert_eq!(
                report[group]["due_to_finish"],
                json!({"p50_ns": null, "p95_ns": null, "p99_ns": null, "max_ns": null})
            );
        }
    }

    #[test]
    fn fresh_accepts_only_unpaused_issued_uploads() {
        let mut rows = skipped_writes();
        rows[0] = writer(0, 250, 400);
        assert!(summarize(&[], &rows, true).is_err());
        rows[0].pause = None;
        let report = summarize(&[read(25, Some(251), 258, Outcome::Ok)], &rows, true).unwrap();
        assert_eq!(report["during_write"]["ok"], 1);
    }

    #[test]
    fn incomplete_reordered_or_impossible_writer_rows_are_rejected() {
        let skipped = skipped_writes();
        assert!(summarize(&[], &skipped[..7], false).is_err());

        let mut writes = skipped_writes();
        writes.swap(0, 1);
        assert!(summarize(&[], &writes, false).is_err());

        for (slot, invalid) in [
            (0, writer(0, 249, 310)),
            (0, writer(0, 1250, 1251)),
            (7, writer(7, 8000, 8001)),
            (0, writer(0, 310, 250)),
            (
                0,
                Upload {
                    finished_ns: 1249 * 1_000_000,
                    ..skipped_writes().remove(0)
                },
            ),
            (
                0,
                Upload {
                    pause: None,
                    ..writer(0, 250, 310)
                },
            ),
        ] {
            let mut writes = skipped_writes();
            writes[slot] = invalid;
            assert!(summarize(&[], &writes, false).is_err());
        }

        let mut writes = skipped_writes();
        writes[0] = writer(0, 250, 1400);
        writes[1] = writer(1, 1300, 1500);
        assert!(summarize(&[], &writes, false).is_err());

        // A skipped slot still observes the previous writer's completion.
        writes[0] = writer(0, 250, 2400);
        writes[1] = skipped_writes().remove(1);
        assert!(summarize(&[], &writes, false).is_err());
    }
}

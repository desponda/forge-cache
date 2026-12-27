//! Validate and summarize the complete 8-second read schedule.

use super::{Outcome, Sample};
use serde_json::{Value, json};

const OFFERED: usize = 800;
const PERIOD_NS: u64 = 10_000_000;
const DEADLINE_NS: u64 = 1_000_000_000;
const MAX_IN_FLIGHT: usize = 8;

pub(super) fn summarize(rows: &[Sample]) -> crate::Result<Value> {
    if rows.len() != OFFERED {
        return Err(format!("expected {OFFERED} read slots, got {}", rows.len()).into());
    }

    let mut busy = 0;
    let mut late = 0;
    let mut timeouts = 0;
    let mut errors = 0;
    let mut scheduled = Vec::with_capacity(OFFERED);
    let mut service = Vec::with_capacity(OFFERED);
    let mut dispatch = Vec::with_capacity(OFFERED);
    let mut active_until = [0; MAX_IN_FLIGHT];

    for (index, row) in rows.iter().enumerate() {
        let due = index as u64 * PERIOD_NS;
        let next = due + PERIOD_NS;
        let deadline = due + DEADLINE_NS;
        let finish = row.finished_ns;
        if row.index != index {
            return Err(format!("expected read slot {index}, got {}", row.index).into());
        }
        let invalid = || format!("invalid {:?} timing for read slot {index}", row.outcome);
        match (row.outcome, row.issued_ns) {
            (Outcome::Busy, None) if index >= MAX_IN_FLIGHT && (due..next).contains(&finish) => {
                busy += 1
            }
            (Outcome::Late, None) if finish >= next => late += 1,
            (Outcome::Ok | Outcome::Timeout | Outcome::Error, Some(issue))
                if (due..next).contains(&issue) && finish >= issue =>
            {
                // Ended intervals can share a timestamp with a new issue.
                // Busy describes driver admission, which can also be waiting
                // to reap a finished task that still holds its lane.
                let end = active_until
                    .iter_mut()
                    .find(|end| **end <= issue)
                    .ok_or_else(|| format!("more than {MAX_IN_FLIGHT} reads at slot {index}"))?;
                *end = finish;
                match row.outcome {
                    Outcome::Ok if finish < deadline => {
                        scheduled.push(finish - due);
                        service.push(finish - issue);
                        dispatch.push(issue - due);
                    }
                    Outcome::Timeout if finish >= deadline => timeouts += 1,
                    Outcome::Error if finish < deadline => errors += 1,
                    _ => return Err(invalid().into()),
                }
            }
            _ => return Err(invalid().into()),
        }
    }

    Ok(json!({
        "offered": OFFERED, "ok": scheduled.len(),
        "busy": busy, "late": late, "timeout": timeouts, "error": errors,
        "due_to_finish": percentiles(&mut scheduled),
        "issue_to_finish": percentiles(&mut service),
        "due_to_issue": percentiles(&mut dispatch),
    }))
}

pub(super) fn percentiles(values: &mut [u64]) -> Value {
    values.sort_unstable();
    let rank = |p: usize| values.get((values.len() * p).div_ceil(100).saturating_sub(1));
    json!({
        "p50_ns": rank(50), "p95_ns": rank(95),
        "p99_ns": rank(99), "max_ns": values.last()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn skipped_reads() -> Vec<Sample> {
        (0..800)
            .map(|index| Sample {
                index,
                issued_ns: None,
                finished_ns: (index as u64 + 1) * 10_000_000,
                outcome: Outcome::Late,
            })
            .collect()
    }

    fn sample(index: usize, issue: u64, finish: u64, outcome: Outcome) -> Sample {
        let due = index as u64 * 10_000_000;
        Sample {
            index,
            issued_ns: Some(due + issue),
            finished_ns: due + finish,
            outcome,
        }
    }

    #[test]
    fn counts_every_slot_and_ranks_three_success_only_distributions() {
        let mut rows = skipped_reads();
        // The three delay measures have different distributions. Feed
        // successful samples in reverse order to require sorting them.
        for (index, value) in (1..=100).rev().enumerate() {
            rows[index] = sample(index, value, 300 - value, Outcome::Ok);
        }
        rows[100] = Sample {
            finished_ns: 1_000_000_000,
            outcome: Outcome::Busy,
            ..rows[100]
        };
        rows[101] = sample(101, 100, 1_000_000_017, Outcome::Timeout);
        rows[102] = sample(102, 200, 900_000_000, Outcome::Error);
        rows[103] = sample(103, 0, 1, Outcome::Ok);
        assert_eq!(
            summarize(&rows).unwrap(),
            json!({
                "offered": 800, "ok": 101, "busy": 1, "late": 696, "timeout": 1, "error": 1,
                "due_to_finish": {"p50_ns": 249, "p95_ns": 294, "p99_ns": 298, "max_ns": 299},
                "issue_to_finish": {"p50_ns": 198, "p95_ns": 288, "p99_ns": 296, "max_ns": 298},
                "due_to_issue": {"p50_ns": 50, "p95_ns": 95, "p99_ns": 99, "max_ns": 100}
            })
        );
    }

    #[test]
    fn all_skipped_keeps_counts_and_null_latency_fields() {
        let reply = summarize(&skipped_reads()).unwrap();
        assert_eq!(reply["offered"], 800);
        assert_eq!(reply["late"], 800);
        assert_eq!(reply["ok"], 0);
        let empty = json!({"p50_ns": null, "p95_ns": null, "p99_ns": null, "max_ns": null});
        for series in ["due_to_finish", "issue_to_finish", "due_to_issue"] {
            assert_eq!(reply[series], empty);
        }
    }

    #[test]
    fn refuses_missing_duplicate_and_misordered_slots() {
        let mut rows = skipped_reads();
        assert!(summarize(&rows[..799]).is_err());
        rows.swap(0, 1);
        assert!(summarize(&rows).is_err());
        rows.swap(0, 1);
        rows[799].index = 798;
        assert!(summarize(&rows).is_err());
    }

    #[test]
    fn rejects_impossible_times_and_outcomes() {
        let mut rows = skipped_reads();
        for invalid in [
            Sample {
                issued_ns: None,
                ..sample(1, 0, 20, Outcome::Ok)
            },
            sample(1, 0, 30, Outcome::Busy),
            sample(1, 0, 10_000_000, Outcome::Late),
            Sample {
                issued_ns: Some(9_999_999),
                ..sample(1, 0, 20, Outcome::Ok)
            },
            sample(1, 10_000_000, 10_000_000, Outcome::Ok),
            sample(1, 2, 1, Outcome::Error),
            sample(1, 0, 999_999_999, Outcome::Timeout),
            sample(1, 0, 1_000_000_001, Outcome::Ok),
            sample(1, 0, 1_000_000_000, Outcome::Ok),
            sample(1, 0, 1_000_000_000, Outcome::Error),
            Sample {
                outcome: Outcome::Busy,
                finished_ns: 10_000_000,
                ..rows[1]
            },
            Sample {
                finished_ns: 19_999_999,
                ..rows[1]
            },
            Sample {
                outcome: Outcome::Busy,
                ..rows[1]
            },
        ] {
            let outcome = invalid.outcome;
            rows[1] = invalid;
            assert!(summarize(&rows).is_err(), "accepted {outcome:?} timing");
        }
    }

    #[test]
    fn checks_overlapping_reads_and_allows_reuse_at_a_finish() {
        let mut rows = skipped_reads();
        for (index, row) in rows[..9].iter_mut().enumerate() {
            *row = sample(index, 0, 80_000_000, Outcome::Ok);
        }
        assert!(summarize(&rows).is_ok());
        rows[0].finished_ns += 1;
        assert!(summarize(&rows).is_err());
    }
}

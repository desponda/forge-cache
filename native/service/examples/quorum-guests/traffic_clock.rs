//! Match the fresh growth sequence and bracket its measured NIC interval.

use super::{
    Result, require,
    traffic_nic::{Measurement, centiseconds},
};
use serde_json::{Value, json};

const PREFIX: [&str; 8] = [
    "router_ready role=router-a-initial port=19000",
    "router_ready role=router-b-initial port=19001",
    "probe_complete role=seed mode=seed first=0 count=160",
    "probe_complete role=verify-seed mode=verify first=0 count=160",
    "prepared generation=1 weight=1",
    "stopped role=router-a-initial signal=KILL status=137",
    "router_ready role=router-a-pending port=19000",
    "probe_complete role=verify-pending mode=verify first=0 count=160",
];

pub(super) fn check(rows: &[&str], cohort: &str, local: bool, nic: &Measurement) -> Result<Value> {
    require(
        matches!(cohort, "initial" | "present"),
        "invalid traffic timeline cohort",
    )?;
    let mut timeline = Timeline { rows, last: 0 };
    for expected in PREFIX {
        timeline.expect(expected)?;
    }
    if cohort == "present" {
        timeline.expect("probe_complete role=traffic-prestage mode=restage first=0 count=160")?;
    }

    let mode = usize::from(local);
    let ready = timeline.expect(&format!(
        "traffic_worker_ready cohort={cohort} local_verify={mode} rate_mib=4"
    ))?;
    let start = timeline.expect("traffic_worker_start")?;
    let done = timeline.expect("traffic_worker_done")?;
    require(start < done, "traffic worker interval must advance")?;
    let postflight =
        timeline.expect("probe_complete role=traffic-postflight mode=verify first=0 count=160")?;
    for expected in [
        "direct_complete role=traffic-direct first=0 count=160 moved=84 copies=480",
        "stopped role=router-a-pending signal=TERM status=0",
        "stopped role=router-b-initial signal=TERM status=0",
    ] {
        timeline.expect(expected)?;
    }
    timeline.expect(&format!("traffic_trial_complete cohort={cohort} local_verify={mode} moving=84 logical_bytes=11010048"))?;
    require(
        timeline.rows.is_empty(),
        "extra quorum growth timeline rows",
    )?;

    // The NIC decoder has already checked all six timestamps and sample order.
    require(
        ready <= nic.before.0
            && nic.before.1 <= start
            && done <= nic.after.0
            && nic.after.1 <= postflight,
        "NIC samples did not bracket the worker",
    )?;
    // Evidence acceptance is stricter than process cleanup. Never include
    // an arbitrarily long wait in a claimed transfer-only measurement.
    require(timeline.last <= 31000, "launcher lifetime exceeded")?;
    require(done - start <= 12000, "worker elapsed budget exceeded")?;
    require(
        start - ready <= 100 && nic.after.1 - done <= 100,
        "sampling overhead exceeded one second",
    )?;
    Ok(json!({
        "before_sample":nic.before.1-nic.before.0,
        "before_idle":start-nic.before.1,
        "worker":done-start,
        "after_idle":nic.after.0-done,
        "after_sample":nic.after.1-nic.after.0,
        "outer":nic.after.1-nic.before.0,
    }))
}

struct Timeline<'a> {
    rows: &'a [&'a str],
    last: u64,
}

impl Timeline<'_> {
    fn expect(&mut self, expected: &str) -> Result<u64> {
        let (&row, rest) = self
            .rows
            .split_first()
            .ok_or("missing quorum growth timeline event")?;
        require(row.len() <= 256, "quorum growth timeline row exceeds limit")?;
        let (time, event) = row
            .strip_prefix("QUORUM_GROWTH ")
            .and_then(|row| row.split_once(' '))
            .ok_or("malformed quorum growth timeline event")?;
        require(
            event == expected,
            &format!("expected timeline event {expected}"),
        )?;
        let time = centiseconds(time)?;
        require(time >= self.last, "quorum growth timeline uptime regressed")?;
        self.rows = rest;
        self.last = time;
        Ok(time)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INITIAL: [&str; 16] = [
        "QUORUM_GROWTH 1.00 router_ready role=router-a-initial port=19000",
        "QUORUM_GROWTH 1.01 router_ready role=router-b-initial port=19001",
        "QUORUM_GROWTH 3.00 probe_complete role=seed mode=seed first=0 count=160",
        "QUORUM_GROWTH 4.00 probe_complete role=verify-seed mode=verify first=0 count=160",
        "QUORUM_GROWTH 4.01 prepared generation=1 weight=1",
        "QUORUM_GROWTH 4.02 stopped role=router-a-initial signal=KILL status=137",
        "QUORUM_GROWTH 4.03 router_ready role=router-a-pending port=19000",
        "QUORUM_GROWTH 4.04 probe_complete role=verify-pending mode=verify first=0 count=160",
        "QUORUM_GROWTH 10.00 traffic_worker_ready cohort=initial local_verify=1 rate_mib=4",
        "QUORUM_GROWTH 10.03 traffic_worker_start",
        "QUORUM_GROWTH 14.00 traffic_worker_done",
        "QUORUM_GROWTH 15.00 probe_complete role=traffic-postflight mode=verify first=0 count=160",
        "QUORUM_GROWTH 15.10 direct_complete role=traffic-direct first=0 count=160 moved=84 copies=480",
        "QUORUM_GROWTH 15.11 stopped role=router-a-pending signal=TERM status=0",
        "QUORUM_GROWTH 15.12 stopped role=router-b-initial signal=TERM status=0",
        "QUORUM_GROWTH 15.12 traffic_trial_complete cohort=initial local_verify=1 moving=84 logical_bytes=11010048",
    ];

    fn measurement() -> Measurement {
        Measurement {
            deltas: serde_json::Value::Null,
            before: (1000, 1003),
            after: (1400, 1500),
        }
    }

    #[test]
    fn rejects_elapsed_time_inflation_even_when_events_remain_ordered() {
        let delay = |from: usize, extra: u64| {
            let rows: Vec<_> = INITIAL
                .iter()
                .enumerate()
                .map(|(i, row)| {
                    if i < from {
                        return row.to_string();
                    }
                    let (time, event) = row
                        .strip_prefix("QUORUM_GROWTH ")
                        .unwrap()
                        .split_once(' ')
                        .unwrap();
                    let (seconds, cs) = time.split_once('.').unwrap();
                    format!(
                        "QUORUM_GROWTH {}.{cs} {event}",
                        seconds.parse::<u64>().unwrap() + extra
                    )
                })
                .collect();
            let rows: Vec<_> = rows.iter().map(String::as_str).collect();
            let mut nic = measurement();
            nic.after.0 += extra * 100;
            nic.after.1 += extra * 100;
            check(&rows, "initial", true, &nic).is_err()
        };
        assert!(delay(10, 1000), "clock beyond launcher lifetime");
        assert!(delay(10, 117), "worker beyond acceptance window");
        assert!(delay(9, 2), "delay after initial counters");
        assert!(delay(11, 2), "delay before final counters");
    }

    #[test]
    fn accepts_both_cohorts_and_inclusive_sample_markers() {
        let raw = measurement();
        let timing = check(&INITIAL, "initial", true, &raw).unwrap();
        assert_eq!(
            timing,
            json!({"before_sample":3,"before_idle":0,"worker":397,
            "after_idle":0,"after_sample":100,"outer":500})
        );
        let mut present: Vec<_> = INITIAL
            .iter()
            .map(|row| {
                row.replace(
                    "cohort=initial local_verify=1",
                    "cohort=present local_verify=0",
                )
            })
            .collect();
        present.insert(8, "QUORUM_GROWTH 5.00 probe_complete role=traffic-prestage mode=restage first=0 count=160".into());
        let present: Vec<_> = present.iter().map(String::as_str).collect();
        check(&present, "present", false, &raw).unwrap();
        assert!(check(&present, "initial", false, &raw).is_err());
        assert!(check(&INITIAL, "present", true, &raw).is_err());
    }

    #[test]
    fn rejects_missing_extra_reordered_and_changed_timeline_events() {
        let raw = measurement();
        let mut rows = INITIAL.to_vec();
        rows.remove(9);
        assert!(check(&rows, "initial", true, &raw).is_err());
        rows = INITIAL.to_vec();
        rows.push(INITIAL[15]);
        assert!(check(&rows, "initial", true, &raw).is_err());
        rows = INITIAL.to_vec();
        rows.swap(13, 14);
        assert!(check(&rows, "initial", true, &raw).is_err());
        for (i, from, to) in [
            (1, "port=19001", "port=19000"),
            (4, "weight=1", "weight=2"),
            (8, "rate_mib=4", "rate_mib=8"),
            (
                9,
                "traffic_worker_start",
                "traffic_worker_start unexpected=1",
            ),
            (12, "copies=480", "copies=479"),
            (15, "11010048", "11010049"),
        ] {
            let changed = INITIAL[i].replace(from, to);
            let mut rows = INITIAL;
            rows[i] = &changed;
            assert!(
                check(&rows, "initial", true, &raw).is_err(),
                "accepted {changed}"
            );
        }
    }

    #[test]
    fn rejects_bad_uptime_and_an_empty_or_misbracketed_worker_interval() {
        let raw = measurement();
        for (i, from, to) in [
            (3, "4.00", "2.99"),
            (8, "10.00", "10.0"),
            (9, "10.03", "10.02"),
            (10, "14.00", "10.03"),
            (10, "14.00", "14.01"),
            (11, "15.00", "14.99"),
            (15, "15.12", "184467440737095517.00"),
        ] {
            let changed = INITIAL[i].replace(from, to);
            let mut rows = INITIAL;
            rows[i] = &changed;
            assert!(
                check(&rows, "initial", true, &raw).is_err(),
                "accepted {changed}"
            );
        }
    }

    #[test]
    fn rejects_samples_outside_the_worker_markers() {
        let mut nic = measurement();
        nic.before.0 -= 1;
        assert!(check(&INITIAL, "initial", true, &nic).is_err());
        let mut nic = measurement();
        nic.after.1 += 1;
        assert!(check(&INITIAL, "initial", true, &nic).is_err());
    }
}

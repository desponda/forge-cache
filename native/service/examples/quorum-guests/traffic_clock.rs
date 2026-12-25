//! Match the fresh growth sequence and bracket its measured NIC interval.

use super::{Result, boot_id, require};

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
const NETWORKS: [&str; 3] = ["network=0", "network=1", "network=2"];

pub(super) fn check(rows: &[&str], cohort: &str, local: bool, raw: &[&str]) -> Result<()> {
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

    let ([before, after], []) = raw.as_chunks::<3>() else {
        return Err("expected six ordered NIC timing rows".into());
    };
    let mut boot = None;
    snapshot(before, "marker=traffic-before", ready, start, &mut boot)?;
    snapshot(after, "marker=traffic-after", done, postflight, &mut boot)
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
        let time = stamp(time)?;
        require(time >= self.last, "quorum growth timeline uptime regressed")?;
        self.rows = rest;
        self.last = time;
        Ok(time)
    }
}

fn snapshot<'a>(
    rows: &[&'a str; 3],
    marker: &str,
    first: u64,
    last: u64,
    boot: &mut Option<&'a str>,
) -> Result<()> {
    let mut previous = first;
    for (&row, network) in rows.iter().zip(NETWORKS) {
        require(row.len() <= 512, "NIC timing row exceeds limit")?;
        let mut words = row.split(' ');
        let [
            Some("QUORUM_TRAFFIC"),
            Some(tag),
            Some("phase=fresh"),
            Some("guest=1"),
            Some("role=control"),
            Some("slot=1"),
            Some(boot_field),
            Some(net),
            Some(iface),
            Some(mac),
            Some(ifindex),
            Some(start),
            Some(end),
        ] = std::array::from_fn(|_| words.next())
        else {
            return Err("malformed control NIC timing row".into());
        };
        // The counter checker binds each NIC's full identity and counters.
        // Here the ordered prefix binds the two uptime fields to the sample.
        require(
            tag == marker
                && net == network
                && iface.starts_with("iface=")
                && mac.starts_with("mac=")
                && ifindex.starts_with("ifindex="),
            "NIC timing row has the wrong marker or network order",
        )?;
        let sample_boot = boot_field
            .strip_prefix("boot=")
            .filter(|candidate| boot_id(candidate))
            .ok_or("invalid NIC time sample boot identity")?;
        require(
            *boot.get_or_insert(sample_boot) == sample_boot,
            "NIC timing snapshot changed boot",
        )?;
        let start = stamp(
            start
                .strip_prefix("start=")
                .ok_or("missing NIC sample start")?,
        )?;
        let end = stamp(end.strip_prefix("end=").ok_or("missing NIC sample end")?)?;
        require(
            previous <= start && start <= end && end <= last,
            "NIC timing window regressed or crossed a traffic marker",
        )?;
        previous = end;
    }
    Ok(())
}

fn stamp(raw: &str) -> Result<u64> {
    let (seconds, fraction) = raw.split_once('.').ok_or("invalid traffic uptime format")?;
    require(
        !seconds.is_empty()
            && (seconds == "0" || !seconds.starts_with('0'))
            && seconds.bytes().all(|byte| byte.is_ascii_digit())
            && fraction.len() == 2
            && fraction.bytes().all(|byte| byte.is_ascii_digit()),
        "invalid traffic uptime format",
    )?;
    let seconds = seconds
        .parse::<u64>()
        .map_err(|_| "traffic uptime out of range")?;
    let fraction = fraction
        .parse::<u64>()
        .map_err(|_| "invalid traffic uptime fraction")?;
    seconds
        .checked_mul(100)
        .and_then(|time| time.checked_add(fraction))
        .ok_or_else(|| "traffic uptime out of range".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOOT: &str = "11111111-2222-3333-4444-555555555555";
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

    fn raw() -> [String; 6] {
        [
            ("before", 0, "10.00", "10.01"),
            ("before", 1, "10.01", "10.02"),
            ("before", 2, "10.02", "10.03"),
            ("after", 0, "14.00", "14.01"),
            ("after", 1, "14.01", "14.01"),
            ("after", 2, "14.02", "15.00"),
        ].map(|(marker, network, start, end)| format!(
            "QUORUM_TRAFFIC marker=traffic-{marker} phase=fresh guest=1 role=control slot=1 boot={BOOT} network={network} iface=eth{network} mac=02:46:43:00:01:0{network} ifindex={} start={start} end={end} rx_bytes=20 tx_bytes=30 rx_packets=4 tx_packets=5",
            network + 2,
        ))
    }

    #[test]
    fn accepts_both_cohorts_and_inclusive_sample_markers() {
        let raw = raw();
        let raw = raw.each_ref().map(String::as_str);
        check(&INITIAL, "initial", true, &raw).unwrap();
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
        let raw = raw();
        let raw = raw.each_ref().map(String::as_str);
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
        let raw = raw();
        let raw = raw.each_ref().map(String::as_str);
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
    fn rejects_bad_sample_order_identity_and_window_times() {
        for (i, from, to) in [
            (0, "start=10.00", "start=9.99"),
            (1, "end=10.02", "end=10.00"),
            (2, "start=10.02", "start=10.01"),
            (3, "network=0", "network=2"),
            (3, "phase=fresh", "phase=reopen"),
            (4, BOOT, "11111111-2222-3333-4444-666666666666"),
            (5, "end=15.00", "end=15.000"),
        ] {
            let mut raw = raw();
            raw[i] = raw[i].replace(from, to);
            assert!(
                check(
                    &INITIAL,
                    "initial",
                    true,
                    &raw.each_ref().map(String::as_str)
                )
                .is_err()
            );
        }
        let raw = raw();
        let mut raw = raw.each_ref().map(String::as_str);
        assert!(check(&INITIAL, "initial", true, &raw[..5]).is_err());
        raw.swap(4, 5);
        assert!(check(&INITIAL, "initial", true, &raw).is_err());
    }
}

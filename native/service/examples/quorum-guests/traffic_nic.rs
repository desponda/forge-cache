//! Reconcile the control guest's NIC samples with its published deltas.

use super::{Result, boot_id, require};
use serde_json::{Value, json};

const NETWORKS: usize = 3;
const MAX_ROW: usize = 512;
const MACS: [&str; NETWORKS] = [
    "02:46:43:00:01:00",
    "02:46:43:00:01:01",
    "02:46:43:00:01:02",
];
const COUNTERS: [&str; 4] = ["rx_bytes", "tx_bytes", "rx_packets", "tx_packets"];
const DELTA_KEYS: [&str; 7] = [
    "cohort",
    "local_verify",
    "network",
    "rx_bytes",
    "tx_bytes",
    "rx_packets",
    "tx_packets",
];
const SAMPLE_KEYS: [&str; 16] = [
    "marker",
    "phase",
    "guest",
    "role",
    "slot",
    "boot",
    "network",
    "iface",
    "mac",
    "ifindex",
    "start",
    "end",
    "rx_bytes",
    "tx_bytes",
    "rx_packets",
    "tx_packets",
];

struct Sample<'a> {
    iface: &'a str,
    ifindex: u64,
    start: u64,
    end: u64,
    counters: [u64; 4],
}

pub(super) struct Measurement {
    pub(super) deltas: Value,
    pub(super) before: (u64, u64),
    pub(super) after: (u64, u64),
}

pub(super) fn check(lines: &[&str], boot: &str, cohort: &str, local: bool) -> Result<Measurement> {
    require(boot_id(boot), "invalid control boot ID")?;
    require(
        matches!(cohort, "initial" | "present"),
        "invalid traffic cohort",
    )?;
    let ([deltas, before, after], []) = lines.as_chunks::<NETWORKS>() else {
        return Err("expected three NIC delta, three before, and three after rows".into());
    };
    let before = snapshot(before, boot, "traffic-before")?;
    let after = snapshot(after, boot, "traffic-after")?;
    require(
        before[NETWORKS - 1].end < after[0].start,
        "NIC after snapshot must start after the before snapshot ended",
    )?;

    let mut report = Vec::with_capacity(NETWORKS);
    let expected_mode = if local { "1" } else { "0" };
    for (network, line) in deltas.iter().enumerate() {
        let [name, mode, net, rx, tx, rx_packets, tx_packets] =
            fields(line, "QUORUM_TRAFFIC_DELTA", DELTA_KEYS)?;
        require(
            name == cohort && mode == expected_mode,
            "NIC delta cohort or mode mismatch",
        )?;
        require(
            number(net) == Some(network as u64),
            "NIC delta network out of order",
        )?;

        let (before, after) = (&before[network], &after[network]);
        require(
            before.iface == after.iface && before.ifindex == after.ifindex,
            "NIC interface identity changed between samples",
        )?;
        let published = counters([rx, tx, rx_packets, tx_packets])?;
        let mut actual = [0; COUNTERS.len()];
        for (i, key) in COUNTERS.into_iter().enumerate() {
            actual[i] = after.counters[i]
                .checked_sub(before.counters[i])
                .ok_or_else(|| format!("network {network} {key} counter regressed"))?;
            if actual[i] != published[i] {
                return Err(format!(
                    "network {network} published {key} delta disagrees with samples"
                ));
            }
        }
        let [rx_bytes, tx_bytes, rx_packets, tx_packets] = actual;
        report.push(
            json!({"network": network, "rx_bytes": rx_bytes, "tx_bytes": tx_bytes,
            "rx_packets": rx_packets, "tx_packets": tx_packets}),
        );
    }
    Ok(Measurement {
        deltas: Value::Array(report),
        before: (before[0].start, before[NETWORKS - 1].end),
        after: (after[0].start, after[NETWORKS - 1].end),
    })
}

fn snapshot<'a>(
    lines: &[&'a str; NETWORKS],
    boot: &str,
    marker: &str,
) -> Result<[Sample<'a>; NETWORKS]> {
    let samples = [
        sample(lines[0], boot, marker, 0)?,
        sample(lines[1], boot, marker, 1)?,
        sample(lines[2], boot, marker, 2)?,
    ];
    for (i, row) in samples.iter().enumerate() {
        require(
            i == 0 || samples[i - 1].end <= row.start,
            "NIC timestamps regressed within a snapshot",
        )?;
        require(
            !samples[..i]
                .iter()
                .any(|previous| previous.iface == row.iface || previous.ifindex == row.ifindex),
            "duplicate interface name or index in NIC snapshot",
        )?;
    }
    Ok(samples)
}

fn sample<'a>(line: &'a str, boot: &str, marker: &str, network: usize) -> Result<Sample<'a>> {
    let [
        tag,
        phase,
        guest,
        role,
        slot,
        sample_boot,
        net,
        iface,
        mac,
        index,
        start,
        end,
        rx,
        tx,
        rx_packets,
        tx_packets,
    ] = fields(line, "QUORUM_TRAFFIC", SAMPLE_KEYS)?;
    require(
        tag == marker && phase == "fresh" && guest == "1" && role == "control" && slot == "1",
        "expected an ordered fresh control guest NIC sample",
    )?;
    require(sample_boot == boot, "NIC sample boot ID mismatch")?;
    require(
        number(net) == Some(network as u64),
        "NIC sample network out of order",
    )?;
    // The launcher pins MAC addresses. Linux can enumerate the names in a
    // different order, so keep the observed name and index bound to that MAC.
    require(
        mac == MACS[network] && matches!(iface, "eth0" | "eth1" | "eth2"),
        "invalid control NIC MAC or interface name",
    )?;
    let ifindex = number(index)
        .filter(|&n| (1..=i32::MAX as u64).contains(&n))
        .ok_or("invalid NIC ifindex")?;
    let (start, end) = (centiseconds(start)?, centiseconds(end)?);
    require(start <= end, "NIC sample end precedes start")?;
    Ok(Sample {
        iface,
        ifindex,
        start,
        end,
        counters: counters([rx, tx, rx_packets, tx_packets])?,
    })
}

fn fields<'a, const N: usize>(line: &'a str, label: &str, keys: [&str; N]) -> Result<[&'a str; N]> {
    require(line.len() <= MAX_ROW, "NIC receipt row exceeds limit")?;
    let mut words = line.split(' ');
    require(
        words.next() == Some(label),
        "missing or out-of-order NIC receipt row",
    )?;
    let mut values = [""; N];
    for (key, value) in keys.into_iter().zip(&mut values) {
        let (got, text) = words
            .next()
            .and_then(|word| word.split_once('='))
            .ok_or_else(|| format!("{label}: expected {key} field"))?;
        if got != key || text.is_empty() {
            return Err(format!("{label}: expected {key} field"));
        }
        *value = text;
    }
    require(words.next().is_none(), "extra fields in NIC receipt row")?;
    Ok(values)
}

fn number(text: &str) -> Option<u64> {
    if text.is_empty()
        || (text.len() > 1 && text.starts_with('0'))
        || !text.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    text.parse().ok()
}

pub(super) fn centiseconds(text: &str) -> Result<u64> {
    let (seconds, hundredths) = text.split_once('.').ok_or("invalid NIC uptime format")?;
    require(
        hundredths.len() == 2 && hundredths.bytes().all(|byte| byte.is_ascii_digit()),
        "invalid NIC uptime fraction",
    )?;
    number(seconds)
        .and_then(|value| value.checked_mul(100))
        .and_then(|value| value.checked_add(hundredths.parse().ok()?))
        .ok_or_else(|| "invalid or out-of-range NIC uptime".into())
}

fn counters(values: [&str; 4]) -> Result<[u64; 4]> {
    let mut counters = [0; 4];
    for (i, text) in values.into_iter().enumerate() {
        // The guest producer bounds counters to 15 decimal digits so awk's
        // arithmetic is exact. The independent check subtracts integers.
        counters[i] = number(text)
            .filter(|_| text.len() <= 15)
            .ok_or_else(|| format!("invalid NIC {} counter", COUNTERS[i]))?;
    }
    Ok(counters)
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOOT: &str = "11111111-2222-3333-4444-555555555555";
    const OTHER_BOOT: &str = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
    const LINES: [&str; 9] = [
        "QUORUM_TRAFFIC_DELTA cohort=initial local_verify=0 network=0 rx_bytes=11 tx_bytes=23 rx_packets=3 tx_packets=7",
        "QUORUM_TRAFFIC_DELTA cohort=initial local_verify=0 network=1 rx_bytes=41 tx_bytes=47 rx_packets=5 tx_packets=9",
        "QUORUM_TRAFFIC_DELTA cohort=initial local_verify=0 network=2 rx_bytes=0 tx_bytes=2 rx_packets=0 tx_packets=1",
        "QUORUM_TRAFFIC marker=traffic-before phase=fresh guest=1 role=control slot=1 boot=11111111-2222-3333-4444-555555555555 network=0 iface=eth2 mac=02:46:43:00:01:00 ifindex=4 start=10.09 end=10.10 rx_bytes=100 tx_bytes=200 rx_packets=10 tx_packets=20",
        "QUORUM_TRAFFIC marker=traffic-before phase=fresh guest=1 role=control slot=1 boot=11111111-2222-3333-4444-555555555555 network=1 iface=eth0 mac=02:46:43:00:01:01 ifindex=2 start=10.10 end=10.10 rx_bytes=500 tx_bytes=150 rx_packets=55 tx_packets=15",
        "QUORUM_TRAFFIC marker=traffic-before phase=fresh guest=1 role=control slot=1 boot=11111111-2222-3333-4444-555555555555 network=2 iface=eth1 mac=02:46:43:00:01:02 ifindex=3 start=10.11 end=10.12 rx_bytes=900 tx_bytes=800 rx_packets=100 tx_packets=110",
        "QUORUM_TRAFFIC marker=traffic-after phase=fresh guest=1 role=control slot=1 boot=11111111-2222-3333-4444-555555555555 network=0 iface=eth2 mac=02:46:43:00:01:00 ifindex=4 start=13.00 end=13.01 rx_bytes=111 tx_bytes=223 rx_packets=13 tx_packets=27",
        "QUORUM_TRAFFIC marker=traffic-after phase=fresh guest=1 role=control slot=1 boot=11111111-2222-3333-4444-555555555555 network=1 iface=eth0 mac=02:46:43:00:01:01 ifindex=2 start=13.01 end=13.01 rx_bytes=541 tx_bytes=197 rx_packets=60 tx_packets=24",
        "QUORUM_TRAFFIC marker=traffic-after phase=fresh guest=1 role=control slot=1 boot=11111111-2222-3333-4444-555555555555 network=2 iface=eth1 mac=02:46:43:00:01:02 ifindex=3 start=13.02 end=13.03 rx_bytes=900 tx_bytes=802 rx_packets=100 tx_packets=111",
    ];

    fn refuse(index: usize, from: &str, to: &str) {
        let mut lines = LINES;
        let changed = lines[index].replace(from, to);
        assert_ne!(changed, lines[index]);
        lines[index] = &changed;
        assert!(
            check(&lines, BOOT, "initial", false).is_err(),
            "accepted {changed}"
        );
    }

    #[test]
    fn reconciles_each_direction_and_allows_permuted_interface_names() {
        let expected = json!([
            {"network":0,"rx_bytes":11,"tx_bytes":23,"rx_packets":3,"tx_packets":7},
            {"network":1,"rx_bytes":41,"tx_bytes":47,"rx_packets":5,"tx_packets":9},
            {"network":2,"rx_bytes":0,"tx_bytes":2,"rx_packets":0,"tx_packets":1},
        ]);
        assert_eq!(
            check(&LINES, BOOT, "initial", false).unwrap().deltas,
            expected
        );
        let local = LINES.map(|line| {
            line.replace(
                "cohort=initial local_verify=0",
                "cohort=present local_verify=1",
            )
        });
        assert_eq!(
            check(&local.each_ref().map(String::as_str), BOOT, "present", true)
                .unwrap()
                .deltas,
            expected
        );
    }

    #[test]
    fn rejects_missing_repeated_reordered_or_malformed_rows() {
        assert!(check(&LINES[..8], BOOT, "initial", false).is_err());
        let mut extra = LINES.to_vec();
        extra.push(LINES[0]);
        assert!(check(&extra, BOOT, "initial", false).is_err());
        let mut repeated = LINES;
        repeated[7] = repeated[6];
        assert!(check(&repeated, BOOT, "initial", false).is_err());
        for (a, b) in [(0, 1), (3, 4), (5, 8)] {
            let mut reordered = LINES;
            reordered.swap(a, b);
            assert!(check(&reordered, BOOT, "initial", false).is_err());
        }
        refuse(0, "tx_packets=7", "tx_packets=7 extra=1");
        refuse(0, "tx_packets=7", "rx_packets=7");
        refuse(3, " ifindex=4", "");
        refuse(4, "phase=fresh", "phase=reopen");
        refuse(6, "role=control", "role=owner");
    }

    #[test]
    fn rejects_cross_boot_samples_and_changed_or_duplicated_identity() {
        refuse(6, BOOT, OTHER_BOOT);
        assert!(check(&LINES, OTHER_BOOT, "initial", false).is_err());
        let swapped = LINES.map(|line| {
            if line.starts_with("QUORUM_TRAFFIC marker=traffic-after ") {
                line.replace(BOOT, OTHER_BOOT)
            } else {
                line.to_owned()
            }
        });
        assert!(
            check(
                &swapped.each_ref().map(String::as_str),
                BOOT,
                "initial",
                false
            )
            .is_err()
        );
        refuse(6, "ifindex=4", "ifindex=5");
        refuse(7, "iface=eth0", "iface=eth2");
        refuse(4, "ifindex=2", "ifindex=4");
        refuse(6, "mac=02:46:43:00:01:00", "mac=02:46:43:00:01:02");
        refuse(6, "ifindex=4", "ifindex=0");
    }

    #[test]
    fn rejects_backward_overlapping_and_malformed_uptime() {
        refuse(3, "start=10.09", "start=10.11");
        refuse(4, "start=10.10", "start=10.09");
        refuse(6, "start=13.00", "start=10.11");
        refuse(3, "start=10.09", "start=10.9");
        refuse(3, "start=10.09", "start=184467440737095517.00");
    }

    #[test]
    fn checks_counter_resets_direction_swaps_and_reported_packet_deltas() {
        refuse(0, "rx_bytes=11 tx_bytes=23", "rx_bytes=23 tx_bytes=11");
        refuse(0, "rx_packets=3", "rx_packets=4");
        refuse(6, "tx_packets=27", "tx_packets=19");
        refuse(6, "rx_bytes=111", "rx_bytes=99");
        refuse(6, "rx_bytes=111", "rx_bytes=1000000000000000");
        refuse(0, "local_verify=0", "local_verify=1");
        refuse(1, "cohort=initial", "cohort=present");
        assert!(check(&LINES, BOOT, "unknown", false).is_err());
    }
}

//! Exact observed device activity per verified build.
use super::{DeviceDelta, decimal, invalid};
use std::{
    io::{self, Write},
    num::NonZeroU64,
};

pub(super) fn build_count(text: &str) -> io::Result<NonZeroU64> {
    decimal(text)
        .and_then(NonZeroU64::new)
        .ok_or_else(|| invalid("VERIFIED_BUILDS must be a positive unsigned decimal u64"))
}

pub(super) fn report(
    mut out: impl Write,
    delta: DeviceDelta,
    builds: NonZeroU64,
) -> io::Result<()> {
    let deltas = [
        ("reads", Some(delta.reads)),
        ("writes", Some(delta.writes)),
        ("read_bytes", Some(delta.read_bytes)),
        ("write_bytes", Some(delta.write_bytes)),
        ("flushes", delta.flushes),
        ("busy_ms", Some(delta.busy_ms)),
        ("weighted_ms", Some(delta.weighted_ms)),
    ];
    // Decimal strings keep u64 measurements exact in JSON readers that
    // otherwise use floating point for all numbers. Keys are fixed literals.
    write!(
        out,
        "{{\"schema\":\"forge-disk-window-v1\",\"verified_builds\":\"{builds}\",\"delta\":{{"
    )?;
    let mut separator = "";
    for (name, value) in deltas {
        write!(out, "{separator}\"{name}\":")?;
        match value {
            Some(value) => write!(out, "\"{value}\"")?,
            None => write!(out, "null")?,
        }
        separator = ",";
    }
    write!(out, "}},\"per_verified_build\":{{")?;
    let mut separator = "";
    for (name, value) in deltas {
        write!(out, "{separator}\"{name}\":")?;
        match value {
            Some(value) => write!(
                out,
                "{{\"numerator\":\"{value}\",\"denominator\":\"{builds}\"}}"
            )?,
            None => write!(out, "null")?,
        }
        separator = ",";
    }
    writeln!(out, "}}}}")?;
    out.flush()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FIELDS, IN_FLIGHT, SECTOR_BYTES, Snapshot, device_delta, snapshot};

    fn deltas(before: Snapshot, after: Snapshot) -> io::Result<DeviceDelta> {
        device_delta(before, after, true)
    }

    const IDLE: &str = "0 0 0 0 0 0 0 0 0 0 0";

    fn parse(row: &str) -> Snapshot {
        snapshot(row.as_bytes(), true).unwrap()
    }

    fn output(metrics: DeviceDelta, builds: &str) -> String {
        let mut output = Vec::new();
        report(&mut output, metrics, build_count(builds).unwrap()).unwrap();
        String::from_utf8(output).unwrap()
    }

    #[test]
    fn modern_snapshot_counts_device_work_with_exact_build_ratios() {
        let before = parse("10 1 100 20 20 2 200 40 0 50 60 3 4 5 6 7 8");
        let after = parse("  14\t2 103 29 29 3 210 56 0 62 83 4 6 8 10 9 11\n");
        let text = output(deltas(before, after).unwrap(), "3");
        assert_eq!(
            text,
            concat!(
                "{\"schema\":\"forge-disk-window-v1\",\"verified_builds\":\"3\",\"delta\":{",
                "\"reads\":\"4\",\"writes\":\"9\",\"read_bytes\":\"1536\",\"write_bytes\":\"5120\",",
                "\"flushes\":\"2\",\"busy_ms\":\"12\",\"weighted_ms\":\"23\"},",
                "\"per_verified_build\":{",
                "\"reads\":{\"numerator\":\"4\",\"denominator\":\"3\"},",
                "\"writes\":{\"numerator\":\"9\",\"denominator\":\"3\"},",
                "\"read_bytes\":{\"numerator\":\"1536\",\"denominator\":\"3\"},",
                "\"write_bytes\":{\"numerator\":\"5120\",\"denominator\":\"3\"},",
                "\"flushes\":{\"numerator\":\"2\",\"denominator\":\"3\"},",
                "\"busy_ms\":{\"numerator\":\"12\",\"denominator\":\"3\"},",
                "\"weighted_ms\":{\"numerator\":\"23\",\"denominator\":\"3\"}}}\n",
            )
        );
    }

    #[test]
    fn legacy_widths_report_unknown_flushes_instead_of_zero() {
        for (suffix, flush_observed) in [("", false), (" 0 0 0 0", false), (" 0 0 0 0 0 0", true)] {
            let row = format!("{IDLE}{suffix}");
            let text = output(deltas(parse(&row), parse(&row)).unwrap(), "1");
            let unknown = text.matches("\"flushes\":null").count();
            assert_eq!(unknown, if flush_observed { 0 } else { 2 });
            if flush_observed {
                assert!(text.contains("\"flushes\":\"0\""));
            }
        }
    }

    #[test]
    fn rejects_invalid_snapshots_resets_and_unfinished_boundaries() {
        for row in [
            "",
            "0 0 0",
            "0 0 0 0 0 0 0 0 0 0 0 0",
            "0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0",
            "vda 0 0 0 0 0 0 0 0 0 0 0",
            "0 0 0 0 +1 0 0 0 0 0 0",
            "0 0 0 0 -1 0 0 0 0 0 0",
            "0 0 0 0\x0c0 0 0 0 0 0 0",
            "0 0 18446744073709551616 0 0 0 0 0 0 0 0",
            "0 0 0 0 0 0 0 0 0 0 0\n\n",
        ] {
            assert!(snapshot(row.as_bytes(), true).is_err(), "accepted {row:?}");
        }
        assert!(snapshot(io::repeat(b' '), true).is_err());
        assert!(snapshot(&[0xff][..], true).is_err());
        assert!(deltas(parse(IDLE), parse(&format!("{IDLE} 0 0 0 0"))).is_err());

        let modern = format!("{IDLE} 0 0 0 0 0 0");
        for (index, name) in FIELDS.into_iter().enumerate() {
            let mut above = parse(&modern);
            above.counters[index] = 1;
            let error = deltas(above, parse(&modern)).unwrap_err();
            if index == IN_FLIGHT {
                assert!(error.to_string().contains("in flight"));
                let mut after = parse(&modern);
                after.counters[index] = 1;
                assert!(deltas(parse(&modern), after).is_err());
            } else {
                assert!(error.to_string().contains(name));
            }
        }
        for count in ["0", "", "-1", "1.5", "18446744073709551616"] {
            assert!(build_count(count).is_err());
        }
    }

    #[test]
    fn scales_only_the_delta_and_refuses_unrepresentable_bytes() {
        let mut before = parse(IDLE);
        before.counters[2] = u64::MAX - 1;
        let mut after = parse(IDLE);
        after.counters[2] = u64::MAX;
        after.counters[4] = u64::MAX;
        let text = output(deltas(before, after).unwrap(), "18446744073709551615");
        assert!(text.contains("\"read_bytes\":\"512\""));
        assert!(text.contains(
            "\"writes\":{\"numerator\":\"18446744073709551615\",\"denominator\":\"18446744073709551615\"}"
        ));

        for index in [2, 6] {
            let mut overflow = parse(IDLE);
            overflow.counters[index] = u64::MAX / SECTOR_BYTES + 1;
            assert!(deltas(parse(IDLE), overflow).is_err());
        }
    }
}

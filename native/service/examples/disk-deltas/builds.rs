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

fn metrics(delta: &DeviceDelta) -> [(&'static str, Option<u64>); 7] {
    [
        ("reads", Some(delta.reads)),
        ("writes", Some(delta.writes)),
        ("read_bytes", Some(delta.read_bytes)),
        ("write_bytes", Some(delta.write_bytes)),
        ("flushes", delta.flushes),
        ("busy_ms", Some(delta.busy_ms)),
        ("weighted_ms", Some(delta.weighted_ms)),
    ]
}

// Decimal strings keep u64 measurements exact in JSON readers that use
// floating point for all numbers. Keys are fixed literals.
fn activity(
    mut out: impl Write,
    delta: &DeviceDelta,
    builds: Option<NonZeroU64>,
) -> io::Result<()> {
    let deltas = metrics(delta);
    write!(out, "\"delta\":{{")?;
    for (index, (name, value)) in deltas.into_iter().enumerate() {
        if index != 0 {
            write!(out, ",")?;
        }
        write!(out, "\"{name}\":")?;
        match value {
            Some(value) => write!(out, "\"{value}\"")?,
            None => write!(out, "null")?,
        }
    }
    write!(out, "}},\"per_verified_build\":{{")?;
    for (index, (name, value)) in deltas.into_iter().enumerate() {
        if index != 0 {
            write!(out, ",")?;
        }
        write!(out, "\"{name}\":")?;
        match value.zip(builds) {
            Some((value, builds)) => write!(
                out,
                "{{\"numerator\":\"{value}\",\"denominator\":\"{builds}\"}}"
            )?,
            None => write!(out, "null")?,
        }
    }
    write!(out, "}}")
}

pub(super) fn report(
    mut out: impl Write,
    delta: DeviceDelta,
    builds: NonZeroU64,
) -> io::Result<()> {
    write!(
        out,
        "{{\"schema\":\"forge-disk-window-v1\",\"verified_builds\":\"{builds}\","
    )?;
    activity(&mut out, &delta, Some(builds))?;
    writeln!(out, "}}")?;
    out.flush()
}

// Keep this in the existing module so the standard-library-only Bazel
// target and the offline workspace's explicit file list still build it.
pub(super) mod outage {
    use super::{DeviceDelta, activity, decimal, invalid, metrics};
    use crate::{device_delta, saved, snapshot};
    use std::{
        io::{self, Read, Write},
        num::NonZeroU64,
        path::Path,
    };

    const SCHEMA: &str = "forge-disk-outage-v1";
    const LIMIT: u64 = 8192;
    const PHASES: [&str; 4] = ["warm", "outage", "rebuild", "refill"];

    struct Window<'a> {
        outcome: &'a str,
        elapsed: u64,
        artifact: Option<&'a str>,
        delta: DeviceDelta,
    }

    fn hex(byte: u8) -> bool {
        matches!(byte, b'0'..=b'9' | b'a'..=b'f')
    }

    fn boot_id(value: &str) -> bool {
        value.len() == 36
            && value.bytes().enumerate().all(|(index, byte)| match index {
                8 | 13 | 18 | 23 => byte == b'-',
                _ => hex(byte),
            })
            && value.bytes().any(|byte| !matches!(byte, b'0' | b'-'))
    }

    fn device_name(value: &str) -> bool {
        (1..=32).contains(&value.len())
            && value.as_bytes()[0].is_ascii_alphanumeric()
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    }

    fn artifact<'a>(outcome: &str, hash: &'a str) -> io::Result<Option<&'a str>> {
        match outcome {
            "verified" if hash.len() == 64 && hash.bytes().all(hex) => Ok(Some(hash)),
            "failed" | "unavailable" if hash == "-" => Ok(None),
            _ => Err(invalid(
                "expected a verified artifact digest or a failed outcome without one",
            )),
        }
    }

    fn elapsed_ms(text: &str) -> io::Result<u64> {
        decimal(text)
            .filter(|&value| value != 0 && !text.starts_with('0'))
            .ok_or_else(|| invalid("expected positive canonical elapsed milliseconds"))
    }

    fn difference(mut out: impl Write, pair: Option<(&Window<'_>, &Window<'_>)>) -> io::Result<()> {
        let Some((warm, other)) = pair else {
            return write!(out, "null");
        };
        let elapsed = i128::from(other.elapsed) - i128::from(warm.elapsed);
        write!(out, "{{\"elapsed_ms\":\"{elapsed}\"")?;
        for ((name, after), (_, before)) in
            metrics(&other.delta).into_iter().zip(metrics(&warm.delta))
        {
            write!(out, ",\"{name}\":")?;
            match after.zip(before) {
                Some((after, before)) => {
                    write!(out, "\"{}\"", i128::from(after) - i128::from(before))?
                }
                None => write!(out, "null")?,
            }
        }
        write!(out, "}}")
    }

    /// One declared boot/device, then exactly four completed observation
    /// windows in phase order. Each row uses tabs between columns and
    /// spaces inside its two saved block-stat rows. No paths are embedded.
    pub(crate) fn summarize(input: impl Read, mut out: impl Write) -> io::Result<()> {
        let mut text = String::new();
        input.take(LIMIT + 1).read_to_string(&mut text)?;
        if text.len() as u64 > LIMIT || !text.ends_with('\n') || text.contains('\r') {
            return Err(invalid(
                "expected an LF-terminated outage capture of at most 8192 bytes",
            ));
        }
        let mut rows = text.split_terminator('\n');
        let mut header = rows.next().unwrap_or_default().split('\t');
        let (Some(SCHEMA), Some(boot), Some(device), None) =
            (header.next(), header.next(), header.next(), header.next())
        else {
            return Err(invalid("expected outage schema, boot ID and device header"));
        };
        if !boot_id(boot) || !device_name(device) {
            return Err(invalid("invalid outage boot ID or block device name"));
        }

        let mut windows = Vec::with_capacity(PHASES.len());
        let mut previous_after = None;
        for expected in PHASES {
            let row = rows
                .next()
                .ok_or_else(|| invalid(format!("missing {expected} window")))?;
            let mut fields = row.split('\t');
            let (
                Some(phase),
                Some(outcome),
                Some(elapsed),
                Some(hash),
                Some(before),
                Some(after),
                None,
            ) = (
                fields.next(),
                fields.next(),
                fields.next(),
                fields.next(),
                fields.next(),
                fields.next(),
                fields.next(),
            )
            else {
                return Err(invalid(format!("expected six fields in {expected} window")));
            };
            if phase != expected {
                return Err(invalid(format!("expected {expected} window, got {phase}")));
            }
            let before = snapshot(before.as_bytes(), true)?;
            let after = snapshot(after.as_bytes(), true)?;
            let delta = device_delta(before, after, true)?;
            if let Some(previous) = previous_after {
                // Check continuity without charging the gaps to either phase.
                device_delta(previous, before, true)?;
            }
            previous_after = Some(after);
            windows.push(Window {
                outcome,
                elapsed: elapsed_ms(elapsed)?,
                artifact: artifact(outcome, hash)?,
                delta,
            });
        }
        let trial_outcome = match rows.next() {
            Some("trial\tpassed") => "passed",
            Some("trial\tfailed") => "failed",
            _ => return Err(invalid("expected a terminal trial outcome")),
        };
        if rows.next().is_some() {
            return Err(invalid("unexpected outage capture rows"));
        }
        let passed = trial_outcome == "passed";
        let [warm, _, rebuild, refill] = windows.as_slice() else {
            return Err(invalid("invalid outage window count"));
        };
        let mut compared = windows.iter().filter_map(|window| window.artifact);
        if let Some(first) = compared.next()
            && compared.any(|hash| hash != first)
        {
            return Err(invalid("verified artifact digests disagree"));
        }

        let verified = windows
            .iter()
            .filter(|window| window.artifact.is_some())
            .count();
        let unavailable = windows
            .iter()
            .filter(|window| window.outcome == "unavailable")
            .count();
        let attempted = PHASES.len();
        if passed && verified != attempted {
            return Err(invalid("a passed trial requires four verified builds"));
        }
        write!(
            out,
            "{{\"schema\":\"{SCHEMA}\",\"boot_id\":\"{boot}\",\"device\":\"{device}\",\"trial_outcome\":\"{trial_outcome}\",\"attempted_builds\":\"{attempted}\",\"verified_builds\":\"{verified}\",\"failed_builds\":\"{}\",\"unavailable_builds\":\"{unavailable}\",\"phases\":{{",
            attempted - verified,
        )?;
        for (index, (phase, window)) in PHASES.into_iter().zip(&windows).enumerate() {
            if index != 0 {
                write!(out, ",")?;
            }
            let verified = window.artifact.is_some() as u64;
            write!(
                out,
                "\"{phase}\":{{\"outcome\":\"{}\",\"elapsed_ms\":\"{}\",\"artifact_sha256\":",
                window.outcome, window.elapsed,
            )?;
            match window.artifact {
                Some(hash) => write!(out, "\"{hash}\"")?,
                None => write!(out, "null")?,
            }
            write!(out, ",\"verified_builds\":\"{verified}\",")?;
            let denominator = NonZeroU64::new(verified).filter(|_| passed);
            activity(&mut out, &window.delta, denominator)?;
            write!(out, "}}")?;
        }
        write!(out, "}},\"minus_warm\":{{\"rebuild\":")?;
        difference(&mut out, passed.then_some((warm, rebuild)))?;
        write!(out, ",\"refill\":")?;
        difference(&mut out, passed.then_some((warm, refill)))?;
        writeln!(out, "}}}}")?;
        out.flush()
    }

    pub(crate) fn run(path: &Path) -> io::Result<()> {
        let input = saved::open(path, "expected a regular outage capture file")?;
        summarize(input, io::stdout().lock())
    }
}

#[cfg(test)]
mod outage_tests {
    use super::outage;

    const BOOT: &str = "00000000-0000-4000-8000-000000000001";
    const HASH: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const FIRST: &str = "0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0";
    const WARM: &str = "1 0 2 0 2 0 3 0 0 7 9 0 0 0 0 1 0";
    const OUTAGE: &str = "1 0 2 0 5 0 7 0 0 10 15 0 0 0 0 3 0";
    const REBUILD: &str = "2 0 5 0 6 0 11 0 0 21 31 0 0 0 0 3 0";
    const REFILL: &str = "2 0 5 0 9 0 16 0 0 29 45 0 0 0 0 5 0";

    fn capture() -> String {
        format!(
            "forge-disk-outage-v1\t{BOOT}\tvdb\n\
             warm\tverified\t12\t{HASH}\t{FIRST}\t{WARM}\n\
             outage\tverified\t34\t{HASH}\t{WARM}\t{OUTAGE}\n\
             rebuild\tverified\t46\t{HASH}\t{OUTAGE}\t{REBUILD}\n\
             refill\tverified\t28\t{HASH}\t{REBUILD}\t{REFILL}\n\
             trial\tpassed\n"
        )
    }

    fn evaluate(input: &str) -> std::io::Result<String> {
        let mut out = Vec::new();
        let result = outage::summarize(input.as_bytes(), &mut out);
        if result.is_err() {
            assert!(out.is_empty(), "invalid input published evidence");
        }
        result.map(|()| String::from_utf8(out).unwrap())
    }

    fn failed() -> String {
        capture().replace("trial\tpassed", "trial\tfailed").replace(
            &format!("outage\tverified\t34\t{HASH}"),
            "outage\tunavailable\t34\t-",
        )
    }

    #[test]
    fn passed_trial_reports_verified_windows_and_exact_differences() {
        let text = evaluate(&capture()).unwrap();
        assert!(text.contains(r#""trial_outcome":"passed""#));
        assert!(text.contains(r#""attempted_builds":"4","verified_builds":"4","failed_builds":"0","unavailable_builds":"0""#));
        assert!(text.contains(r#""writes":{"numerator":"2","denominator":"1"}"#));
        assert!(text.contains(r#""minus_warm":{"rebuild":{"elapsed_ms":"34","reads":"0","writes":"-1","read_bytes":"512","write_bytes":"512","flushes":"-1","busy_ms":"4","weighted_ms":"7"},"refill":{"elapsed_ms":"16","reads":"-1","writes":"1","read_bytes":"-1024","write_bytes":"1024","flushes":"1","busy_ms":"1","weighted_ms":"5"}}"#));
    }

    #[test]
    fn failed_trial_retains_all_raw_counters_without_ratios_or_comparisons() {
        for input in [
            failed(),
            capture().replace("trial\tpassed", "trial\tfailed"),
        ] {
            let text = evaluate(&input).unwrap();
            assert!(text.contains(r#""trial_outcome":"failed""#));
            assert!(text.contains(r#""delta":{"reads":"1","writes":"2","read_bytes":"1024","write_bytes":"1536","flushes":"1","busy_ms":"7","weighted_ms":"9"}"#));
            assert!(text.contains(r#""delta":{"reads":"0","writes":"3","read_bytes":"0","write_bytes":"2048","flushes":"2","busy_ms":"3","weighted_ms":"6"}"#));
            assert_eq!(text.matches(r#""per_verified_build":{"reads":null,"writes":null,"read_bytes":null,"write_bytes":null,"flushes":null,"busy_ms":null,"weighted_ms":null}"#).count(), 4);
            assert!(text.contains(r#""minus_warm":{"rebuild":null,"refill":null}"#));
        }
        let text = evaluate(&failed()).unwrap();
        assert!(text.contains(r#""attempted_builds":"4","verified_builds":"3","failed_builds":"1","unavailable_builds":"1""#));
    }

    #[test]
    fn zero_successes_and_legacy_flush_counters_stay_unknown() {
        let input = failed()
            .replace("\tverified\t", "\tfailed\t")
            .replace(HASH, "-");
        let text = evaluate(&input).unwrap();
        assert!(
            text.contains(r#""verified_builds":"0","failed_builds":"4","unavailable_builds":"1""#)
        );
        assert!(text.contains(r#""minus_warm":{"rebuild":null,"refill":null}"#));

        let older = [FIRST, WARM, OUTAGE, REBUILD, REFILL]
            .into_iter()
            .fold(capture(), |text, row| {
                text.replace(row, &row.split(' ').take(11).collect::<Vec<_>>().join(" "))
            });
        let text = evaluate(&older).unwrap();
        assert_eq!(text.matches(r#""flushes":null"#).count(), 10);
    }

    #[test]
    fn rejects_incomparable_or_corrupt_capture_before_writing() {
        let bad_hash = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let cases = [
            capture().replacen(HASH, bad_hash, 1),
            failed().replace("unavailable\t34\t-", &format!("unavailable\t34\t{HASH}")),
            capture().replace(
                &format!("outage\tverified\t34\t{HASH}"),
                &format!("outage\tverified\t34\t{bad_hash}"),
            ),
            failed().replace("trial\tfailed", "trial\tpassed"),
            capture().replace("trial\tpassed\n", ""),
            capture().replace("trial\tpassed", "trial\tpassed\textra"),
            capture().replace("trial\tpassed", "trial\tunknown"),
            format!("{}trial\tfailed\n", capture()),
            failed()
                .lines()
                .filter(|line| !line.starts_with("refill\t"))
                .collect::<Vec<_>>()
                .join("\n")
                + "\n",
            capture().replace("refill\tverified", "rebuild\tverified"),
            capture().replace("verified\t12", "verified\t012"),
            capture().replace("\tvdb\n", "\t../vdb\n"),
            capture().replace(BOOT, "unknown"),
            capture().replacen(FIRST, "0 0 0 0 0 0 0 0 1 0 0 0 0 0 0 0 0", 1),
            capture().replacen(
                &format!("\t{OUTAGE}\t{REBUILD}"),
                &format!("\t{FIRST}\t{REBUILD}"),
                1,
            ),
            capture().trim_end_matches('\n').to_string(),
            format!("{}{}", capture(), "x".repeat(8192)),
        ];
        for input in cases {
            assert!(evaluate(&input).is_err(), "accepted invalid capture");
        }
    }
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

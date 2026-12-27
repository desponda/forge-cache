//! Summarize saved Linux whole-device block-stat rows per verified build.
//! Capture both rows on the same device and boot, with no I/O in flight
//! at the boundaries. Includes all activity on that device in the window.

#![forbid(unsafe_code)]

use std::{
    env,
    fs::{self, File},
    io::{self, Read, Write},
    num::NonZeroU64,
    path::Path,
    process::ExitCode,
};

const USAGE: &str = "usage: disk-window BEFORE AFTER VERIFIED_BUILDS";
const MAX_SNAPSHOT_BYTES: u64 = 1024;
const SECTOR_BYTES: u64 = 512;
const IN_FLIGHT: usize = 8;
const FIELDS: [&str; 17] = [
    "reads_completed",
    "reads_merged",
    "sectors_read",
    "read_ms",
    "writes_completed",
    "writes_merged",
    "sectors_written",
    "write_ms",
    "in_flight",
    "io_ticks",
    "weighted_io_ms",
    "discards_completed",
    "discards_merged",
    "sectors_discarded",
    "discard_ms",
    "flushes_completed",
    "flush_ms",
];

#[derive(Debug)]
struct Snapshot {
    count: usize,
    counters: [u64; FIELDS.len()],
}

type Metrics = [(&'static str, Option<u64>); 7];

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn decimal(text: &str) -> Option<u64> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn snapshot(reader: impl Read) -> io::Result<Snapshot> {
    let mut text = String::new();
    reader
        .take(MAX_SNAPSHOT_BYTES + 1)
        .read_to_string(&mut text)?;
    if text.len() as u64 > MAX_SNAPSHOT_BYTES {
        return Err(invalid("snapshot exceeds 1024 bytes"));
    }
    let mut lines = text.lines();
    let row = lines.next().ok_or_else(|| invalid("empty snapshot"))?;
    if lines.next().is_some() {
        return Err(invalid("expected exactly one block-stat row"));
    }
    let mut count = 0;
    let mut counters = [0; FIELDS.len()];
    for field in row.split([' ', '\t']).filter(|field| !field.is_empty()) {
        let name = FIELDS
            .get(count)
            .ok_or_else(|| invalid("snapshot has more than 17 fields"))?;
        counters[count] = decimal(field)
            .ok_or_else(|| invalid(format!("invalid unsigned decimal counter {name}")))?;
        count += 1;
    }
    if !matches!(count, 11 | 15 | 17) {
        return Err(invalid(format!(
            "expected 11, 15 or 17 counters, got {count}"
        )));
    }
    Ok(Snapshot { count, counters })
}

fn load(path: &Path) -> io::Result<Snapshot> {
    let load = || {
        if !fs::symlink_metadata(path)?.is_file() {
            return Err(invalid("expected a regular saved snapshot file"));
        }
        let file = File::open(path)?;
        if !file.metadata()?.is_file() {
            return Err(invalid("expected a regular saved snapshot file"));
        }
        snapshot(file)
    };
    load().map_err(|error| io::Error::new(error.kind(), format!("{}: {error}", path.display())))
}

fn deltas(before: Snapshot, after: Snapshot) -> io::Result<Metrics> {
    if before.count != after.count {
        return Err(invalid("snapshot counter widths differ"));
    }
    if before.counters[IN_FLIGHT] != 0 || after.counters[IN_FLIGHT] != 0 {
        return Err(invalid("both snapshots must have zero I/O in flight"));
    }

    let mut delta = [0; FIELDS.len()];
    for (index, &name) in FIELDS[..before.count].iter().enumerate() {
        delta[index] = after.counters[index]
            .checked_sub(before.counters[index])
            .ok_or_else(|| invalid(format!("{name} decreased between snapshots")))?;
    }
    let bytes = |index: usize| {
        delta[index]
            .checked_mul(SECTOR_BYTES)
            .ok_or_else(|| invalid(format!("{} byte delta overflows u64", FIELDS[index])))
    };
    Ok([
        ("reads", Some(delta[0])),
        ("writes", Some(delta[4])),
        ("read_bytes", Some(bytes(2)?)),
        ("write_bytes", Some(bytes(6)?)),
        ("flushes", (before.count == 17).then_some(delta[15])),
        ("busy_ms", Some(delta[9])),
        ("weighted_ms", Some(delta[10])),
    ])
}

fn build_count(text: &str) -> io::Result<NonZeroU64> {
    decimal(text)
        .and_then(NonZeroU64::new)
        .ok_or_else(|| invalid("VERIFIED_BUILDS must be a positive unsigned decimal u64"))
}

fn report(mut out: impl Write, deltas: Metrics, builds: NonZeroU64) -> io::Result<()> {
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

fn run() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let (Some(before), Some(after), Some(builds), None) =
        (args.next(), args.next(), args.next(), args.next())
    else {
        return Err(invalid(USAGE));
    };
    let builds = build_count(builds.to_str().unwrap_or_default())?;
    let delta = deltas(load(Path::new(&before))?, load(Path::new(&after))?)?;
    report(io::stdout().lock(), delta, builds)
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("disk-window: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const IDLE: &str = "0 0 0 0 0 0 0 0 0 0 0";

    fn parse(row: &str) -> Snapshot {
        snapshot(row.as_bytes()).unwrap()
    }

    fn output(metrics: Metrics, builds: &str) -> String {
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
            "0 0 18446744073709551616 0 0 0 0 0 0 0 0",
            "0 0 0 0 0 0 0 0 0 0 0\n\n",
        ] {
            assert!(snapshot(row.as_bytes()).is_err(), "accepted {row:?}");
        }
        assert!(snapshot(io::repeat(b' ')).is_err());
        assert!(snapshot(&[0xff][..]).is_err());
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

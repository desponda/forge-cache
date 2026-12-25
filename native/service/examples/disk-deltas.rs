//! Compare saved Linux whole-device `/sys/class/block/<device>/stat` rows.
//! Usage: disk-deltas BEFORE AFTER LOGICAL_BYTES
//! Both snapshots must come from the same device without a reset in between.
//! The result aggregates traffic at that block device, including unrelated I/O.
//! Linux accounts sectors in 512-byte units regardless of device block size.
//! It cannot establish per-process attribution, media writes or durability.
//! A zero logical byte denominator reports null write amplification.

use std::{
    env,
    fs::{self, File},
    io::{self, Read, Write},
    num::NonZeroU64,
    path::Path,
    process::ExitCode,
};

const SECTOR_BYTES: u64 = 512;
const MAX_SNAPSHOT_BYTES: u64 = 1024;
const READ_SECTORS: usize = 2;
const WRITE_SECTORS: usize = 6;
const IN_FLIGHT: usize = 8;
const FLUSHES: usize = 15;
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
    "io_ms",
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

#[derive(Debug, PartialEq)]
struct Delta {
    read_bytes: u64,
    write_bytes: u64,
    flushes: Option<u64>,
    logical_bytes: u64,
    write_amplification: Option<f64>,
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn decimal(text: &str) -> Option<u64> {
    if text.is_empty() || !text.bytes().all(|c| c.is_ascii_digit()) {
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
        return Err(invalid("expected exactly one block stat row"));
    }
    let mut count = 0;
    let mut counters = [0; FIELDS.len()];
    for value in row.split_ascii_whitespace() {
        let name = FIELDS
            .get(count)
            .ok_or_else(|| invalid("snapshot has more than 17 fields"))?;
        counters[count] = decimal(value)
            .ok_or_else(|| invalid(format!("invalid unsigned decimal counter {name}")))?;
        count += 1;
    }
    // The original layout has 11 fields. Discard added four and flush added two.
    if !matches!(count, 11 | 15 | 17) {
        return Err(invalid(format!(
            "expected 11, 15 or 17 fields, got {count}"
        )));
    }
    Ok(Snapshot { count, counters })
}

fn load(path: &Path) -> io::Result<Snapshot> {
    let load = || {
        // Refuse devices, pipes and symlinks. Inputs are saved local snapshots.
        if !fs::symlink_metadata(path)?.is_file() {
            return Err(invalid("expected a regular snapshot file"));
        }
        snapshot(File::open(path)?)
    };
    load().map_err(|error| io::Error::new(error.kind(), format!("{}: {error}", path.display())))
}

fn delta(before: Snapshot, after: Snapshot, logical_bytes: u64) -> io::Result<Delta> {
    if before.count != after.count {
        return Err(invalid("snapshot layouts differ"));
    }

    let mut counts = [0; FIELDS.len()];
    for (index, &name) in FIELDS[..before.count].iter().enumerate() {
        if index == IN_FLIGHT {
            continue; // In-flight I/O is a gauge, including when it falls to zero.
        }
        counts[index] = after.counters[index]
            .checked_sub(before.counters[index])
            .ok_or_else(|| invalid(format!("{name} decreased between snapshots")))?;
    }
    let to_bytes = |sectors: u64, name| {
        sectors
            .checked_mul(SECTOR_BYTES)
            .ok_or_else(|| invalid(format!("{name} byte delta overflows u64")))
    };
    let read_bytes = to_bytes(counts[READ_SECTORS], "read")?;
    let write_bytes = to_bytes(counts[WRITE_SECTORS], "write")?;
    Ok(Delta {
        read_bytes,
        write_bytes,
        flushes: (before.count > FLUSHES).then_some(counts[FLUSHES]),
        logical_bytes,
        write_amplification: NonZeroU64::new(logical_bytes)
            .map(|logical| write_bytes as f64 / logical.get() as f64),
    })
}

fn optional_number(value: Option<impl ToString>) -> String {
    value.map_or_else(|| "null".into(), |number| number.to_string())
}

fn run() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let (Some(before), Some(after), Some(logical), None) =
        (args.next(), args.next(), args.next(), args.next())
    else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: disk-deltas BEFORE AFTER LOGICAL_BYTES",
        ));
    };
    let logical = logical.to_str().and_then(decimal).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "LOGICAL_BYTES must be an unsigned decimal u64",
        )
    })?;
    let result = delta(load(Path::new(&before))?, load(Path::new(&after))?, logical)?;
    writeln!(
        io::stdout().lock(),
        "{{\"read_bytes\":{},\"write_bytes\":{},\"flushes\":{},\"logical_bytes\":{},\"write_amplification\":{}}}",
        result.read_bytes,
        result.write_bytes,
        optional_number(result.flushes),
        result.logical_bytes,
        optional_number(result.write_amplification),
    )
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("disk-deltas: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Snapshot {
        snapshot(text.as_bytes()).unwrap()
    }

    #[test]
    fn modern_layout_uses_512_byte_sectors_and_allows_a_falling_gauge() {
        let before = parse("1 0 100 20 2 0 200 30 3 40 50 4 5 6 7 8 9");
        let after = parse(" 2 0 103 24 4 0 210 35 0 44 60 4 5 6 7 10 11\r\n");
        assert_eq!(
            delta(before, after, 2048).unwrap(),
            Delta {
                read_bytes: 1536,
                write_bytes: 5120,
                flushes: Some(2),
                logical_bytes: 2048,
                write_amplification: Some(2.5),
            }
        );
    }

    #[test]
    fn legacy_layouts_distinguish_missing_flushes_from_zero() {
        for row in ["0 0 0 0 0 0 0 0 0 0 0", "0 0 0 0 0 0 0 0 0 0 0 0 0 0 0"] {
            let idle = delta(parse(row), parse(row), 0).unwrap();
            assert_eq!((idle.flushes, idle.write_amplification), (None, None));
        }
        let row = "0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0";
        let idle = delta(parse(row), parse(row), 1).unwrap();
        assert_eq!(
            (idle.flushes, idle.write_amplification),
            (Some(0), Some(0.0))
        );
    }

    #[test]
    fn rejects_bad_rows_and_counter_values() {
        for row in [
            "",
            "0 0 0 0",
            "0 0 0 0 0 0 0 0 0 0 0 0",
            "0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0",
            "0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0",
            "-1 0 0 0 0 0 0 0 0 0 0",
            "+1 0 0 0 0 0 0 0 0 0 0",
            "0 0 0 0 0 0 0 0 0 nope 0",
            "0 0 18446744073709551616 0 0 0 0 0 0 0 0",
            "0 0 0 0 0 0 0 0 0 0 0\n0",
        ] {
            assert!(snapshot(row.as_bytes()).is_err(), "accepted {row:?}");
        }
        assert!(snapshot(&[0xff][..]).is_err());
        assert!(snapshot(io::repeat(b' ')).is_err());
    }

    #[test]
    fn rejects_layout_changes_and_regressions_in_cumulative_fields() {
        let row = "0 0 0 0 0 0 0 0 0 0 0";
        assert!(delta(parse(row), parse(&format!("{row} 0 0 0 0")), 1).is_err());
        for index in [READ_SECTORS, WRITE_SECTORS, 14, FLUSHES, 16] {
            let mut before = parse(&format!("{row} 0 0 0 0 0 0"));
            let after = parse(&format!("{row} 0 0 0 0 0 0"));
            before.counters[index] = 1;
            let error = delta(before, after, 1).unwrap_err();
            assert!(error.to_string().contains(FIELDS[index]));
        }
    }

    #[test]
    fn subtracts_before_scaling_and_checks_byte_overflow() {
        let before = parse("0 0 18446744073709551614 0 0 0 18446744073709551613 0 0 0 0");
        let after = parse("0 0 18446744073709551615 0 0 0 18446744073709551615 0 0 0 0");
        let result = delta(before, after, 512).unwrap();
        assert_eq!((result.read_bytes, result.write_bytes), (512, 1024));

        let zero = "0 0 0 0 0 0 0 0 0 0 0";
        let overflow = u64::MAX / SECTOR_BYTES + 1;
        for row in [
            format!("0 0 {overflow} 0 0 0 0 0 0 0 0"),
            format!("0 0 0 0 0 0 {overflow} 0 0 0 0"),
        ] {
            assert!(delta(parse(zero), parse(&row), 1).is_err());
        }
    }
}

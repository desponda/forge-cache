//! Reconcile resource totals from the seven saved node logs of a one-to-two
//! group expansion. Usage: guest-expansion-cost EXPANSION_LOG_DIRECTORY
//!
//! The router is node 1, the original owners are nodes 2–4, and the incoming
//! owners are nodes 5–7. The totals retain the runner's sampling scope.
//! This reader does not verify measurement boundaries or infer physical I/O.

use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    env,
    fs::{self, File},
    io::{self, Read},
    path::Path,
};

#[allow(dead_code)]
#[path = "support/guest_evidence.rs"]
mod guest_evidence;

#[allow(dead_code)]
#[path = "guest-cost/input.rs"]
mod input;
#[path = "guest-cost/usage.rs"]
mod usage;

use input::{invalid, number, require, text};

const MAX_LOG_BYTES: u64 = 64 << 10;

struct Sample {
    boot: String,
    usage: Value,
    disk: Value,
}

fn read_log(path: &Path) -> io::Result<String> {
    require(
        fs::symlink_metadata(path)?.is_file(),
        "expected a regular node log",
    )?;
    #[cfg(target_os = "linux")]
    let file = {
        use rustix::fs::{Mode, OFlags, open};
        File::from(open(
            path,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOFOLLOW,
            Mode::empty(),
        )?)
    };
    #[cfg(not(target_os = "linux"))]
    let file = File::open(path)?;
    require(file.metadata()?.is_file(), "expected a regular node log")?;
    let mut log = String::new();
    file.take(MAX_LOG_BYTES + 1).read_to_string(&mut log)?;
    require(log.len() as u64 <= MAX_LOG_BYTES, "node log exceeds 64 KiB")?;
    Ok(log)
}

fn sample(log: &str, guest: usize) -> io::Result<Sample> {
    let mut identities = log.lines().filter(|line| line.starts_with("id="));
    let id = format!("id={guest} groups=2 boot=");
    let boot = identities
        .next()
        .and_then(|line| line.strip_prefix(&id))
        .filter(|boot| guest_evidence::valid_boot_id(boot))
        .ok_or_else(|| invalid("missing or invalid guest identity"))?;
    require(identities.next().is_none(), "duplicate guest identity")?;

    let mut lines = log.lines().filter(|line| !line.is_empty());
    require(
        lines.next_back() == Some("FORGE_VM_EXIT=0"),
        "missing clean guest exit",
    )?;
    let mut process = None;
    let mut disk = None;
    let mut published = false;
    for line in lines {
        require(
            !line.starts_with("FORGE_VM_EXIT="),
            "unexpected earlier guest exit",
        )?;
        if line.starts_with("growth-mark ") && line.ends_with(" published") {
            require(!published, "duplicate publish marker")?;
            published = true;
        }
        if !line.starts_with('{') {
            continue;
        }
        let row = input::parse(line.as_bytes())?;
        if row["schema"] == "forge-guest-usage-delta-v1" {
            require(usage::boot_id(&row)? == boot, "process sample boot differs")?;
            require(process.replace(row).is_none(), "duplicate process sample")?;
        } else if row.get("write_amplification").is_some() {
            require(
                row.as_object().is_some_and(|obj| obj.len() == 5)
                    && number(&row, "logical_bytes")? == 0
                    && row["write_amplification"].is_null()
                    && number(&row, "write_bytes")? % 512 == 0
                    && number(&row, "read_bytes")? % 512 == 0
                    && row
                        .get("flushes")
                        .is_some_and(|flushes| flushes.is_null() || flushes.is_u64()),
                "expected aligned device counters with no amplification divisor",
            )?;
            require(disk.replace(row).is_none(), "duplicate device sample")?;
        }
    }
    require(
        published == (guest == 1),
        "expected the expansion phase publish mark",
    )?;
    Ok(Sample {
        boot: boot.to_owned(),
        usage: process.ok_or_else(|| invalid("missing process sample"))?,
        disk: disk.ok_or_else(|| invalid("missing device sample"))?,
    })
}

fn group(samples: &[Sample], first_guest: usize) -> io::Result<Value> {
    let mut max = (0, first_guest);
    for (index, sample) in samples.iter().enumerate() {
        let hwm = number(&sample.usage, "after_hwm_kib")?;
        if hwm > max.0 {
            max = (hwm, first_guest + index);
        }
    }
    let total = |values: fn(&Sample) -> &Value, key| {
        samples.iter().try_fold(0u64, |sum, sample| {
            sum.checked_add(number(values(sample), key)?)
                .ok_or_else(|| invalid("counter total overflow"))
        })
    };
    let flushes = if samples.iter().all(|sample| sample.disk["flushes"].is_u64()) {
        Some(total(|sample| &sample.disk, "flushes")?)
    } else {
        None
    };
    Ok(json!({
        "max_after_hwm_kib": max.0,
        "max_after_hwm_guest": max.1,
        "guest_block_read_bytes": total(|sample| &sample.disk, "read_bytes")?,
        "guest_block_write_bytes": total(|sample| &sample.disk, "write_bytes")?,
        "guest_block_flushes": flushes,
        "process_write_bytes": total(|sample| &sample.usage, "write_bytes")?,
    }))
}

fn run(dir: &Path) -> io::Result<Value> {
    let samples = (1..=7)
        .map(|id| {
            let path = dir.join(format!("node{id}.log"));
            read_log(&path)
                .and_then(|log| sample(&log, id))
                .map_err(|error| invalid(format!("{}: {error}", path.display())))
        })
        .collect::<io::Result<Vec<_>>>()?;
    let boots: BTreeSet<_> = samples.iter().map(|row| &row.boot).collect();
    require(boots.len() == samples.len(), "duplicate boot across guests")?;
    Ok(json!({
        "schema": "forge-guest-expansion-cost-log-v1",
        "router": group(&samples[..1], 1)?,
        "original_owners": group(&samples[1..4], 2)?,
        "incoming_owners": group(&samples[4..], 5)?,
        "all_owners": group(&samples[1..], 2)?,
    }))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = env::args_os().skip(1);
    let dir = args
        .next()
        .ok_or("usage: guest-expansion-cost EXPANSION_LOG_DIRECTORY")?;
    require(args.next().is_none(), "expected one directory")?;
    println!("{}", run(Path::new(&dir))?);
    Ok(())
}

#[cfg(test)]
#[path = "guest-expansion-cost/tests.rs"]
mod tests;

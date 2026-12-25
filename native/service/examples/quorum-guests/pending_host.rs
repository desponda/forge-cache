//! Verify live launcher observations against the independent guest logs.
use std::collections::BTreeSet;

use crate::{Phase, Result, require};

pub(super) const WITNESSES: [(usize, &str); 4] = [
    (7, "OWNER_OFFLINE "),
    (10, "VOTER_OFFLINE "),
    (7, "OWNER_REJOINED "),
    (10, "VOTER_REJOINED "),
];

type Disk = (u64, u64);
pub(super) type Disks = [Disk; 10];

pub(super) fn split<'a>(
    log: &'a str,
    phase: Phase,
    order: &str,
    boots: &[String; 10],
    witnesses: &[String; 4],
) -> Result<(Disks, &'a str)> {
    let (header, mut remaining) = log.split_once('\n').ok_or("missing launcher header")?;
    require(
        header == format!("HOST_PENDING phase={} order={order}", phase.name()),
        "missing or mismatched pending launcher provenance",
    )?;

    let mut disks = [(0, 0); 10];
    let mut seen = BTreeSet::new();
    for (index, (disk, boot)) in disks.iter_mut().zip(boots).enumerate() {
        let (row, tail) = remaining.split_once('\n').ok_or("missing launcher slot")?;
        remaining = tail;
        let identity = row
            .strip_prefix(&format!("HOST_SLOT slot={} boot={boot} disk=", index + 1))
            .ok_or("launcher readiness boot does not match guest slot")?;
        let (device, inode) = identity
            .split_once(':')
            .ok_or("missing launcher disk identity")?;
        *disk = (
            number(device).ok_or("invalid launcher disk device")?,
            number(inode)
                .filter(|&n| n > 0)
                .ok_or("invalid launcher disk inode")?,
        );
        require(seen.insert(*disk), "launcher reused a disk across slots")?;
    }

    if phase.fresh() {
        for witness in witnesses {
            let (row, tail) = remaining
                .split_once('\n')
                .ok_or("missing launcher witness")?;
            remaining = tail;
            require(
                !witness.is_empty() && row.strip_prefix("HOST_WITNESS ") == Some(witness),
                "launcher outage witness differs from role event",
            )?;
        }
    }
    Ok((disks, remaining))
}

fn number(text: &str) -> Option<u64> {
    if (text.len() > 1 && text.starts_with('0')) || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

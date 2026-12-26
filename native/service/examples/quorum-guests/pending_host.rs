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
    split_header(
        log,
        phase,
        &format!("HOST_PENDING phase={} order={order}", phase.name()),
        boots,
        witnesses,
    )
}

pub(super) fn split_pooled<'a>(
    log: &'a str,
    phase: Phase,
    boots: &[String; 10],
    witnesses: &[String; 4],
) -> Result<(Disks, &'a str)> {
    split_header(
        log,
        phase,
        &format!("HOST_POOL phase={}", phase.name()),
        boots,
        witnesses,
    )
}

fn split_header<'a>(
    log: &'a str,
    phase: Phase,
    expected_header: &str,
    boots: &[String; 10],
    witnesses: &[String; 4],
) -> Result<(Disks, &'a str)> {
    let (header, mut remaining) = log.split_once('\n').ok_or("missing launcher header")?;
    require(
        header == expected_header,
        "missing or mismatched launcher provenance",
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

#[cfg(test)]
mod pooled_tests {
    use super::*;

    #[test]
    fn pooled_host_requires_ordered_boots_disks_and_original_role_witnesses() {
        let boots = std::array::from_fn(|i| format!("11111111-2222-4333-8444-{i:012x}"));
        let witnesses = std::array::from_fn(|i| format!("validated role event {i}"));
        let mut host = String::from("HOST_POOL phase=fresh\n");
        for (i, boot) in boots.iter().enumerate() {
            host.push_str(&format!(
                "HOST_SLOT slot={} boot={boot} disk=1:{}\n",
                i + 1,
                i + 11
            ));
        }
        for witness in &witnesses {
            host.push_str(&format!("HOST_WITNESS {witness}\n"));
        }
        host.push_str("terminal LAN block\n");
        let check =
            |log: &str| split_pooled(log, Phase::Fresh, &boots, &witnesses).map(|(ids, _)| ids);
        assert_eq!(check(&host).unwrap()[9], (1, 20));
        for (old, new) in [
            (
                "HOST_POOL phase=fresh",
                "HOST_PENDING phase=fresh order=pooled",
            ),
            ("slot=10", "slot=9"),
            ("disk=1:20", "disk=1:11"),
            ("8444-000000000009", "8444-000000000010"),
            ("role event 3", "role event 2"),
        ] {
            let wrong = host.replacen(old, new, 1);
            assert!(check(&wrong).is_err(), "accepted {new}");
        }
        assert!(split(&host, Phase::Fresh, "pooled", &boots, &witnesses).is_err());
    }
}

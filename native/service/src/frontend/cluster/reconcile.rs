//! A live walk can restore missing replicas, but cannot certify a snapshot.
use super::{
    members::{Members, lock},
    read_layout, repair, union,
};
use crate::parse_hash;
use sha2::{Digest, Sha256};
use std::{error::Error, path::Path, time::Duration};

const BYTE_LIMIT: u64 = 64 << 20;

pub(crate) async fn reconcile(
    dir: &str,
    generation: u64,
    group: usize,
    budget: usize,
    cursor: &str,
) -> Result<(), Box<dyn Error>> {
    if !(1..=128).contains(&budget) {
        return Err("expected 1..128 inventory rows".into());
    }
    let root = Path::new(dir);
    let _guard = lock(root, true)?;
    let base = read_layout(dir)?;
    let members = Members::load(root, &base)?;
    if generation != members.generation {
        return Err("reconciliation generation changed".into());
    }
    let placement = members
        .placements(&base)?
        .pop()
        .ok_or("missing placement")?;
    if group >= placement.weights().len() {
        return Err("unknown reconciliation group".into());
    }
    let scope = Sha256::new()
        .chain_update(b"forge-reconcile-v1")
        .chain_update(members.encode(&base)?)
        .chain_update((group as u64).to_le_bytes());
    let token = |key: [u8; 32]| {
        let check = scope.clone().chain_update(key).finalize();
        format!("{check:x}:{:x}", sha2::digest::Output::<Sha256>::from(key))
    };
    let after = if cursor == "start" {
        None
    } else {
        let (_, hex) = cursor
            .split_once(':')
            .ok_or("invalid reconciliation cursor")?;
        let key = parse_hash(hex)?;
        if token(key) != cursor {
            return Err("invalid reconciliation cursor for this group or membership".into());
        }
        Some(key)
    };
    let owners = members.connect(&base)?;
    let peers = &owners[group];
    let (rows, mut more) = union::page(peers, after, budget).await?;
    let mut scanned = 0;
    let mut verified = 0;
    let mut repaired = 0;
    let mut bytes = 0;
    let mut last = None;
    for (key, size) in rows {
        // A historical assignment must never be repopulated after growth.
        if placement.route(&key) == group {
            if bytes + size > BYTE_LIMIT {
                more = true;
                break;
            }
            // Charge before dispatch so restarting each page cannot bypass pacing.
            // One digest at a time, 32 MiB/s logical plus a per-object floor.
            tokio::time::sleep(Duration::from_micros(
                1000 + (size * 1_000_000).div_ceil(32 << 20),
            ))
            .await;
            repaired += repair::repair(peers, key, size).await?;
            verified += 1;
            bytes += size;
        }
        scanned += 1;
        last = Some(key);
    }
    let next = if more {
        token(last.ok_or("reconciliation made no progress")?)
    } else {
        "done".to_owned()
    };
    println!(
        "scanned={scanned} verified={verified} repaired={repaired} logical_bytes={bytes} next_cursor={next}"
    );
    Ok(())
}

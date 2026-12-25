//! A live walk can restore missing replicas, but cannot certify a snapshot.
use super::{
    Frontend, Ports,
    members::{Members, lock},
    read_layout, repair, union,
};
use crate::parse_hash;
use sha2::{Digest, Sha256};
use std::io::{self, Write};
use std::{error::Error, fs::File, path::Path, time::Duration};
use tonic::Status;

const BYTE_LIMIT: u64 = 64 << 20;
type Key = [u8; 32];
type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Clone, Copy)]
pub(super) enum ReplicaWalk {
    Reconcile,
    Scrub,
}

impl ReplicaWalk {
    pub(super) async fn inventory(
        self,
        peers: &[Frontend],
        after: Option<Key>,
        budget: usize,
    ) -> Result<union::Page> {
        match self {
            // A repair may own the returning member's writer lock even
            // when its next admission will be declined for lack of space.
            Self::Scrub => union::live_page(peers, after, budget).await,
            Self::Reconcile => union::page(peers, after, budget).await,
        }
    }

    fn domain(self) -> &'static [u8] {
        match self {
            Self::Reconcile => b"forge-reconcile-v1",
            Self::Scrub => b"forge-scrub-v1",
        }
    }
}

pub(super) struct WalkRows {
    pub(super) current: Vec<(Key, u64)>,
    pub(super) scanned: usize,
    pub(super) logical_bytes: u64,
    pub(super) next_cursor: String,
}

pub(super) struct WalkPage {
    // Keep the selected generation fenced through the payload operations.
    _placement: File,
    pub(super) peers: [Frontend; 3],
    pub(super) ports: Ports,
    pub(super) rows: WalkRows,
}

pub(super) async fn replica_page(
    walk: ReplicaWalk,
    dir: &str,
    generation: u64,
    group: usize,
    budget: usize,
    cursor: &str,
) -> Result<WalkPage> {
    if !(1..=128).contains(&budget) {
        return Err("expected 1..128 inventory rows".into());
    }
    let root = Path::new(dir);
    let guard = lock(root, true)?;
    let base = read_layout(dir)?;
    let members = match walk {
        ReplicaWalk::Reconcile => Members::load(root, &base)?,
        ReplicaWalk::Scrub => Members::snapshot(root, &base)?,
    };
    if generation != members.generation {
        return Err(match walk {
            ReplicaWalk::Reconcile => "reconciliation generation changed",
            ReplicaWalk::Scrub => "scrub generation changed",
        }
        .into());
    }
    let ports = *members.ports(&base)?.get(group).ok_or(match walk {
        ReplicaWalk::Reconcile => "unknown reconciliation group",
        ReplicaWalk::Scrub => "unknown scrub group",
    })?;
    let scope = Sha256::new()
        .chain_update(walk.domain())
        .chain_update(members.encode(&base)?)
        .chain_update((group as u64).to_le_bytes());
    let token = |key: [u8; 32]| {
        let check = scope.clone().chain_update(key).finalize();
        format!("{check:x}:{:x}", sha2::digest::Output::<Sha256>::from(key))
    };
    let after = if cursor == "start" {
        None
    } else {
        let mismatch = match walk {
            ReplicaWalk::Reconcile => "invalid reconciliation cursor for this group or membership",
            ReplicaWalk::Scrub => "invalid scrub cursor for this group, operation or membership",
        };
        let (_, hex) = cursor.split_once(':').ok_or(match walk {
            ReplicaWalk::Reconcile => "invalid reconciliation cursor",
            ReplicaWalk::Scrub => mismatch,
        })?;
        let key = parse_hash(hex)?;
        if token(key) != cursor {
            return Err(mismatch.into());
        }
        Some(key)
    };
    let peers = members.connect(&base)?.swap_remove(group);
    let (rows, more) = walk
        .inventory(&peers, after, budget)
        .await
        .map_err(|error| {
            if let ReplicaWalk::Scrub = walk {
                if let Some(status) = error.downcast_ref::<Status>() {
                    return format!(
                        "scrub inventory RPC failed for group {group}: {:?}",
                        status.code()
                    )
                    .into();
                }
                if error.is::<tokio::time::error::Elapsed>() {
                    return format!("scrub inventory RPC timed out for group {group}").into();
                }
            }
            error
        })?;
    // Only a previous assignment can justify skipping a non-current copy.
    // Reconstruct history after encoding the cursor scope and connecting peers.
    let history = members.placements(&base)?;
    let placement = history.last().ok_or("missing placement")?;
    if matches!(walk, ReplicaWalk::Scrub)
        && rows
            .iter()
            .any(|(key, _)| !history.iter().any(|map| map.route(key) == group))
    {
        return Err(format!("scrub found unexpected placement in group {group}").into());
    }
    Ok(WalkPage {
        _placement: guard,
        peers,
        ports,
        rows: bounded_rows(rows, more, |key| placement.route(key) == group, token)?,
    })
}

fn bounded_rows(
    rows: Vec<(Key, u64)>,
    mut more: bool,
    is_current: impl Fn(&Key) -> bool,
    token: impl Fn(Key) -> String,
) -> Result<WalkRows> {
    let mut current = Vec::with_capacity(rows.len());
    let mut scanned = 0;
    let mut bytes = 0;
    let mut last = None;
    for (key, size) in rows {
        if is_current(&key) {
            if bytes + size > BYTE_LIMIT {
                more = true;
                break;
            }
            bytes += size;
            current.push((key, size));
        }
        scanned += 1;
        last = Some(key);
    }
    let next_cursor = if more {
        token(last.ok_or("replica walk made no progress")?)
    } else {
        "done".to_owned()
    };
    Ok(WalkRows {
        current,
        scanned,
        logical_bytes: bytes,
        next_cursor,
    })
}

pub(super) async fn pace(size: u64) {
    // Charge before dispatch, even when starting a new page.
    tokio::time::sleep(Duration::from_micros(
        1000 + (size * 1_000_000).div_ceil(32 << 20),
    ))
    .await;
}

pub(crate) async fn reconcile(
    dir: &str,
    generation: u64,
    group: usize,
    budget: usize,
    cursor: &str,
) -> Result<()> {
    let page = replica_page(
        ReplicaWalk::Reconcile,
        dir,
        generation,
        group,
        budget,
        cursor,
    )
    .await?;
    let mut repaired = 0;
    for &(key, size) in &page.rows.current {
        pace(size).await;
        repaired += repair::repair(&page.peers, key, size).await?;
    }
    // Reporting progress to a slow reader must not fence a placement change.
    let rows = page.rows;
    drop(page._placement);
    writeln!(
        io::stdout().lock(),
        "scanned={} verified={} repaired={repaired} logical_bytes={} next_cursor={}",
        rows.scanned,
        rows.current.len(),
        rows.logical_bytes,
        rows.next_cursor,
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replica_walk_byte_limit_resumes_after_the_last_scanned_row() {
        let rows: Vec<_> = (1..=7).map(|n| ([n; 32], 16 << 20)).collect();
        let current = |key: &Key| key[0] != 5 && key[0] != 7;
        let token = |key: Key| key[0].to_string();
        let page = bounded_rows(rows.clone(), false, current, token).unwrap();
        assert_eq!(page.current, rows[..4]);
        assert_eq!(page.scanned, 5);
        assert_eq!(page.logical_bytes, 64 << 20);
        assert_eq!(page.next_cursor, "5");

        let rest = bounded_rows(rows[5..].to_vec(), false, current, token).unwrap();
        assert_eq!(rest.current, rows[5..6]);
        assert_eq!(rest.scanned, 2);
        assert_eq!(rest.logical_bytes, 16 << 20);
        assert_eq!(rest.next_cursor, "done");
    }
}

//! Compare replicas by verifying their complete payloads independently.
use super::{
    reconcile::{ReplicaWalk, WalkPage, pace, replica_page},
    stream::read_peer,
};
use forge_service::store::OBJECT_LIMIT;
use serde_json::{Value, json};
use std::{
    error::Error,
    io::{self, Write},
    time::Duration,
};
use tonic::Code;

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const DEADLINE: Duration = Duration::from_secs(45);
// Keep the CLI's aggregate payload scratch within one legal object's size.
const SCRATCH_LIMIT: u64 = OBJECT_LIMIT as u64;
const MAX_PARALLEL_OBJECT: u64 = SCRATCH_LIMIT / 3;

enum Scratch {
    Serial(Vec<u8>),
    Parallel([Vec<u8>; 3]),
}

impl Scratch {
    fn prepare(&mut self, parallel: bool, size: u64) {
        match (&mut *self, parallel && size <= MAX_PARALLEL_OBJECT) {
            (Self::Serial(_), true) => *self = Self::Parallel(std::array::from_fn(|_| Vec::new())),
            (Self::Parallel(_), false) => *self = Self::Serial(Vec::new()),
            _ => {}
        }
        // The previous allocation has been dropped on a mode change. Reuse
        // sufficient buffers within a mode. Drop before growing so realloc
        // cannot keep both the old and new payload allocations live.
        let reserve = |bytes: &mut Vec<u8>| {
            if bytes.capacity() < size as usize {
                *bytes = Vec::new();
                bytes.reserve_exact(size as usize);
            } else {
                bytes.clear();
            }
        };
        match self {
            Self::Serial(bytes) => reserve(bytes),
            Self::Parallel(buffers) => buffers.iter_mut().for_each(reserve),
        }
    }

    async fn read_copies(
        &mut self,
        read: impl AsyncFn(usize, &mut Vec<u8>) -> Result<CopyState>,
    ) -> Result<[CopyState; 3]> {
        match self {
            Self::Serial(bytes) => {
                let mut copies = [CopyState::Verified; 3];
                for (slot, copy) in copies.iter_mut().enumerate() {
                    *copy = read(slot, bytes).await?;
                }
                Ok(copies)
            }
            Self::Parallel([a, b, c]) => {
                // The futures stay scoped to one digest. A failed RPC drops
                // pending siblings and prevents publication of the page.
                let (a, b, c) = tokio::try_join!(read(0, a), read(1, b), read(2, c))?;
                Ok([a, b, c])
            }
        }
    }
}

#[derive(Clone, Copy)]
enum CopyState {
    Verified,
    Missing,
    Corrupt,
}

#[derive(Default)]
struct ReplicaCounts {
    verified: usize,
    missing: usize,
    corrupt: usize,
}

pub(crate) async fn scrub(
    dir: &str,
    generation: u64,
    group: usize,
    budget: usize,
    cursor: &str,
) -> Result<()> {
    let setting = "FORGE_SCRUB_PARALLEL must be 0 or 1";
    let parallel = match crate::limit("FORGE_SCRUB_PARALLEL", 0).map_err(|_| setting)? {
        0 => false,
        1 => true,
        _ => return Err(setting.into()),
    };
    let report = tokio::time::timeout(
        DEADLINE,
        compare(dir, generation, group, budget, cursor, parallel),
    )
    .await
    .map_err(|_| format!("scrub deadline exceeded for group {group}"))??;
    writeln!(io::stdout().lock(), "{report}")?;
    Ok(())
}

async fn check_copy(
    page: &WalkPage,
    group: usize,
    slot: usize,
    key: [u8; 32],
    size: u64,
    bytes: &mut Vec<u8>,
) -> Result<CopyState> {
    match read_peer(&page.peers[slot], key, size, bytes).await {
        Ok(()) => Ok(CopyState::Verified),
        Err(error) if error.code() == Code::NotFound => Ok(CopyState::Missing),
        Err(error) if error.code() == Code::DataLoss => Ok(CopyState::Corrupt),
        // A failed RPC cannot establish that a copy is missing or corrupt.
        Err(error) => Err(format!(
            "scrub read RPC failed for group {group} port {}: {:?}",
            page.ports[slot],
            error.code()
        )
        .into()),
    }
}

async fn compare(
    dir: &str,
    generation: u64,
    group: usize,
    budget: usize,
    cursor: &str,
    parallel: bool,
) -> Result<Value> {
    let page = replica_page(ReplicaWalk::Scrub, dir, generation, group, budget, cursor).await?;
    let mut counts: [ReplicaCounts; 3] = std::array::from_fn(|_| ReplicaCounts::default());
    let mut findings = Vec::new();
    let mut scratch = Scratch::Serial(Vec::new());
    for &(key, size) in &page.rows.current {
        pace(size).await;
        scratch.prepare(parallel, size);
        let copies = scratch
            .read_copies(async |slot, bytes| check_copy(&page, group, slot, key, size, bytes).await)
            .await?;
        let mut missing_ports = Vec::new();
        let mut corrupt_ports = Vec::new();
        for ((copy, port), count) in copies.into_iter().zip(page.ports).zip(&mut counts) {
            match copy {
                CopyState::Verified => count.verified += 1,
                CopyState::Missing => {
                    count.missing += 1;
                    missing_ports.push(port);
                }
                CopyState::Corrupt => {
                    count.corrupt += 1;
                    corrupt_ports.push(port);
                }
            }
        }
        if !missing_ports.is_empty() || !corrupt_ports.is_empty() {
            findings.push(json!({
                "hash": format!("{:x}", sha2::digest::Output::<sha2::Sha256>::from(key)),
                "size": size, "missing_ports": missing_ports, "corrupt_ports": corrupt_ports,
            }));
        }
    }
    let replicas: Vec<_> = page.ports.into_iter().zip(counts).map(|(port, count)| json!({
        "port": port, "verified": count.verified, "missing": count.missing, "corrupt": count.corrupt,
    })).collect();
    Ok(json!({
        "version": 1, "generation": generation.to_string(), "group": group,
        "scanned": page.rows.scanned, "checked": page.rows.current.len(),
        "historical": page.rows.scanned - page.rows.current.len(),
        "logical_bytes": page.rows.logical_bytes, "replicas": replicas,
        "findings": findings, "next_cursor": page.rows.next_cursor,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::Cell, future::pending};
    use tokio::sync::Barrier;

    #[test]
    fn scrub_scratch_bounds_mixed_payloads() {
        let mut scratch = Scratch::Serial(Vec::new());
        scratch.prepare(false, 4096);
        assert!(matches!(scratch, Scratch::Serial(_)));
        scratch.prepare(true, MAX_PARALLEL_OBJECT);
        let Scratch::Parallel(buffers) = &mut scratch else {
            panic!("boundary must use three buffers")
        };
        assert_eq!(
            buffers.iter().map(Vec::capacity).sum::<usize>(),
            3 * MAX_PARALLEL_OBJECT as usize
        );
        for (i, bytes) in buffers.iter_mut().enumerate() {
            bytes.push(i as u8);
        }
        assert_eq!(buffers.each_ref().map(|bytes| bytes[0]), [0, 1, 2]);
        scratch.prepare(true, MAX_PARALLEL_OBJECT + 1);
        assert!(
            matches!(&scratch, Scratch::Serial(bytes) if bytes.capacity() == MAX_PARALLEL_OBJECT as usize + 1)
        );
        scratch.prepare(true, SCRATCH_LIMIT);
        assert!(
            matches!(&scratch, Scratch::Serial(bytes) if bytes.capacity() == SCRATCH_LIMIT as usize)
        );
        scratch.prepare(true, 4096);
        assert!(
            matches!(&scratch, Scratch::Parallel(buffers) if buffers.iter().map(Vec::capacity).sum::<usize>() == 12288)
        );
    }

    #[tokio::test]
    async fn scrub_parallel_transport_failure_drops_pending_copies() {
        struct CountDrop<'a>(&'a Cell<usize>);
        impl Drop for CountDrop<'_> {
            fn drop(&mut self) {
                self.0.set(self.0.get() + 1);
            }
        }

        let mut scratch = Scratch::Serial(Vec::new());
        scratch.prepare(true, 4096);
        let started = Barrier::new(3);
        let dropped = Cell::new(0);
        let outcome = tokio::time::timeout(
            Duration::from_secs(2),
            scratch.read_copies(async |slot, _| {
                let _cancel = (slot != 1).then(|| CountDrop(&dropped));
                started.wait().await;
                if slot == 1 {
                    return Err("replica transport failed".into());
                }
                pending().await
            }),
        )
        .await
        .expect("all three reads must start together");
        assert!(matches!(outcome, Err(error) if error.to_string() == "replica transport failed"));
        assert_eq!(dropped.get(), 2);
    }

    #[tokio::test]
    async fn scrub_serial_stops_at_first_transport_failure() {
        let mut scratch = Scratch::Serial(Vec::new());
        scratch.prepare(false, 4096);
        let visited = Cell::new(0);
        let outcome = scratch
            .read_copies(async |slot, _| {
                assert_eq!(slot, visited.get());
                visited.set(slot + 1);
                if slot == 1 {
                    return Err("replica transport failed".into());
                }
                Ok(CopyState::Missing)
            })
            .await;
        assert!(matches!(outcome, Err(error) if error.to_string() == "replica transport failed"));
        assert_eq!(visited.get(), 2);
    }
}

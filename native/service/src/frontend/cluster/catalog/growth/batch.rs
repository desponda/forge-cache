//! Restore a bounded prefix of one receipt page to the same replacement.
//! Enforce the scalar admission and proof rules before any write.
use super::{Catalog, Cluster, Epoch, Key, Pacer, Result, Worker, rebuild_large};
use crate::frontend::{
    Frontend,
    cluster::{
        cas::rebuild::{self, MAX_BYTES, MAX_ITEMS},
        members::check_large_pin,
        stream::{check_peer, payload_peer_timeout},
    },
};
use rebuild_large::probe::{self, Probe};
use tokio::{
    sync::OwnedSemaphorePermit,
    time::{Instant, sleep_until},
};

pub(in crate::frontend::cluster::catalog) fn group_len(items: &[(Key, u64)]) -> usize {
    let mut left = MAX_BYTES as u64;
    let mut count = 0;
    for &(_, size) in items.iter().take(MAX_ITEMS) {
        if size == 0 || size > left {
            break;
        }
        left -= size;
        count += 1;
    }
    count.max(usize::from(!items.is_empty()))
}

async fn claim(catalog: &Catalog, epoch: &Epoch, worker: Worker) -> Result<()> {
    if catalog.worker_revision(epoch).await? != Some(worker.0) {
        return Err("worker claim changed during large rebuild".into());
    }
    Ok(())
}

pub(super) async fn admit(
    catalog: &Catalog,
    epoch: &Epoch,
    worker: Worker,
    current: &Cluster,
    peers: &[Frontend; 3],
) -> Result<OwnedSemaphorePermit> {
    let permit = current.stream_permit().await?;
    tokio::try_join!(
        check_large_pin(&peers[0]),
        check_large_pin(&peers[1]),
        check_large_pin(&peers[2]),
    )?;
    // Pacing, admission and capability reads can all yield to takeover.
    claim(catalog, epoch, worker).await?;
    Ok(permit)
}

pub(super) async fn copy(
    catalog: &Catalog,
    epoch: &Epoch,
    worker: Worker,
    current: &Cluster,
    slot: usize,
    pace: &mut Pacer,
    group: &[(Key, u64)],
) -> Result<()> {
    let peers = &current.shards[slot / 3];
    let candidate = slot % 3;
    let target = &peers[candidate];
    let spool = current
        .spool
        .as_ref()
        .ok_or("missing large rebuild scratch")?;
    rebuild_large::validate_pins(peers)?;
    let mut missing = Vec::with_capacity(group.len());
    let mut restored = Vec::with_capacity(group.len());
    for &(key, size) in group {
        sleep_until(pace.schedule(Instant::now(), size)).await;
        let permit = admit(catalog, epoch, worker, current, peers).await?;
        match probe::inspect(peers, candidate, key, size).await? {
            Probe::Complete => {}
            Probe::MissingCandidate(bytes) => {
                restored.push((key, size));
                missing.push((key, bytes));
            }
            Probe::MissingSurvivor => {
                // Only a clean miss can use scalar recovery. It re-reads
                // both survivors and never treats the candidate as a source.
                claim(catalog, epoch, worker).await?;
                rebuild_large::copy(peers, candidate, key, size, permit, spool).await?;
            }
        }
    }
    if missing.is_empty() {
        return Ok(());
    }
    // Unary admission may have waited for earlier work. Check both
    // placement and worker again before issuing a single mutation.
    let prepared = rebuild::prepare(
        target,
        missing,
        Instant::now() + payload_peer_timeout(MAX_BYTES as u64),
    )
    .await?;
    claim(catalog, epoch, worker).await?;
    prepared.dispatch().await?;
    for (key, size) in restored {
        let _permit = current.stream_permit().await?;
        check_peer(target, key, size, false).await?;
    }
    Ok(())
}

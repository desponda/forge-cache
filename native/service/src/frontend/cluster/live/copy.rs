//! Copy the forward closure of the source CAS while the live write fence holds.
mod pacing;

use super::super::{Cluster, Frontend, Placement, repair, stream, union};
use crate::{
    api,
    frontend::{CapabilitiesClient, stream::Upload},
    incoming::REPLICA,
};
use std::{error::Error, sync::Arc, time::Duration};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{sleep, timeout},
};
use tonic::{Code, Status};

type Key = [u8; 32];
type Result<T> = std::result::Result<T, Box<dyn Error>>;
const PAGE_ROWS: usize = 128;
const PERMIT_WAIT: Duration = Duration::from_secs(2);
const PERMIT_POLL: Duration = Duration::from_millis(25);

pub(super) struct CopyBudget {
    sibling: Arc<Semaphore>,
    last: std::sync::Mutex<std::sync::Weak<OwnedSemaphorePermit>>,
}

impl CopyBudget {
    pub(super) fn new() -> Self {
        Self {
            sibling: Arc::new(Semaphore::new(1)),
            last: std::sync::Mutex::default(),
        }
    }

    // There is one walker per coordinator, with at most one common
    // request and one sibling. Its cancelled requests can leave DATA
    // frames in HTTP/2 after the source payload has gone away. Follow
    // the same permit as those frames without extending its lifetime.
    fn common(&self, pool: &Arc<Semaphore>, last_try: bool) -> Option<OwnedSemaphorePermit> {
        if self.last.lock().ok()?.strong_count() != 0 {
            return None;
        }
        if last_try {
            pool.clone().try_acquire_owned().ok()
        } else {
            reserve_upload(pool)
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct Report {
    pub(super) scanned: u64,
    pub(super) moved: u64,
    pub(super) bytes: u64,
    pub(super) writes: u64,
}

/// The caller has drained old-only writers and prevents eviction. From before
/// the first inventory request until cutover, a moving write must reach every
/// target replica before touching the source. Such inserts can sort behind
/// the walk cursor because their target copies already exist.
pub(super) async fn migrate(
    source: &Cluster,
    target: &Cluster,
    writers: &super::bridge::Writers,
    copy_budget: &CopyBudget,
) -> Result<Report> {
    let new_group = validate_expansion(source, target)?;
    let destinations = &target.shards[new_group];
    for peer in destinations {
        check_identity(peer).await?;
    }

    let mut report = Report::default();
    let mut pacer = pacing::Pacer::new();
    let mut next_turn = tokio::time::Instant::now();
    for (group, peers) in source.shards.iter().enumerate() {
        let mut cursor = None;
        loop {
            let (rows, more) = union::live_page(peers, cursor, PAGE_ROWS).await?;
            let last = rows.last().map(|&(key, _)| key);
            for (key, size) in rows {
                add(&mut report.scanned, 1)?;
                if !moves(&source.placement, &target.placement, group, &key) {
                    continue;
                }
                if let Some(until) =
                    pacing::writer_turn(&mut next_turn, tokio::time::Instant::now(), writers.busy())
                {
                    // No payload or transfer slot is held while yielding.
                    tokio::time::sleep_until(until).await;
                }
                let permit = pacer
                    .admit(size, reserve(&source.transport().transfers))
                    .await?;
                let writes = copy_object(
                    peers,
                    destinations,
                    key,
                    size,
                    permit,
                    target.local_verify,
                    Some(copy_budget),
                )
                .await?;
                add(&mut report.moved, 1)?;
                add(&mut report.bytes, size)?;
                add(&mut report.writes, writes)?;
            }
            if !more {
                break;
            }
            cursor = Some(last.ok_or("live migration inventory did not advance")?);
        }
    }
    Ok(report)
}

fn add(counter: &mut u64, value: u64) -> Result<()> {
    *counter = counter
        .checked_add(value)
        .ok_or("live migration counter overflow")?;
    Ok(())
}

fn moves(source: &Placement, target: &Placement, group: usize, key: &Key) -> bool {
    // Earlier appends can leave immutable objects on an old, unassigned group.
    source.route(key) == group && target.route(key) == source.weights().len()
}

fn validate_placement(source: &Placement, target: &Placement) -> Result<()> {
    let (weight, prefix) = target
        .weights()
        .split_last()
        .ok_or("missing target weights")?;
    if source.weights() != prefix || source.append(*weight)?.buckets() != target.buckets() {
        return Err("live migration requires a single placement append".into());
    }
    Ok(())
}

fn validate_expansion(source: &Cluster, target: &Cluster) -> Result<usize> {
    validate_placement(&source.placement, &target.placement)?;
    let new_group = source.shards.len();
    if new_group != source.placement.weights().len()
        || target.shards.len() != target.placement.weights().len()
    {
        return Err("live migration membership does not match placement".into());
    }

    let pools = source.transport();
    let mut ids = Vec::with_capacity(target.shards.len() * 3);
    for (group, peers) in target.shards.iter().enumerate() {
        for (member, peer) in peers.iter().enumerate() {
            let pin = peer
                .replica
                .as_ref()
                .ok_or("live migration requires pinned owners")?;
            if group < new_group {
                let old = &source.shards[group][member];
                if old.replica.as_ref() != Some(pin) || !shared_pools(pools, old) {
                    return Err("live migration changed an existing owner or its budgets".into());
                }
            }
            let id = crate::parse_hash(pin.to_str()?)?;
            if id == [0; 32] || ids.contains(&id) || !shared_pools(pools, peer) {
                return Err("live migration requires distinct owners and shared budgets".into());
            }
            ids.push(id);
        }
    }
    Ok(new_group)
}

fn shared_pools(origin: &Frontend, peer: &Frontend) -> bool {
    Arc::ptr_eq(&origin.transfers, &peer.transfers)
        && Arc::ptr_eq(&origin.transfer_waiters, &peer.transfer_waiters)
        && Arc::ptr_eq(&origin.upload_bodies, &peer.upload_bodies)
        && Arc::ptr_eq(&origin.read_bodies, &peer.read_bodies)
        && Arc::ptr_eq(&origin.unary, &peer.unary)
}

async fn check_identity(peer: &Frontend) -> Result<()> {
    let pin = peer
        .replica
        .as_ref()
        .ok_or("live migration requires pinned owners")?;
    let reply = timeout(
        Duration::from_secs(5),
        CapabilitiesClient::new(peer.unary_channel()?)
            .max_decoding_message_size(4096)
            .get_capabilities(api::GetCapabilitiesRequest::default()),
    )
    .await??;
    let metadata = reply.metadata().get_all(REPLICA);
    let mut ids = metadata.iter();
    if ids.next().map(|id| id.as_encoded_bytes()) != Some(pin.as_bytes()) || ids.next().is_some() {
        return Err(Status::data_loss("invalid migration target owner identity").into());
    }
    Ok(())
}

async fn reserve(slots: &Arc<Semaphore>) -> std::result::Result<OwnedSemaphorePermit, Status> {
    wait_for_slot(
        || slots.clone().try_acquire_owned().ok(),
        || repair::background_permit(slots),
        "live migration transfer budget saturated",
    )
    .await
}

// Final action verification uses the original foreground reserve. Unlike
// copying, each dependency can keep the permit over three serial reads.
pub(super) async fn reserve_audit(
    slots: &Arc<Semaphore>,
) -> std::result::Result<OwnedSemaphorePermit, Status> {
    wait_for_slot(
        || None,
        || repair::background_permit(slots),
        "live migration transfer budget saturated",
    )
    .await
}

async fn wait_for_slot(
    last_try: impl FnOnce() -> Option<OwnedSemaphorePermit>,
    mut attempt: impl FnMut() -> Option<OwnedSemaphorePermit>,
    exhausted: &'static str,
) -> std::result::Result<OwnedSemaphorePermit, Status> {
    timeout(PERMIT_WAIT, async {
        loop {
            if let Some(permit) = attempt() {
                return permit;
            }
            sleep(PERMIT_POLL).await;
        }
    })
    .await
    // After giving foreground work the entire reserve interval, let a
    // serial copy use one idle slot. Do not join or jump the FIFO. A
    // queued waiter owns any permits already released to it.
    .or_else(|_| last_try().ok_or_else(|| Status::resource_exhausted(exhausted)))
}

// An output can sort after the current page, or belong to an upload
// whose caller disconnected before the transition. A concurrent action
// may only outlive the old layout once its dependencies are in both.
pub(in crate::frontend::cluster) async fn stage_output(
    source: &Cluster,
    target: &Cluster,
    key: Key,
    size: u64,
) -> std::result::Result<(), Status> {
    let origin = source.shard(&key);
    let dest = target.shard(&key);
    if origin == dest {
        return Ok(());
    }
    // Most new outputs were just written to both placements. Avoid
    // materializing them again unless a target reports a real miss.
    match target.verify_dependency(key, size, true).await {
        Ok(false) => return Ok(()),
        Ok(true) => {
            return Err(Status::failed_precondition(
                "live action requires every replica",
            ));
        }
        Err(error) if error.code() == Code::NotFound => {}
        Err(error) => return Err(error),
    }
    let permit = source.stream_permit().await?;
    copy_object(
        &source.shards[origin],
        &target.shards[dest],
        key,
        size,
        permit,
        target.local_verify,
        None,
    )
    .await?;
    Ok(())
}

async fn copy_object(
    sources: &[Frontend; 3],
    destinations: &[Frontend; 3],
    key: Key,
    size: u64,
    permit: OwnedSemaphorePermit,
    local_verify: bool,
    copy_budget: Option<&CopyBudget>,
) -> std::result::Result<u64, Status> {
    // The inventory decoder bounds size. Keep one whole payload at a time.
    let mut bytes = Vec::with_capacity(size as usize);
    let mut found = false;
    for source in sources {
        match stream::read_peer(source, key, size, &mut bytes).await {
            Ok(()) => {
                found = true;
                break;
            }
            Err(error) if error.code() == Code::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    if !found {
        return Err(Status::data_loss(
            "listed migration object missing from source group",
        ));
    }

    // Only the single inventory walker can fan out. Action staging stays
    // serial. Every RPC still acquires its normal shared transport permit.
    let checks = if local_verify {
        &destinations[0].unary
    } else {
        &destinations[0].read_bodies
    };
    let uploads = &destinations[0].upload_bodies;
    let background = copy_budget.is_some();
    // Finish all three checks before dispatching any write.
    let missing = each_destination(background && has_room(checks, 3), |member| async move {
        match stream::check_peer(&destinations[member], key, size, local_verify).await {
            Ok(()) => Ok(false),
            Err(error) if error.code() == Code::NotFound => Ok(true),
            Err(error) => Err(error),
        }
    })
    .await?;
    let count = missing.iter().filter(|&&absent| absent).count();
    if count == 0 {
        return Ok(0);
    }
    let payload = Arc::new(Upload {
        bytes,
        _transfer: permit,
    });
    let replicate = async |member: usize, reserved| {
        let peer = &destinations[member];
        let name = format!("uploads/growth/{}", stream::blob_name(key, size));
        if let Some(budget) = copy_budget {
            let slot = match reserved {
                Some(slot) => slot,
                None => {
                    wait_for_slot(
                        || budget.common(uploads, true),
                        || budget.common(uploads, false),
                        "live migration owner upload budget saturated",
                    )
                    .await?
                }
            };
            let shared = Arc::ptr_eq(slot.semaphore(), uploads);
            let channel = peer.dispatch(slot)?;
            if shared {
                *budget
                    .last
                    .lock()
                    .map_err(|_| Status::internal("growth upload unavailable"))? =
                    Arc::downgrade(&channel.permit);
            }
            stream::write_channel(
                channel,
                name,
                &payload,
                tokio::time::Instant::now() + stream::PEER_TIMEOUT,
            )
            .await?;
        } else {
            stream::write_peer(peer, name, &payload).await?;
        }
        stream::check_peer(peer, key, size, local_verify).await
    };
    let mut members = (0..3).filter(|&member| missing[member]);
    if let Some(budget) = copy_budget
        && count > 1
        && has_room(checks, 2)
        && has_room(uploads, 3)
        && let Ok(second_slot) = budget.sibling.clone().try_acquire_owned()
        && let Some(first_slot) = budget.common(uploads, false)
    {
        let first = members.next().unwrap();
        let second = members.next().unwrap();
        let (first, second) = tokio::join!(
            replicate(first, Some(first_slot)),
            replicate(second, Some(second_slot)),
        );
        first?;
        second?;
    }
    for member in members {
        replicate(member, None).await?;
    }
    Ok(count as u64)
}

fn reserve_upload(pool: &Arc<Semaphore>) -> Option<OwnedSemaphorePermit> {
    // Never borrow the foreground reserve, even momentarily. The second
    // request shares the payload but pays for its own transport body.
    if !has_room(pool, 2) {
        return None;
    }
    let slot = pool.clone().try_acquire_owned().ok()?;
    (pool.available_permits() >= 2).then_some(slot)
}

fn has_room(pool: &Semaphore, calls: usize) -> bool {
    // This snapshot selects the schedule. Dispatch enforces the permits if
    // foreground traffic arrives concurrently.
    pool.available_permits() > calls
}

async fn each_destination<T, F>(
    parallel: bool,
    call: impl Fn(usize) -> F,
) -> std::result::Result<[T; 3], Status>
where
    F: Future<Output = std::result::Result<T, Status>>,
{
    if parallel {
        // Keep the wave scoped to this key and resolve errors in owner order.
        let (first, second, third) = tokio::join!(call(0), call(1), call(2));
        Ok([first?, second?, third?])
    } else {
        Ok([call(0).await?, call(1).await?, call(2).await?])
    }
}

#[cfg(test)]
mod tests;

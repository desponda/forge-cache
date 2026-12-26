//! Copy the forward closure of the source CAS while the live write fence holds.
mod pacing;

use super::super::{Cluster, Frontend, Placement, members, repair, stream, union};
use crate::{
    api,
    frontend::{
        CapabilitiesClient, RequestChannel, spool_lease::SpoolLease, stream::Upload,
        upload_bodies::UploadBodies,
    },
    incoming::REPLICA,
    migration::Profile,
};
use forge_service::store::OBJECT_LIMIT;
use std::{error::Error, sync::Arc, time::Duration};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, sleep, timeout},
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
    fn common(&self, pool: &UploadBodies, last_try: bool) -> Option<OwnedSemaphorePermit> {
        if self.last.lock().ok()?.strong_count() != 0 {
            return None;
        }
        if last_try {
            pool.try_acquire()
        } else {
            pool.try_reserve(2)
        }
    }

    async fn upload_channel(
        &self,
        peer: &Frontend,
        reserved: Option<OwnedSemaphorePermit>,
        allow_last: bool,
    ) -> std::result::Result<RequestChannel, Status> {
        let pool = &peer.upload_bodies;
        let slot = match reserved {
            Some(slot) => slot,
            None => {
                wait_for_slot(
                    || {
                        if allow_last {
                            self.common(pool, true)
                        } else {
                            None
                        }
                    },
                    || self.common(pool, false),
                    "live migration owner upload budget saturated",
                )
                .await?
            }
        };
        let shared = pool.owns(&slot);
        let channel = peer.dispatch(slot)?;
        if shared {
            *self
                .last
                .lock()
                .map_err(|_| Status::internal("growth upload unavailable"))? =
                Arc::downgrade(&channel.permit);
        }
        Ok(channel)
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
    let profile = copy_profile(source, target)?;
    let new_group = validate_expansion(source, target, profile)?;
    let destinations = &target.shards[new_group];
    for peer in destinations {
        match profile {
            Profile::Standard => check_identity(peer).await?,
            Profile::Large => members::check_large_pin(peer).await?,
        }
    }

    let mut report = Report::default();
    let mut pacer = pacing::Pacer::new();
    let mut next_turn = tokio::time::Instant::now();
    for (group, peers) in source.shards.iter().enumerate() {
        let mut cursor = None;
        loop {
            let (rows, more) = union::live_profile_page(peers, cursor, PAGE_ROWS, profile).await?;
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
                let slots = &source.transport().transfers;
                let writes = if let Some(lease) = spool_for(source, profile, size)? {
                    // Large transfers can occupy a slot over several RPCs.
                    // Leave foreground capacity even at the end of the wait.
                    let permit = pacer.admit(size, reserve_audit(slots)).await?;
                    copy_large(
                        peers,
                        destinations,
                        key,
                        size,
                        permit,
                        lease,
                        LargeCopy::Walk(copy_budget),
                    )
                    .await?
                } else {
                    let permit = pacer.admit(size, reserve(slots)).await?;
                    copy_object(
                        peers,
                        destinations,
                        key,
                        size,
                        permit,
                        target.verify_mutations_at_owner(),
                        Some(copy_budget),
                    )
                    .await?
                };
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

fn copy_profile(source: &Cluster, target: &Cluster) -> std::result::Result<Profile, Status> {
    match (&source.spool, &target.spool) {
        (None, None) => Ok(Profile::Standard),
        (Some(_), Some(_))
            if source.local_verify == target.local_verify
                && [source, target]
                    .iter()
                    .all(|route| !route.tolerate_one && !route.early_fallback) =>
        {
            match (source.catalog(), target.catalog()) {
                (None, None) => {
                    source.local_actions()?;
                    target.local_actions()?;
                }
                (Some(a), Some(b)) if std::ptr::eq(a, b) && a.large() && !source.local_verify => {}
                _ => {
                    return Err(Status::failed_precondition(
                        "large copy requires matching placement authorities",
                    ));
                }
            }
            Ok(Profile::Large)
        }
        _ => Err(Status::failed_precondition(
            "large migration requires a matching strict streaming profile",
        )),
    }
}

fn spool_for(
    source: &Cluster,
    profile: Profile,
    size: u64,
) -> std::result::Result<Option<&SpoolLease>, Status> {
    if size > profile.object_limit() {
        return Err(Status::data_loss(
            "live migration object exceeds owner limit",
        ));
    }
    Ok(source.spool.as_ref().filter(|_| size > OBJECT_LIMIT as u64))
}

fn owner_id(peer: &Frontend, profile: Profile) -> std::result::Result<Key, Status> {
    let invalid =
        || Status::failed_precondition("live migration requires a profile-bound owner pin");
    let pin = peer.replica.as_ref().ok_or_else(invalid)?;
    let pin = pin.to_str().map_err(|_| invalid())?;
    let raw = match profile {
        Profile::Standard => pin,
        Profile::Large => pin.strip_prefix("large-v1.").ok_or_else(invalid)?,
    };
    let id = crate::parse_hash(raw).map_err(|_| invalid())?;
    if id == [0; 32] {
        return Err(invalid());
    }
    Ok(id)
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

fn validate_expansion(source: &Cluster, target: &Cluster, profile: Profile) -> Result<usize> {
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
            let id = owner_id(peer, profile)?;
            if ids.contains(&id) || !shared_pools(pools, peer) {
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
    stage(source, target, key, size, LargeCopy::Stage).await
}

pub(in crate::frontend::cluster) async fn restage_output(
    source: &Cluster,
    target: &Cluster,
    key: Key,
    size: u64,
) -> std::result::Result<(), Status> {
    if source.spool.is_none() || source.shard(&key) == target.shard(&key) {
        return stage_output(source, target, key, size).await;
    }
    let mode = if target.tolerate_one && target.destination().is_none() {
        LargeCopy::AfterActivation
    } else {
        LargeCopy::Stage
    };
    // Even after activation, all destination copies must be verified.
    // This path cannot create a new repair obligation.
    let mut strict_source = source.clone();
    let mut strict_target = target.clone();
    strict_source.tolerate_one = false;
    strict_target.tolerate_one = false;
    stage(&strict_source, &strict_target, key, size, mode).await
}

enum LargeCopy<'a> {
    Walk(&'a CopyBudget),
    Stage,
    AfterActivation,
}

async fn stage(
    source: &Cluster,
    target: &Cluster,
    key: Key,
    size: u64,
    mode: LargeCopy<'_>,
) -> std::result::Result<(), Status> {
    let origin = source.shard(&key);
    let dest = target.shard(&key);
    if origin == dest {
        return Ok(());
    }
    let profile = copy_profile(source, target)?;
    if matches!(profile, Profile::Large)
        && let Some(lease) = spool_for(source, profile, size)?
    {
        return copy_large(
            &source.shards[origin],
            &target.shards[dest],
            key,
            size,
            source.stream_permit().await?,
            lease,
            mode,
        )
        .await
        .map(|_| ());
    }
    // Most new outputs were just written to both placements. Avoid
    // materializing them again unless a target reports a real miss.
    match target
        .verify_dependency(key, size, stream::DependencyCheck::Publish)
        .await
    {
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
        target.verify_mutations_at_owner(),
        None,
    )
    .await?;
    Ok(())
}

async fn copy_large(
    sources: &[Frontend; 3],
    destinations: &[Frontend; 3],
    key: Key,
    size: u64,
    permit: OwnedSemaphorePermit,
    lease: &SpoolLease,
    mode: LargeCopy<'_>,
) -> std::result::Result<u64, Status> {
    // Large owners compare this typed pin before dispatch, including on a
    // miss. A standard pin cannot authorize any part of a large-object copy.
    for peer in sources.iter().chain(destinations) {
        owner_id(peer, Profile::Large)?;
    }
    let missing = destination_misses(destinations, key, size, false, false).await?;
    if !missing.contains(&true) {
        return Ok(0);
    }

    let transfer = Arc::new(permit);
    use stream::replay_fetch::{Purpose, fetch_from};
    let purpose = match mode {
        LargeCopy::AfterActivation => Purpose::AfterActivation,
        LargeCopy::Walk(_) | LargeCopy::Stage => Purpose::Growth,
    };
    let spool = fetch_from(
        sources,
        key,
        size,
        lease,
        transfer.clone(),
        Instant::now() + stream::payload_peer_timeout(size),
        purpose,
    )
    .await
    .map_err(|error| match error.code() {
        Code::NotFound => Status::data_loss("large migration object missing at source"),
        _ => error,
    })?;
    let name = format!("uploads/growth/{}", stream::blob_name(key, size));
    let mut writes = 0;
    for (peer, absent) in destinations.iter().zip(missing) {
        if !absent {
            continue;
        }
        let channel = if let LargeCopy::Walk(budget) = mode {
            budget.upload_channel(peer, None, false).await?
        } else {
            peer.dispatch(peer.upload_slot()?)?
        };
        stream::replay_upload::send(
            channel,
            &name,
            spool.clone(),
            transfer.clone(),
            Instant::now() + stream::payload_peer_timeout(size),
        )
        .await?;
        stream::check_peer(peer, key, size, false).await?;
        writes += 1;
    }
    Ok(writes)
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
    let missing = destination_misses(
        destinations,
        key,
        size,
        local_verify,
        background && has_room(checks, 3),
    )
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
            let channel = budget.upload_channel(peer, reserved, true).await?;
            stream::write_channel(
                channel,
                name,
                &payload,
                Instant::now() + stream::PEER_TIMEOUT,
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
        && uploads.available_permits() >= 4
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

async fn destination_misses(
    destinations: &[Frontend; 3],
    key: Key,
    size: u64,
    local_verify: bool,
    parallel: bool,
) -> std::result::Result<[bool; 3], Status> {
    each_destination(parallel, |member| async move {
        match stream::check_peer(&destinations[member], key, size, local_verify).await {
            Ok(()) => Ok(false),
            Err(error) if error.code() == Code::NotFound => Ok(true),
            Err(error) => Err(error),
        }
    })
    .await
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

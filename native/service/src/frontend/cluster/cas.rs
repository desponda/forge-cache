pub(super) mod rebuild;
pub(super) mod singletons;

use super::{Cluster, Frontend, WaveKind, live::ReplacementWrite, stream::DependencyCheck};
use crate::{
    ContentAddressableStorage,
    api::{
        self, batch_read_blobs_response::Response as ReadItem,
        batch_update_blobs_response::Response as WriteItem,
    },
    batch,
    codec::BatchCodec,
    frontend::{RequestChannel, completion, forward_until},
    parse, scope, status,
};
use prost::{Message, bytes::Bytes};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    future::Future,
    sync::Arc,
    time::Duration,
};
use tokio::time::{Instant, timeout_at};
use tonic::{Code, Request, Response, Status};

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

async fn batch_writer(
    peer: &Frontend,
    request: &api::BatchUpdateBlobsRequest,
    positions: &[usize],
    kind: WaveKind,
    until: Option<Instant>,
) -> Result<(RequestChannel, api::BatchUpdateBlobsRequest), Status> {
    let permit = kind.reserve(&peer.unary, "owner unary queue full").await?;
    check_live_write_time(until)?;
    Ok((
        peer.dispatch(permit)?,
        api::BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: positions
                .iter()
                .map(|&i| request.requests[i].clone())
                .collect(),
            ..Default::default()
        },
    ))
}

async fn verified_batch_write(
    channel: RequestChannel,
    query: api::BatchUpdateBlobsRequest,
    until: Instant,
) -> Result<api::BatchUpdateBlobsResponse, Status> {
    checked_cas_reply(
        channel,
        query,
        "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
        until,
    )
    .await
    .map(Response::into_inner)
}

fn live_write_expired() -> Status {
    Status::deadline_exceeded("live growth CAS write timed out")
}

pub(super) fn check_live_write_time(until: Option<Instant>) -> Result<(), Status> {
    if until.is_some_and(|until| Instant::now() >= until) {
        return Err(live_write_expired());
    }
    Ok(())
}

// Scope both placements to the same owner-RPC budget. Expiring the outer
// operation cancels its work without assigning a local timeout to a peer.
pub(super) async fn live_write<T>(
    until: Instant,
    write: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    timeout_at(until, write)
        .await
        .map_err(|_| live_write_expired())?
}

pub(super) async fn live_lookup<T>(
    until: Instant,
    lookup: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    timeout_at(until, lookup)
        .await
        .map_err(|_| Status::deadline_exceeded("live growth CAS lookup timed out"))?
}

fn malformed() -> Status {
    Status::data_loss("inconsistent replica response")
}

// Only a locally proven disconnect qualifies as an omission. Neither a
// deadline nor a non-success trailer after a reply may count as a copy.
async fn checked_cas_reply<A, B>(
    channel: RequestChannel,
    query: A,
    path: &'static str,
    until: Instant,
) -> Result<Response<B>, Status>
where
    A: Message + Default + 'static,
    B: Message + Default + 'static,
{
    let codec = BatchCodec::<A, B>::default();
    let call = async {
        completion::unary(channel, query, path, codec, 8 << 20, |_| malformed())
            .await
            .map(Response::new)
    };
    forward_until(call, until).await
}

type BlobKey = ([u8; 32], u64);

fn verified_missing(
    requested: &HashSet<BlobKey>,
    reply: api::FindMissingBlobsResponse,
) -> Result<HashSet<BlobKey>, Status> {
    let mut missing = HashSet::new();
    for digest in reply.missing_blob_digests {
        let key = parse(&digest).map_err(|_| malformed())?;
        if !requested.contains(&key) {
            return Err(malformed());
        }
        missing.insert(key);
    }
    Ok(missing)
}

async fn missing_with_repair<Fut: Future<Output = Result<Vec<BlobKey>, Status>>>(
    requested: &HashSet<BlobKey>,
    replies: [Option<HashSet<BlobKey>>; 3],
    require_repair: bool,
    unrecorded: impl FnOnce(Vec<BlobKey>) -> Fut,
) -> Result<HashSet<BlobKey>, Status> {
    let omitted = replies.iter().filter(|reply| reply.is_none()).count();
    let mut missing: HashSet<_> = replies.into_iter().flatten().flatten().collect();
    if !require_repair || omitted == 0 {
        return Ok(missing);
    }
    if omitted != 1 {
        return Err(Status::unavailable("insufficient presence replies"));
    }
    // Two surviving copies alone can come from an unacknowledged write.
    // A missing report still wins, even when the ledger has a ticket.
    let disputed = requested.difference(&missing).copied().collect::<Vec<_>>();
    if !disputed.is_empty() {
        let absent = timeout_at(deadline(), unrecorded(disputed))
            .await
            .map_err(|_| Status::deadline_exceeded("presence repair check timed out"))??;
        missing.extend(absent);
    }
    Ok(missing)
}

fn ordered_missing(
    digests: Vec<api::Digest>,
    keys: Vec<BlobKey>,
    missing: &HashSet<BlobKey>,
) -> Vec<api::Digest> {
    digests
        .into_iter()
        .zip(keys)
        .filter_map(|(digest, key)| missing.contains(&key).then_some(digest))
        .collect()
}

fn failure(code: Code) -> Option<crate::rpc::Status> {
    status(Some(Status::new(code, "replica operation failed")))
}

fn code(result: Option<&crate::rpc::Status>) -> Code {
    result.map_or(Code::Ok, |s| Code::from_i32(s.code))
}

fn successful_items(responses: &[WriteItem]) -> Result<Vec<BlobKey>, Status> {
    responses
        .iter()
        .filter(|item| code(item.status.as_ref()) == Code::Ok)
        .map(|item| parse(item.digest.as_ref().ok_or_else(malformed)?))
        .collect()
}

fn apply_write_replies(
    positions: &[usize],
    responses: &mut [WriteItem],
    replies: Vec<WriteItem>,
    live: bool,
) -> Result<(), Status> {
    if replies.len() != positions.len() {
        return Err(malformed());
    }
    for (&position, item) in positions.iter().zip(replies) {
        if item.digest != responses[position].digest {
            return Err(malformed());
        }
        let outcome = code(item.status.as_ref());
        if live
            && item
                .status
                .as_ref()
                .is_some_and(|status| status.code != outcome as i32)
        {
            return Err(malformed());
        }
        // A member mismatch is never an ordinary unavailable replica.
        // Preserve this distinction before sanitizing item errors.
        if live
            && outcome == Code::Unavailable
            && item
                .status
                .as_ref()
                .is_some_and(|s| s.message == crate::incoming::WRONG_MEMBER)
        {
            return Err(Status::unavailable(crate::incoming::WRONG_MEMBER));
        }
        if outcome != Code::Ok {
            responses[position].status = failure(outcome);
        }
    }
    Ok(())
}

fn verify_read(expected: &api::Digest, item: ReadItem) -> Result<Bytes, Code> {
    if item.digest.as_ref() != Some(expected) || item.compressor != 0 {
        return Err(Code::DataLoss);
    }
    let outcome = code(item.status.as_ref());
    if outcome != Code::Ok {
        return Err(if item.data.is_empty() {
            outcome
        } else {
            Code::DataLoss
        });
    }
    let (key, size) = parse(expected).map_err(|_| Code::DataLoss)?;
    if size != item.data.len() as u64 || <[u8; 32]>::from(Sha256::digest(&item.data)) != key {
        return Err(Code::DataLoss);
    }
    Ok(item.data)
}

// A verified copy can supersede any failed attempt. Among failures,
// retain evidence of corruption, then operational errors, then misses.
fn read_failure(observed: Code, next: Code) -> Code {
    if observed == Code::DataLoss || next == Code::NotFound {
        observed
    } else {
        next
    }
}

struct ReadJob {
    position: usize,
    copies: u64,
    outcome: Result<Bytes, Code>,
}

enum LookupDispatch {
    Normal,
    Reserved(super::wave::Slots),
    Serial,
}

impl Cluster {
    fn unary_kind(&self) -> WaveKind {
        if self.waves.is_some() {
            WaveKind::AdmittedUnary(Instant::now() + Duration::from_millis(100))
        } else {
            WaveKind::Lookup
        }
    }

    // The eight admitted unary RPCs share four owner body slots. Give a
    // quorum batch a short FIFO wait across all members and groups. The
    // original deadline is never renewed on fallback or another group.
    fn batch_kind(&self) -> WaveKind {
        if self.catalog().is_some() {
            WaveKind::AdmittedUnary(Instant::now() + Duration::from_millis(25))
        } else {
            self.unary_kind()
        }
    }

    // A durable update can already have synced replicas when another
    // caller occupies the next owner slot. Keep one absolute queue
    // deadline through all replicas and any staging placement. A slow
    // disk must not grant a fresh wait on each member.
    fn batch_write_kind(&self) -> WaveKind {
        if self.catalog().is_some() {
            WaveKind::AdmittedUnary(Instant::now() + Duration::from_secs(1))
        } else {
            self.unary_kind()
        }
    }

    async fn read_group(
        &self,
        group: usize,
        jobs: &mut [ReadJob],
        digests: &[api::Digest],
        kind: WaveKind,
        max_reply: usize,
    ) -> Result<(), Status> {
        let mut pending = jobs.len();
        let masked = self.masked_member(group);
        for member in self.rotation.order(group) {
            if pending == 0 {
                break;
            }
            if masked == Some(member) {
                continue;
            }
            let peer = &self.shards[group][member];
            let query = api::BatchReadBlobsRequest {
                digest_function: 1,
                digests: jobs
                    .iter()
                    .filter(|j| j.outcome.is_err())
                    .map(|j| digests[j.position].clone())
                    .collect(),
                ..Default::default()
            };
            let metrics = self
                .mirror_metrics(group)
                .map(|metrics| &metrics.peers[member]);
            if let Some(metrics) = metrics {
                metrics.read_attempts.add(1);
            }
            let permit = kind.reserve(&peer.unary, "owner unary queue full").await?;
            let channel = peer.dispatch(permit)?;
            let result = forward_until(
                completion::bounded_batch(channel, query, max_reply),
                deadline(),
            )
            .await;
            let mut replies = match result {
                Ok(reply) => {
                    let items = reply.into_inner().responses;
                    if items.len() == pending {
                        Ok(items.into_iter())
                    } else {
                        Err(Code::DataLoss)
                    }
                }
                Err(error) => {
                    self.observe_failure(group, member, &error);
                    Err(error.code())
                }
            };
            let mut selected = 0;
            for job in jobs.iter_mut() {
                let Err(previous) = job.outcome else { continue };
                let next = match &mut replies {
                    Ok(items) => verify_read(&digests[job.position], items.next().unwrap()),
                    Err(c) => Err(*c),
                };
                if next.is_ok() {
                    selected += job.copies;
                    pending -= 1;
                }
                job.outcome = next.map_err(|code| read_failure(previous, code));
            }

            if let Some(metrics) = metrics
                && selected != 0
            {
                metrics.read_selected_items.add(selected);
            }
        }
        Ok(())
    }

    /// Verify small files over pinned CAS without entering the public router
    /// read path or retaining any result in router RAM. The caller verified
    /// catalog presence and owns the final placement fence.
    pub(super) async fn verify_small_action_payloads(
        &self,
        payloads: impl Iterator<Item = BlobKey>,
    ) -> Result<bool, Status> {
        const FILE_LIMIT: u64 = 16 << 10;
        const PAGE: usize = 16;
        const MIN_BATCH: usize = 4;
        const REPLY_LIMIT: usize = PAGE * FILE_LIMIT as usize + (32 << 10);

        let mut groups = vec![Vec::new(); self.shards.len()];
        for (key, size) in payloads {
            if size == 0 || size > FILE_LIMIT {
                return Ok(false);
            }
            groups[self.shard(&key)].push((key, size));
        }
        if groups.iter().all(|group| group.len() < MIN_BATCH) {
            return Ok(false);
        }
        for (group, items) in groups.iter().enumerate() {
            if items.len() < MIN_BATCH {
                for &(key, size) in items {
                    self.verify_dependency(key, size, DependencyCheck::Presence)
                        .await?;
                }
                continue;
            }
            for page in items.chunks(PAGE) {
                let digests: Vec<_> = page
                    .iter()
                    .map(|&(key, size)| api::Digest {
                        hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
                        size_bytes: size as i64,
                    })
                    .collect();
                let mut jobs: Vec<_> = (0..page.len())
                    .map(|position| ReadJob {
                        position,
                        copies: 1,
                        outcome: Err(Code::NotFound),
                    })
                    .collect();
                let attempted = self
                    .read_group(group, &mut jobs, &digests, WaveKind::Lookup, REPLY_LIMIT)
                    .await;
                // read_group returns errors only for local admission or
                // dispatch. Keep verified jobs and use normal stream
                // admission for the rest when the unary pool is busy.
                if let Err(error) = &attempted
                    && !matches!(error.code(), Code::ResourceExhausted | Code::Unavailable)
                {
                    return Err(error.clone());
                }
                let mut failure = None;
                for (job, &(key, size)) in jobs.into_iter().zip(page) {
                    let Err(mut code) = job.outcome else { continue };
                    // Once one file cannot be verified, do no further I/O.
                    // Still account for every failure already seen in the page.
                    if attempted.is_err() && failure.is_none() {
                        match self
                            .verify_dependency(key, size, DependencyCheck::Presence)
                            .await
                        {
                            Ok(_) => continue,
                            Err(error) => code = read_failure(code, error.code()),
                        }
                    }
                    failure = Some(read_failure(failure.unwrap_or(Code::NotFound), code));
                }
                if let Some(code) = failure {
                    return Err(Status::new(code, "action dependency verification failed"));
                }
            }
        }
        Ok(true)
    }

    async fn missing_group(
        &self,
        group: usize,
        positions: Vec<usize>,
        request: &api::FindMissingBlobsRequest,
        keys: &[BlobKey],
        dispatch: LookupDispatch,
        kind: WaveKind,
    ) -> Result<HashSet<BlobKey>, Status> {
        let requested: HashSet<_> = positions.iter().map(|&i| keys[i]).collect();
        let query = api::FindMissingBlobsRequest {
            digest_function: 1,
            blob_digests: positions
                .into_iter()
                .map(|i| request.blob_digests[i].clone())
                .collect(),
            ..Default::default()
        };
        let requested = Arc::new(requested);
        let expected = requested.clone();
        let checked_reply = self.spool.is_some();
        let call = async move |channel: RequestChannel| {
            let until = deadline();
            let reply = if checked_reply {
                checked_cas_reply(
                    channel,
                    query.clone(),
                    "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs",
                    until,
                )
                .await?
            } else {
                forward_until(channel.into_cas().find_missing_blobs(query.clone()), until).await?
            };
            verified_missing(&expected, reply.into_inner())
        };
        let replies = match dispatch {
            LookupDispatch::Normal => self.mirror_wave(group, kind, call).await?,
            LookupDispatch::Reserved(slots) => self.parallel_group(group, slots, call).await?,
            LookupDispatch::Serial => self.serial_lookup(group, kind, call).await?,
        };
        // A shared receipt is already the durable publication gate, even
        // after all three copies were verified and its ticket was retired.
        // The catalog path unions unpublished keys with these owner misses.
        let require_repair = checked_reply && self.tolerate_one && self.catalog().is_none();
        let ledger = (require_repair && replies.iter().any(Option::is_none))
            .then(|| self.local_actions().cloned())
            .transpose()?;
        missing_with_repair(
            &requested,
            replies,
            require_repair,
            move |items| async move {
                // One admission and one bounded redb snapshot per group, even
                // when a client asks about thousands of keys during an outage.
                Ok(ledger
                    .ok_or_else(|| Status::internal("missing large repair ledger"))?
                    .run(move |store| {
                        store
                            .read()
                            .map_err(|_| Status::internal("action store unavailable"))?
                            .unrecorded_repairs(items)
                            .map_err(crate::storage_error)
                    })
                    .await?
                    .into_inner())
            },
        )
        .await
    }

    // The staging proof uses only the existing common unary pool, visiting
    // one owner at a time without reserving an additional parallel wave.
    pub(super) async fn serial_lookup<T>(
        &self,
        group: usize,
        kind: WaveKind,
        call: impl AsyncFn(RequestChannel) -> Result<T, Status>,
    ) -> Result<[Option<T>; 3], Status> {
        let mut replies = [None, None, None];
        let mut skipped = false;
        for (member, peer) in self.shards[group].iter().enumerate() {
            let send = async {
                let permit = kind.reserve(&peer.unary, "owner unary queue full").await?;
                call(peer.dispatch(permit)?).await
            };
            replies[member] = self.mirror(group, member, &mut skipped, send).await?;
        }
        Ok(replies)
    }

    async fn missing_groups(
        &self,
        groups: Vec<Vec<usize>>,
        request: &api::FindMissingBlobsRequest,
        keys: &[BlobKey],
        kind: WaveKind,
    ) -> Result<HashSet<BlobKey>, Status> {
        let mut missing = HashSet::new();
        let mut active = groups
            .into_iter()
            .enumerate()
            .filter(|(_, items)| !items.is_empty())
            .peekable();
        while let Some((group, positions)) = active.next() {
            if active.peek().is_some()
                && let Some(pair) = self.lookup_pair(group)
            {
                let (other, more) = active.next().expect("nonempty group observed");
                let (first, second) = tokio::join!(
                    self.missing_group(
                        group,
                        positions,
                        request,
                        keys,
                        LookupDispatch::Reserved(pair.first),
                        kind
                    ),
                    self.missing_group(
                        other,
                        more,
                        request,
                        keys,
                        LookupDispatch::Reserved(pair.second),
                        kind
                    )
                );
                // Resolve in placement order, even if the second group was faster.
                missing.extend(first?);
                missing.extend(second?);
            } else {
                missing.extend(
                    self.missing_group(
                        group,
                        positions,
                        request,
                        keys,
                        LookupDispatch::Normal,
                        kind,
                    )
                    .await?,
                );
            }
        }
        Ok(missing)
    }

    fn groups(&self) -> Vec<Vec<usize>> {
        vec![Vec::new(); self.shards.len()]
    }

    #[allow(clippy::too_many_arguments)]
    async fn update_groups(
        &self,
        request: &api::BatchUpdateBlobsRequest,
        groups: Vec<Vec<usize>>,
        responses: &mut [WriteItem],
        kind: WaveKind,
        until: Option<Instant>,
        replacement: Option<Arc<ReplacementWrite>>,
        revision: i64,
    ) -> Result<(), Status> {
        let (debt, degraded) = self
            .send_batches(
                request,
                groups,
                responses,
                kind,
                until,
                replacement.is_some(),
                false,
            )
            .await?;
        let _turn = match self.catalog() {
            Some(catalog) if !debt.is_empty() => Some(catalog.batch_publication_turn().await?),
            _ => None,
        };
        self.record_mutation_at(debt, replacement, revision).await?;
        for (group, count) in degraded.into_iter().enumerate() {
            if count != 0
                && let Some(metrics) = self.mirror_metrics(group)
            {
                metrics.degraded_write_items.add(count);
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_batches(
        &self,
        request: &api::BatchUpdateBlobsRequest,
        groups: Vec<Vec<usize>>,
        responses: &mut [WriteItem],
        kind: WaveKind,
        until: Option<Instant>,
        replacement: bool,
        grouped: bool,
    ) -> Result<(Vec<BlobKey>, [u64; 8]), Status> {
        // Keep one bounded sub-batch at a time, including on the staging
        // placement. A failed RPC can leave earlier replicas committed.
        let mut debt = Vec::new();
        let mut degraded = [0; 8];
        let checked_reply = grouped || self.spool.is_some();
        for (group, (peers, mut positions)) in self.shards.iter().zip(groups).enumerate() {
            let masked = self.masked_member(group);
            let mut skipped = false;
            for (member, peer) in peers.iter().enumerate() {
                if positions.is_empty() {
                    break;
                }
                if masked == Some(member) {
                    // Consume the fixed omission before reserving a permit
                    // or constructing the outbound request.
                    self.omit_masked(group, member, &mut skipped)?;
                    continue;
                }
                // Wait before cloning the request body. Local capacity
                // and deadline failures must not consume an owner omission.
                let (channel, query) = batch_writer(peer, request, &positions, kind, until).await?;
                let call = async {
                    if replacement && masked.is_some() {
                        // These replies prove successor copies for writes behind the scan.
                        let until = until
                            .ok_or_else(|| Status::internal("missing replacement deadline"))?;
                        verified_batch_write(channel, query, until).await
                    } else if checked_reply {
                        verified_batch_write(channel, query, deadline()).await
                    } else {
                        let mut client = channel.into_cas();
                        forward_until(client.batch_update_blobs(query), deadline())
                            .await
                            .map(Response::into_inner)
                    }
                };
                let Some(reply) = self.mirror(group, member, &mut skipped, call).await? else {
                    continue;
                };
                apply_write_replies(
                    &positions,
                    responses,
                    reply.responses,
                    grouped || until.is_some(),
                )?;
                positions.retain(|&i| responses[i].status.is_none());
            }
            if skipped {
                degraded[group] = positions.len() as u64;
                for i in positions {
                    debt.push(parse(responses[i].digest.as_ref().ok_or_else(malformed)?)?);
                }
            }
        }
        Ok((debt, degraded))
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Cluster {
    async fn find_missing_blobs(
        &self,
        request: Request<api::FindMissingBlobsRequest>,
    ) -> Result<Response<api::FindMissingBlobsResponse>, Status> {
        let r = request.into_inner();
        scope(&r.instance_name, r.digest_function, r.blob_digests.len())?;
        let keys = r
            .blob_digests
            .iter()
            .map(parse)
            .collect::<Result<Vec<_>, _>>()?;
        let unpublished = if let Some(catalog) = self.catalog() {
            Some(catalog.missing(&keys).await?)
        } else {
            None
        };
        let (view, _, _) = self.admitted_route(unpublished.as_ref())?;
        let unpublished = unpublished.map(|check| check.missing);
        let route = view.as_ref();
        let mut groups = route.groups();
        let target = route.destination().filter(|_| unpublished.is_none());
        let mut moving = None;
        for (i, (key, _)) in keys.iter().enumerate() {
            let source = route.shard(key);
            groups[source].push(i);
            if let Some(target) = target {
                let destination = target.shard(key);
                if source != destination {
                    moving.get_or_insert_with(|| target.groups())[destination].push(i);
                }
            }
        }
        // A partial write must remain visible as missing, so that a client
        // can safely resubmit the immutable bytes to the complete set.
        let kind = route.unary_kind();
        let missing = if let Some(mut missing) = unpublished {
            // A receipt proves publication, not present-day owner availability.
            // Even an absent readiness digest must reach two pinned owners.
            // This read-only view leaves the three-ack write policy unchanged.
            let presence = Self {
                tolerate_one: true,
                ..route.clone()
            };
            missing.extend(presence.missing_groups(groups, &r, &keys, kind).await?);
            missing
        } else if let Some((target, moving)) = target.zip(moving) {
            let until = deadline();
            live_lookup(until, async {
                let mut missing = route.missing_groups(groups, &r, &keys, kind).await?;
                for (group, mut positions) in moving.into_iter().enumerate() {
                    positions.retain(|&i| !missing.contains(&keys[i]));
                    if positions.is_empty() {
                        continue;
                    }
                    // Source proof is complete. The destination can use
                    // the full remainder of the shared lookup deadline.
                    let result = target
                        .missing_group(group, positions, &r, &keys, LookupDispatch::Serial, kind)
                        .await;
                    if let Some(absent) = route.resolve_destination(result)? {
                        missing.extend(absent);
                    }
                }
                Ok(missing)
            })
            .await?
        } else {
            route.missing_groups(groups, &r, &keys, kind).await?
        };
        let missing_blob_digests = ordered_missing(r.blob_digests, keys, &missing);
        Ok(Response::new(api::FindMissingBlobsResponse {
            missing_blob_digests,
        }))
    }

    async fn batch_update_blobs(
        &self,
        request: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        let r = request.into_inner();
        scope(&r.instance_name, r.digest_function, r.requests.len())?;
        batch(r.requests.iter().filter_map(|item| item.digest.as_ref()))?;
        let mut valid = Vec::with_capacity(r.requests.len());
        let mut responses = Vec::with_capacity(r.requests.len());
        for (i, item) in r.requests.iter().enumerate() {
            let digest = item.digest.clone().unwrap_or_default();
            let outcome = match parse(&digest) {
                Ok((key, size))
                    if size == item.data.len() as u64
                        && item.compressor == 0
                        && <[u8; 32]>::from(Sha256::digest(&item.data)) == key =>
                {
                    valid.push((i, key));
                    None
                }
                _ => failure(Code::InvalidArgument),
            };
            responses.push(WriteItem {
                digest: Some(digest),
                status: outcome,
            });
        }
        let publication = if let Some(catalog) = self.catalog() {
            // Every position already matched its declared size and payload.
            // Keep this temporary cohort scoped to preflight, before owner I/O.
            let keys: Vec<_> = valid
                .iter()
                .map(|&(i, key)| (key, r.requests[i].data.len() as u64))
                .collect();
            let pending = catalog.preflight(&keys).await?;
            Some((catalog, pending))
        } else {
            None
        };
        let (view, revision, rebuilding) =
            self.admitted_route(publication.as_ref().map(|(_, check)| check))?;
        let route = view.as_ref();
        let mut groups = route.groups();
        let mut staging = route.destination().map(|target| (target, target.groups()));
        for (i, key) in valid {
            let source = route.shard(&key);
            groups[source].push(i);
            if let Some((target, moving)) = &mut staging {
                let destination = target.shard(&key);
                if source != destination {
                    moving[destination].push(i);
                }
            }
        }
        let kind = route.batch_write_kind();
        // Queue before the first possible owner write. Otherwise eight
        // callers rotate through four transport permits and each can run
        // out of time partway through its own replica sequence. Keep this
        // admission through publication and never lend a body permit.
        let _admission = if let Some((catalog, check)) = &publication
            && groups.iter().any(|items| !items.is_empty())
        {
            // Join only when backlogged. A single request with an available
            // seat goes straight through and never waits for a peer.
            if catalog.batch_writers.available_permits() == 0
                && let WaveKind::AdmittedUnary(until) = kind
                && r.requests.len() == 1
                && check.missing.len() == 1
                && check.initial(catalog)
                && (1..=4096).contains(&r.requests[0].data.len())
                && !rebuilding
                && !catalog.large()
                && matches!(view, std::borrow::Cow::Borrowed(_))
                && route.staging.is_none()
                && route.receipt_serial() == 0
                && revision > 0
            {
                let blob = *check.missing.iter().next().ok_or_else(malformed)?;
                let item = r.requests.into_iter().next().ok_or_else(malformed)?;
                return route
                    .queued_write(catalog, revision, until, blob, item)
                    .await;
            }
            catalog.singletons.boundary()?;
            Some(
                kind.reserve(&catalog.batch_writers, "owner unary queue full")
                    .await?,
            )
        } else {
            None
        };
        let (writer, revision) = if let Some(group) = route.replacement_group()
            && !groups[group].is_empty()
        {
            let replacement = route.admit_replacement_write()?;
            let until = deadline();
            live_write(until, async {
                let positions = &mut groups[group];
                let (channel, query) =
                    batch_writer(replacement.candidate(), &r, positions, kind, Some(until)).await?;
                let reply = verified_batch_write(channel, query, until).await?;
                apply_write_replies(positions, &mut responses, reply.responses, true)?;
                positions.retain(|&i| responses[i].status.is_none());
                route
                    .update_groups(
                        &r,
                        groups,
                        &mut responses,
                        kind,
                        Some(until),
                        Some(replacement),
                        revision,
                    )
                    .await
            })
            .await?;
            (std::borrow::Cow::Borrowed(route), revision)
        } else if let Some((target, moving)) = staging
            && moving.iter().any(|group| !group.is_empty())
        {
            let until = deadline();
            live_write(until, async {
                let staged = route
                    .stage_write(
                        until,
                        target.update_groups(
                            &r,
                            moving,
                            &mut responses,
                            kind,
                            Some(until),
                            None,
                            revision,
                        ),
                    )
                    .await;
                // An earlier replica may already have refused some valid
                // positions. Never use a later disconnect to erase that
                // evidence. Invalid caller inputs were never grouped.
                if let Err(error) = &staged
                    && groups
                        .iter()
                        .flatten()
                        .any(|&i| responses[i].status.is_some())
                {
                    if self.tolerate_one
                        && self.catalog().is_some()
                        && crate::frontend::disconnected(error)
                    {
                        // We have no source acknowledgements. Keep the
                        // original item refusals, fail every other item and
                        // send no writes or catalog publications.
                        for item in &mut responses {
                            if item.status.is_none() {
                                item.status = failure(Code::Unavailable);
                            }
                        }
                        return Ok((std::borrow::Cow::Borrowed(route), revision));
                    }
                    return Err(error.clone());
                }
                let (writer, revision) = self.after_destination(route, revision, staged).await?;
                // Only valid requests appear in groups. A transient item
                // rejection may use the old placement once publication is
                // fenced. Never clear a malformed or integrity response.
                for group in &mut groups {
                    group.retain(|&i| {
                        let status = &mut responses[i].status;
                        if matches!(
                            code(status.as_ref()),
                            Code::Unavailable | Code::DeadlineExceeded | Code::ResourceExhausted
                        ) && route.cancel_expansion()
                        {
                            *status = None;
                        }
                        status.is_none()
                    });
                }
                writer
                    .update_groups(
                        &r,
                        groups,
                        &mut responses,
                        kind,
                        Some(until),
                        None,
                        revision,
                    )
                    .await?;
                Ok((writer, revision))
            })
            .await?
        } else {
            route
                .update_groups(&r, groups, &mut responses, kind, None, None, revision)
                .await?;
            (std::borrow::Cow::Borrowed(route), revision)
        };
        if let Some((catalog, check)) = publication
            && (!check.missing.is_empty() || writer.receipt_serial() != 0 || catalog.large())
        {
            let mut accepted = successful_items(&responses)?;
            // Include duplicate writes when shared-large protection could
            // have activated while this owner wave was in flight.
            if writer.receipt_serial() == 0 && !catalog.large() {
                accepted.retain(|key| check.missing.contains(key));
            }
            if let Err(error) = self
                .publish_routed(
                    catalog,
                    &writer,
                    revision,
                    super::catalog::Publication::Batch(&accepted),
                )
                .await
            {
                if !matches!(error.code(), Code::ResourceExhausted | Code::Aborted) {
                    return Err(error);
                }
                // A later page can lose the last free slots to another
                // router. Report exactly the receipts that are visible,
                // including any already-committed prefix. Never replay a
                // mutation to resolve an ambiguous response.
                let check = catalog.missing(&accepted).await?;
                if self.admitted_route(Some(&check))?.0.receipt_serial() != writer.receipt_serial()
                {
                    return Err(error);
                }
                for item in &mut responses {
                    if code(item.status.as_ref()) == Code::Ok
                        && check
                            .missing
                            .contains(&parse(item.digest.as_ref().ok_or_else(malformed)?)?)
                    {
                        item.status = failure(error.code());
                    }
                }
            }
        }
        Ok(Response::new(api::BatchUpdateBlobsResponse { responses }))
    }

    async fn batch_read_blobs(
        &self,
        request: Request<api::BatchReadBlobsRequest>,
    ) -> Result<Response<api::BatchReadBlobsResponse>, Status> {
        let r = request.into_inner();
        scope(&r.instance_name, r.digest_function, r.digests.len())?;
        batch(r.digests.iter())?;
        let unpublished = if let Some(catalog) = self.catalog() {
            let requested = r
                .digests
                .iter()
                .filter_map(|d| parse(d).ok())
                .collect::<Vec<_>>();
            Some(catalog.missing(&requested).await?)
        } else {
            None
        };
        let (view, _, _) = self.admitted_route(unpublished.as_ref())?;
        let unpublished = unpublished.map(|check| check.missing);
        let route = view.as_ref();
        let ram = route.ram.as_deref();
        // Remember the first hit position or the miss for each published key.
        // This also keeps cache observations independent of the wave setting.
        let mut lookups = ram.map(|_| HashMap::<BlobKey, Option<usize>>::new());
        let mut groups: Vec<Vec<ReadJob>> = (0..route.shards.len()).map(|_| Vec::new()).collect();
        let mut outcomes = vec![Err(Code::NotFound); r.digests.len()];
        let mut aliases = Vec::new();
        let mut leaders = HashMap::new();
        for (i, d) in r.digests.iter().enumerate() {
            match parse(d) {
                Ok(key)
                    if unpublished
                        .as_ref()
                        .is_some_and(|absent| absent.contains(&key)) =>
                {
                    continue;
                }
                Ok(key) => {
                    if let (Some(cache), Some(lookups)) = (ram, &mut lookups) {
                        let hit = match lookups.entry(key) {
                            Entry::Occupied(entry) => {
                                entry.get().map(|position| outcomes[position].clone())
                            }
                            Entry::Vacant(entry) => {
                                let bytes = cache.lookup(key);
                                entry.insert(bytes.as_ref().map(|_| i));
                                bytes.map(Ok)
                            }
                        };
                        if let Some(hit) = hit {
                            outcomes[i] = hit;
                            continue;
                        }
                    }
                    let group = &mut groups[route.shard(&key.0)];
                    if route.waves.is_some() {
                        let leader = *leaders.entry(key).or_insert(group.len());
                        if leader < group.len() {
                            group[leader].copies += 1;
                            aliases.push((i, group[leader].position));
                            continue;
                        }
                    }
                    group.push(ReadJob {
                        position: i,
                        copies: 1,
                        outcome: Err(Code::NotFound),
                    });
                }
                Err(error) => outcomes[i] = Err(error.code()),
            }
        }
        drop(leaders);
        let kind = route.batch_kind();
        let mut active = groups
            .iter_mut()
            .enumerate()
            .filter(|(_, jobs)| !jobs.is_empty())
            .collect::<Vec<_>>()
            .into_iter()
            .peekable();
        while let Some((group, jobs)) = active.next() {
            if active.peek().is_some()
                && let Some(_gate) = route.waves.as_ref().and_then(|w| w.read_pair())
            {
                let (other, more) = active.next().expect("nonempty group observed");
                let (first, second) = tokio::join!(
                    route.read_group(group, jobs, &r.digests, kind, completion::BATCH_REPLY_LIMIT),
                    route.read_group(other, more, &r.digests, kind, completion::BATCH_REPLY_LIMIT)
                );
                first?;
                second?;
            } else {
                route
                    .read_group(group, jobs, &r.digests, kind, completion::BATCH_REPLY_LIMIT)
                    .await?;
            }
        }
        for job in groups.into_iter().flatten() {
            // Every successful owner outcome passed verify_read. Wait for
            // all groups to complete before admitting any result from this RPC.
            if let (Some(cache), Some(lookups), Ok(bytes)) = (ram, &mut lookups, &job.outcome) {
                let key = parse(&r.digests[job.position]).expect("validated read job digest");
                if lookups.remove(&key).is_some() {
                    cache.admit_batch(key, bytes);
                }
            }
            outcomes[job.position] = job.outcome;
        }
        if let (Some(cache), Some(lookups)) = (ram, lookups) {
            for (key, hit) in lookups {
                if hit.is_none() {
                    cache.fail_batch(key);
                }
            }
        }
        for (i, leader) in aliases {
            outcomes[i] = outcomes[leader].clone();
        }
        let responses = r
            .digests
            .into_iter()
            .zip(outcomes)
            .map(|(digest, outcome)| {
                let (data, status) = match outcome {
                    Ok(bytes) => (bytes, None),
                    Err(c) => (Bytes::new(), failure(c)),
                };
                ReadItem {
                    digest: Some(digest),
                    data,
                    compressor: 0,
                    status,
                }
            })
            .collect();
        Ok(Response::new(api::BatchReadBlobsResponse { responses }))
    }
}

#[cfg(test)]
#[path = "cas/batch_wait_tests.rs"]
mod batch_wait_tests;

#[cfg(test)]
#[path = "cas/write_wait_oracle.rs"]
mod write_wait_oracle;

#[cfg(test)]
#[path = "cas/large_missing.rs"]
mod large_missing;

#[cfg(all(test, not(feature = "guest-lab")))]
#[path = "cas/large_unary_tests.rs"]
mod large_unary_tests;

#[cfg(test)]
#[path = "cas/live_write_tests.rs"]
mod live_write_tests;

#[cfg(all(test, not(feature = "guest-lab")))]
#[path = "cas/replacement_completion_tests.rs"]
mod replacement_completion_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_replies_can_only_contribute_requested_hash_and_size_pairs() {
        let digest = |data: &[u8]| api::Digest {
            hash: format!("{:x}", Sha256::digest(data)),
            size_bytes: data.len() as i64,
        };
        let a = digest(b"abc");
        let b = digest(b"def");
        let key_a = parse(&a).unwrap();
        let key_b = parse(&b).unwrap();
        let requested = HashSet::from([key_a, key_b]);
        let reply = |missing_blob_digests| api::FindMissingBlobsResponse {
            missing_blob_digests,
        };
        assert_eq!(
            verified_missing(&requested, reply(vec![b.clone(), a.clone(), b])).unwrap(),
            requested
        );
        assert!(
            verified_missing(&requested, reply(Vec::new()))
                .unwrap()
                .is_empty()
        );

        for invalid in [
            digest(b"xyz"),
            api::Digest {
                size_bytes: 4,
                ..a.clone()
            },
            api::Digest {
                size_bytes: -1,
                ..a.clone()
            },
            api::Digest {
                hash: "invalid".into(),
                ..a.clone()
            },
        ] {
            let error = verified_missing(&requested, reply(vec![a.clone(), invalid])).unwrap_err();
            assert_eq!(error.code(), Code::DataLoss);
        }
    }

    #[test]
    fn an_ok_status_never_substitutes_for_content_and_identity() {
        let digest = api::Digest {
            hash: format!("{:x}", Sha256::digest(b"good")),
            size_bytes: 4,
        };
        let valid = ReadItem {
            digest: Some(digest.clone()),
            data: Bytes::from_static(b"good"),
            ..Default::default()
        };
        assert_eq!(verify_read(&digest, valid.clone()).unwrap(), "good");
        for bad in [
            ReadItem {
                data: Bytes::from_static(b"bad!"),
                ..valid.clone()
            },
            ReadItem {
                digest: None,
                ..valid.clone()
            },
            ReadItem {
                compressor: 1,
                ..valid.clone()
            },
            ReadItem {
                status: failure(Code::NotFound),
                ..valid.clone()
            },
        ] {
            assert_eq!(verify_read(&digest, bad), Err(Code::DataLoss));
        }
    }
}

mod tree;
use super::{
    Authority, Cluster, WaveKind,
    cas::{check_live_write_time, live_lookup, live_write},
    live::ReplacementWrite,
    ranges::Plan,
};
use crate::bytestream::{FRAME, ReadRange, WriteIntake, resource, timed, transfer, validate_read};
use crate::frontend::{
    Frontend, OWNER_TIMEOUT,
    completion::{self, after_evidence},
    forward_until, ram,
    spool_lease::SpoolFile,
    stream::{Upload, frames, owner_write_status},
};
use crate::wire::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
    WriteResponse, byte_stream_client::ByteStreamClient, byte_stream_server::ByteStream,
};
use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT};
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::{sync::OwnedSemaphorePermit, time::Instant};
use tokio_stream::{Stream, StreamExt};
use tonic::{Code, Request, Response, Status, Streaming, codegen::BoxStream};

/// Only an action hit may use the large catalog's compact owner proof.
/// CAS presence checks and mutations retain their existing transfer rules.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum DependencyCheck {
    ActionHit,
    Presence,
    Publish,
}

// Leave time for fallback and downstream delivery even if a peer stalls.
pub(super) const PEER_TIMEOUT: Duration = Duration::from_secs(5);
const FIRST_FRAME_BUDGET: Duration = Duration::from_millis(200);
const REPAIR_BUDGET: Duration = Duration::from_secs(1);

/// Bound an entire peer payload transfer, including terminal status and
/// verification. Large fetches, uploads and verify-only readbacks share
/// one cap. Progress must never restart a peer's deadline.
pub(super) const fn payload_peer_timeout(size: u64) -> Duration {
    if size > OBJECT_LIMIT as u64 {
        Duration::from_secs(8)
    } else {
        PEER_TIMEOUT
    }
}

#[cfg(test)]
mod ack_tests;
#[cfg(test)]
mod buffered_budget_tests;
#[cfg(test)]
mod degraded_upload_tests;
pub(super) mod replay_fetch;
pub(super) mod replay_response;
pub(super) mod replay_upload;
#[cfg(test)]
mod shared_sealed_tests;
#[cfg(test)]
mod spool_pressure;
#[cfg(test)]
mod status_tests;
#[cfg(test)]
mod verify_completion_tests;

#[derive(Clone)]
enum VerifiedUpload {
    Buffered(Arc<Upload>),
    Sealed {
        spool: Arc<SpoolFile>,
        transfer: Arc<OwnedSemaphorePermit>,
    },
}

impl VerifiedUpload {
    fn len(&self) -> u64 {
        match self {
            Self::Buffered(payload) => payload.bytes.len() as u64,
            Self::Sealed { spool, .. } => spool.len(),
        }
    }
}

// These are actual attempts, not the omissions produced by the generic
// mirror scheduler. Hard errors always win over possible omissions.
type SealedReplies = [Option<Result<replay_upload::PeerAck, Status>>; 3];
type UploadReceipt = ([u8; 32], u64);

// Replay wraps peer errors so the other two proofs can finish. Observe
// these deadlines separately without skipping future sealed attempts.
fn sealed_deadlines(replies: &SealedReplies) -> impl Iterator<Item = usize> + '_ {
    replies
        .iter()
        .enumerate()
        .filter_map(|(slot, reply)| match reply {
            Some(Ok(replay_upload::PeerAck::Silent)) => Some(slot),
            Some(Err(error)) if error.code() == Code::DeadlineExceeded => Some(slot),
            _ => None,
        })
}

fn sealed_omission(replies: SealedReplies, tolerate_one: bool) -> Result<bool, Status> {
    let mut omitted = 0;
    let mut first = None;
    for reply in replies {
        match reply.ok_or_else(|| Status::internal("sealed replay member was not attempted"))?? {
            replay_upload::PeerAck::Committed => {}
            replay_upload::PeerAck::Disconnected(error) => {
                omitted += 1;
                first.get_or_insert(error);
            }
            replay_upload::PeerAck::Silent => {
                omitted += 1;
                if first.is_none() {
                    first = Some(Status::deadline_exceeded("owner timed out"));
                }
            }
        }
    }
    if omitted > usize::from(tolerate_one) {
        return Err(first.expect("omitted peers supplied a failure"));
    }
    Ok(omitted == 1)
}

async fn finish_sealed_wave(
    replies: SealedReplies,
    ticket: UploadReceipt,
    until: Instant,
    record: impl AsyncFnOnce(UploadReceipt) -> Result<(), Status>,
) -> Result<bool, Status> {
    finish_large_upload(sealed_omission(replies, true)?, ticket, until, record).await
}

#[derive(Clone, Copy)]
enum SharedSealedRoute {
    Active,
    PendingStationary,
    PendingMoving,
}

#[derive(Clone, Copy)]
enum SealedWave {
    Destination,
    Current,
}

async fn publish_shared_sealed_waves<F: Future<Output = Result<SealedReplies, Status>>>(
    receipt: UploadReceipt,
    route: SharedSealedRoute,
    send: impl Fn(SealedWave) -> F,
    publish: impl AsyncFnOnce(UploadReceipt, bool) -> Result<(), Status>,
) -> Result<(), Status> {
    if matches!(route, SharedSealedRoute::PendingMoving) {
        // Refuse before the current wave on any failed destination proof.
        // The operator may abort the exact pending CONFIG independently.
        sealed_omission(send(SealedWave::Destination).await?, false)?;
    }
    let replies = send(SealedWave::Current).await?;
    let omitted = sealed_omission(replies, matches!(route, SharedSealedRoute::Active))?;
    // Release the shared spool and transfer before catalog publication. A
    // late route change may need to acquire scratch to verify a new copy.
    drop(send);
    publish(receipt, omitted).await
}

// Both ingress sizes share the same outer timeout and need time to
// durably account for one absent owner before replying.
fn wave_deadline(until: Instant) -> Result<Instant, Status> {
    until
        .checked_sub(REPAIR_BUDGET)
        .filter(|&end| Instant::now() < end)
        .ok_or_else(|| Status::deadline_exceeded("replica upload budget exhausted"))
}

async fn finish_large_upload(
    omitted: bool,
    ticket: ([u8; 32], u64),
    until: Instant,
    record: impl AsyncFnOnce(([u8; 32], u64)) -> Result<(), Status>,
) -> Result<bool, Status> {
    let expired = || Status::deadline_exceeded("large authority upload deadline exhausted");
    if Instant::now() >= until {
        return Err(expired());
    }
    if !omitted {
        return Ok(false);
    }
    tokio::time::timeout_at(until, record(ticket))
        .await
        .map_err(|_| expired())??;
    if Instant::now() >= until {
        return Err(expired());
    }
    Ok(true)
}

fn sealed_replay_deadline(now: Instant, rpc_deadline: Option<Instant>) -> Instant {
    let replay_end = now + OWNER_TIMEOUT;
    rpc_deadline.map_or(replay_end, |end| replay_end.min(end))
}

fn sealed_peer_deadline(now: Instant, wave_end: Instant, size: u64) -> Instant {
    wave_end.min(now + payload_peer_timeout(size))
}

enum ReadAttempt {
    Verified,
    Deferred,
}

pub(super) fn blob_name(key: [u8; 32], size: u64) -> String {
    let hash = sha2::digest::Output::<Sha256>::from(key);
    format!("blobs/{hash:x}/{size}")
}

pub(super) async fn read_peer(
    peer: &Frontend,
    key: [u8; 32],
    size: u64,
    bytes: &mut Vec<u8>,
) -> Result<(), Status> {
    read_attempt(peer, &Plan::whole(key, size), bytes, None).await?;
    Ok(())
}

// Repair needs the entire first good copy for redistribution. Subsequent
// replicas and readbacks still require fresh whole-object verification.
pub(super) async fn check_peer(
    peer: &Frontend,
    key: [u8; 32],
    size: u64,
    local_verify: bool,
) -> Result<(), Status> {
    read_attempt(
        peer,
        &Plan::verify_only(key, size, local_verify),
        &mut Vec::new(),
        None,
    )
    .await?;
    Ok(())
}

pub(super) async fn check_disposable_sources<'a>(
    primary: &'a Frontend,
    alternatives: impl IntoIterator<Item = &'a Frontend>,
    (key, size): crate::action_record::Edge,
    request_deadline: Instant,
) -> Result<(), Status> {
    let deadline = request_deadline.min(Instant::now() + payload_peer_timeout(size));
    let plan = Plan::verify_only(key, size, true);
    // The roster yields only actual homes, at most one attempt per slot.
    // Every attempt spends the remainder of the same dependency budget.
    for peer in std::iter::once(primary).chain(alternatives) {
        match verify_at_owner(peer, &plan, Some(deadline)).await {
            Err(error) if error.code() == Code::NotFound => continue,
            result => return result.map(|_| ()),
        }
    }
    Err(Status::not_found(
        "blob missing from disposable CAS placement",
    ))
}

// The trusted owner performs a fresh whole-object verification. A compact
// receipt is valid for this one dependency only. Never use it for blob data.
async fn verify_at_owner(
    peer: &Frontend,
    plan: &Plan,
    disposable_deadline: Option<Instant>,
) -> Result<ReadAttempt, Status> {
    use crate::incoming::{CYCLE_PREFIX, LARGE_REPLICA, REPLICA};
    use crate::wire::forge::migration::v1::Entry;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tower::ServiceExt as _;
    let disposable = disposable_deadline.is_some();
    if disposable_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        return Err(Status::deadline_exceeded("owner timed out"));
    }
    let invalid = || Status::data_loss("invalid owner verification receipt");
    let refusal = |error: Status| {
        // Legacy refusals and errors after a successful opening must not
        // carry another identity.
        let metadata = error.metadata();
        if metadata.contains_key(REPLICA) || metadata.contains_key(LARGE_REPLICA) {
            invalid()
        } else {
            error
        }
    };
    let interrupted = |error| after_evidence(refusal(error));
    let expected = peer
        .replica
        .as_ref()
        .ok_or_else(|| Status::failed_precondition("verification requires a pinned owner"))?;
    let cycle = disposable && expected.as_bytes().starts_with(CYCLE_PREFIX);
    let received_headers = AtomicBool::new(false);
    let channel = if disposable {
        peer.request_channel(&peer.read_bodies, "owner read queue full")?
    } else {
        peer.unary_channel()?
    };
    let channel = channel.map_response(|reply: hyper::Response<tonic::body::Body>| {
        // Observe the opening before the gRPC decoder separates status from headers.
        if disposable {
            received_headers.store(true, Ordering::Relaxed);
        }
        completion::receipt(reply)
    });
    let mut client = tonic::client::Grpc::new(channel)
        .max_decoding_message_size(64)
        .max_encoding_message_size(64);
    let request = Entry {
        digest: plan.key.to_vec(),
        size: plan.size as u64,
    };
    // A unary decoder drains extra messages and merges headers with trailers.
    // Read the same RPC as a stream so neither can mask a malformed receipt.
    let check = async {
        client.ready().await.map_err(|error| {
            if disposable {
                Status::from_error(Box::new(error))
            } else {
                Status::unavailable("owner unavailable")
            }
        })?;
        let mut request = Request::new(request);
        if let Some(deadline) = disposable_deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Status::deadline_exceeded("owner timed out"));
            }
            request.set_timeout(remaining);
        }
        let reply = client
            .server_streaming(
                request,
                hyper::http::uri::PathAndQuery::from_static(
                    "/forge.migration.v1.ContentVerifier/Verify",
                ),
                tonic_prost::ProstCodec::<Entry, Entry>::default(),
            )
            .await
            .map_err(|error| {
                if cycle {
                    // The owner transport has already checked the original
                    // envelope, including the exact echo on opening NotFound.
                    // Tonic retains that echo in the decoded Status.
                    error
                } else {
                    refusal(error)
                }
            })?;
        let pins = reply.metadata().get_all(REPLICA);
        let mut ids = pins.iter();
        if ids.next().map(|v| v.as_encoded_bytes()) != Some(expected.as_bytes())
            || ids.next().is_some()
            || reply.metadata().contains_key(LARGE_REPLICA)
        {
            return Err(invalid());
        }
        let mut body = completion::body(reply)?;
        // After success-form headers, even a status before the first
        // receipt is an incomplete response, never evidence of absence.
        let entry = body
            .message()
            .await
            .map_err(interrupted)?
            .ok_or_else(invalid)?;
        if entry.digest != plan.key
            || entry.size != plan.size as u64
            || body.message().await.map_err(interrupted)?.is_some()
        {
            return Err(invalid());
        }
        let trailers = completion::finish(&mut body).await.map_err(interrupted)?;
        if trailers.contains_key(REPLICA) || trailers.contains_key(LARGE_REPLICA) {
            return Err(invalid());
        }
        Ok(Response::new(()))
    };
    let outcome = if let Some(deadline) = disposable_deadline {
        crate::frontend::owner_response(super::disposable::proof_until(deadline, check).await)
    } else {
        forward_until(
            check,
            Instant::now() + payload_peer_timeout(plan.size as u64),
        )
        .await
    };
    if disposable
        && !received_headers.load(Ordering::Relaxed)
        && outcome
            .as_ref()
            .err()
            .is_some_and(crate::frontend::disconnected)
    {
        return Err(Status::not_found("storage owner absent"));
    }
    outcome?;
    Ok(ReadAttempt::Verified)
}

async fn read_attempt(
    peer: &Frontend,
    plan: &Plan,
    bytes: &mut Vec<u8>,
    first_budget: Option<Duration>,
) -> Result<ReadAttempt, Status> {
    if plan.at_owner {
        return verify_at_owner(peer, plan, None).await;
    }
    let now = Instant::now();
    let cutoff = first_budget.map(|budget| now + budget);
    let until = now + payload_peer_timeout(plan.size as u64);
    let call = fetch(peer, plan, bytes, cutoff);
    Ok(forward_until(call, until).await?.into_inner())
}

pub(super) async fn write_peer(
    peer: &Frontend,
    name: String,
    payload: &Arc<Upload>,
) -> Result<(), Status> {
    let channel = peer.dispatch(peer.upload_slot()?)?;
    write_channel(channel, name, payload, Instant::now() + PEER_TIMEOUT).await
}

pub(super) async fn write_channel(
    channel: crate::frontend::RequestChannel,
    name: String,
    payload: &Arc<Upload>,
    until: Instant,
) -> Result<(), Status> {
    let body = tokio_stream::iter(frames(name, payload));
    let reply = forward_until(completion::write(channel, body), until).await?;
    if reply.get_ref().committed_size != payload.bytes.len() as i64 {
        return Err(Status::data_loss("unexpected replica acknowledgement"));
    }
    Ok(())
}

pub(super) async fn open_replica(
    peer: &Frontend,
    plan: &Plan,
) -> Result<Streaming<ReadResponse>, Status> {
    // A successful trailer cannot turn a gateway error into a verified read.
    use tower::ServiceExt as _;
    let channel = peer
        .request_channel(&peer.read_bodies, "owner read queue full")?
        .map_response(completion::receipt);
    let mut client = ByteStreamClient::new(channel).max_decoding_message_size(FRAME + 16);
    let input = client
        .read(ReadRequest {
            resource_name: blob_name(plan.key, plan.size as u64),
            read_offset: plan.offset as i64,
            read_limit: if plan.whole_read() {
                0
            } else {
                plan.length as i64
            },
        })
        .await?;
    completion::body(input)
}

async fn fetch(
    peer: &Frontend,
    plan: &Plan,
    bytes: &mut Vec<u8>,
    first_deadline: Option<Instant>,
) -> Result<Response<ReadAttempt>, Status> {
    receive_replica(
        open_replica(peer, plan),
        plan,
        bytes,
        first_deadline,
        async |body| {
            completion::finish(body).await.map_err(after_evidence)?;
            Ok(())
        },
    )
    .await
    .map(Response::new)
}

async fn receive_replica<S: Stream<Item = Result<ReadResponse, Status>> + Unpin>(
    opening: impl Future<Output = Result<S, Status>>,
    plan: &Plan,
    bytes: &mut Vec<u8>,
    deadline: Option<Instant>,
    complete: impl AsyncFnOnce(&mut S) -> Result<(), Status>,
) -> Result<ReadAttempt, Status> {
    let (first, mut input) = if let Some(deadline) = deadline {
        let first_frame = async {
            let mut input = opening.await?;
            let first = input.next().await;
            Ok::<_, Status>((first, input))
        };
        match tokio::time::timeout_at(deadline, first_frame).await {
            Ok(result) => result?,
            Err(_) => return Ok(ReadAttempt::Deferred),
        }
    } else {
        (None, opening.await?)
    };
    let frames = tokio_stream::iter(first).chain(&mut input);
    let blocks = verify_frames(frames, plan, bytes).await?;
    complete(&mut input).await?;
    plan.publish(blocks);
    Ok(ReadAttempt::Verified)
}

#[cfg(test)]
async fn collect(
    input: impl Stream<Item = Result<ReadResponse, Status>> + Unpin,
    plan: &Plan,
    bytes: &mut Vec<u8>,
) -> Result<(), Status> {
    receive_replica(
        std::future::ready(Ok(input)),
        plan,
        bytes,
        None,
        async |_| Ok(()),
    )
    .await
    .map(|_| ())
}

pub(super) async fn verify_frames(
    mut input: impl Stream<Item = Result<ReadResponse, Status>> + Unpin,
    plan: &Plan,
    bytes: &mut Vec<u8>,
) -> Result<Option<super::ranges::Blocks>, Status> {
    bytes.clear();
    let mut hash = Sha256::new();
    let mut count = 0;
    let mut received = 0;
    let mut blocks = plan.blocks();
    while let Some(frame) = input.next().await {
        let frame = if count == 0 {
            frame?
        } else {
            frame.map_err(after_evidence)?
        };
        count += 1;
        let len = frame.data.len();
        if count > 16384 || len == 0 || len > FRAME || len > plan.length - received {
            return Err(Status::data_loss("invalid replica frame"));
        }
        if plan.whole_read() {
            hash.update(&frame.data);
        }
        if let Some(blocks) = &mut blocks {
            blocks.feed(&frame.data);
        }
        let end = received + len;
        let start = received.max(plan.retain.start);
        let stop = end.min(plan.retain.end);
        if start < stop {
            bytes.extend_from_slice(&frame.data[start - received..stop - received]);
        }
        if received >> 20 != end >> 20 {
            tokio::task::yield_now().await;
        }
        received = end;
    }
    if received != plan.length || !plan.verified(hash, bytes).await {
        return Err(Status::data_loss("invalid replica content"));
    }
    Ok(blocks)
}

impl Cluster {
    fn check_stream_replacement_profile(&self) -> Result<(), Status> {
        if self.spool.is_some()
            && (self.replacement_group().is_some()
                || (0..self.shards.len()).any(|group| self.masked_member(group).is_some()))
        {
            return Err(Status::failed_precondition(
                "replica replacement is unavailable with cluster spooling",
            ));
        }
        Ok(())
    }

    async fn upload_status_omitted(
        &self,
        group: usize,
        request: QueryWriteStatusRequest,
        size: u64,
        serial: bool,
    ) -> Result<bool, Status> {
        let query = async move |channel: crate::frontend::RequestChannel| {
            let call = owner_write_status(channel, request.clone());
            let reply = forward_until(call, Instant::now() + PEER_TIMEOUT)
                .await?
                .into_inner();
            if !reply.complete {
                return Err(Status::not_found("incomplete replica"));
            }
            if reply.committed_size != size as i64 {
                return Err(Status::data_loss("unexpected replica size"));
            }
            Ok(())
        };
        let replies = if serial {
            self.serial_lookup(group, WaveKind::Lookup, query).await?
        } else {
            self.mirror_wave(group, WaveKind::Lookup, query).await?
        };
        Ok(replies.iter().any(Option::is_none))
    }

    async fn sealed_attempts(
        &self,
        group: usize,
        name: String,
        spool: Arc<SpoolFile>,
        transfer: Arc<OwnedSemaphorePermit>,
        until: Instant,
        allow_silence: bool,
    ) -> Result<SealedReplies, Status> {
        let size = spool.len();
        let wave_end = wave_deadline(until)?;
        // Reuse the body budget without cooldown omissions. Each call must
        // prove an exact commit or report an eligible omission.
        let mut wave = self.clone();
        wave.tolerate_one = false;
        let replies = wave
            .mirror_wave(group, WaveKind::Upload, async move |channel| {
                let deadline = sealed_peer_deadline(Instant::now(), wave_end, size);
                Ok(replay_upload::send_degraded(
                    channel,
                    &name,
                    spool.clone(),
                    transfer.clone(),
                    deadline,
                    allow_silence,
                )
                .await)
            })
            .await?;
        if let Some(metrics) = self.mirror_metrics(group) {
            for slot in sealed_deadlines(&replies) {
                metrics.peers[slot].deadline_failures.add(1);
            }
        }
        Ok(replies)
    }

    fn check_shared_sealed_view(&self, revision: i64) -> Result<(), Status> {
        self.check_stream_replacement_profile()?;
        // The prepared view is strict. Only the committed view can charge
        // a degraded write to the repair ledger. A protected large epoch
        // carries its lifecycle serial through both publication paths.
        let pending = self.staging.is_some();
        if revision <= 0
            || self.spool.is_none()
            || self.debt.is_some()
            || self.tolerate_one == pending
        {
            return Err(Status::failed_precondition(
                "sealed quorum uploads require an active or prepared large roster",
            ));
        }
        Ok(())
    }

    fn shared_sealed_pins(&self) -> Result<Vec<hyper::header::HeaderValue>, Status> {
        self.shards
            .iter()
            .flatten()
            .map(|peer| {
                peer.replica
                    .as_ref()
                    .filter(|pin| pin.as_bytes().starts_with(b"large-v1."))
                    .cloned()
                    .ok_or_else(|| {
                        Status::failed_precondition(
                            "sealed quorum uploads require pinned large owners",
                        )
                    })
            })
            .collect()
    }

    async fn write_shared_sealed(
        &self,
        receipt: UploadReceipt,
        name: &str,
        spool: Arc<SpoolFile>,
        transfer: Arc<OwnedSemaphorePermit>,
        until: Instant,
    ) -> Result<(), Status> {
        let catalog = self
            .catalog()
            .filter(|catalog| catalog.large())
            .ok_or_else(|| {
                Status::failed_precondition("sealed quorum uploads require a large catalog")
            })?;
        let expired = || Status::deadline_exceeded("sealed quorum upload deadline exhausted");
        tokio::time::timeout_at(until, async {
            let admitted = catalog.preflight(&[receipt]).await?;
            let (view, revision, rebuilding) = self.admitted_route(Some(&admitted))?;
            drop(admitted);
            let route = view.as_ref();
            route.check_shared_sealed_view(revision)?;
            let pins = route.shared_sealed_pins()?;
            let group = route.shard(&receipt.0);
            let target = route
                .destination()
                .filter(|target| target.shard(&receipt.0) != group);
            let admission = if let Some(target) = target {
                target.check_stream_replacement_profile()?;
                if target.tolerate_one || target.spool.is_none() {
                    return Err(Status::failed_precondition(
                        "sealed quorum upload destination requires a strict large roster",
                    ));
                }
                target.shared_sealed_pins()?;
                SharedSealedRoute::PendingMoving
            } else if route.staging.is_some() {
                SharedSealedRoute::PendingStationary
            } else {
                SharedSealedRoute::Active
            };
            publish_shared_sealed_waves(
                receipt,
                admission,
                move |wave| {
                    let spool = spool.clone();
                    let transfer = transfer.clone();
                    async move {
                        let (writer, end) = match wave {
                            SealedWave::Current => (route, until),
                            SealedWave::Destination => (
                                target.ok_or_else(|| {
                                    Status::internal("missing sealed destination")
                                })?,
                                route.destination_deadline(until),
                            ),
                        };
                        writer
                            .sealed_attempts(
                                writer.shard(&receipt.0),
                                name.to_owned(),
                                spool,
                                transfer,
                                end,
                                !rebuilding && matches!(admission, SharedSealedRoute::Active),
                            )
                            .await
                    }
                },
                async |item, omitted| {
                    if Instant::now() >= until {
                        return Err(expired());
                    }
                    if omitted {
                        catalog
                            .enqueue_repairs_from_at(
                                &pins,
                                route.receipt_serial(),
                                revision,
                                &[item],
                            )
                            .await?;
                        if let Some(metrics) = route.mirror_metrics(group) {
                            metrics.degraded_write_items.add(1);
                        }
                        return Ok(());
                    }
                    // A definite CONFIG compare loss can re-stage verified
                    // bytes through the normal routed publication path. A
                    // lost mutation reply remains an error.
                    self.publish_routed(
                        catalog,
                        route,
                        revision,
                        super::catalog::Publication::Stream(&[item]),
                    )
                    .await
                },
            )
            .await
        })
        .await
        .map_err(|_| expired())??;
        if Instant::now() >= until {
            return Err(expired());
        }
        Ok(())
    }

    /// The last wave consumes the caller's reference. Once its HTTP/2
    /// bodies drain, no upload slot is held by a repair transaction.
    /// Return whether the repair record also published the receipt.
    async fn write_upload(
        &self,
        key: [u8; 32],
        name: &str,
        payload: VerifiedUpload,
        until: Option<Instant>,
        replacement: Option<Arc<ReplacementWrite>>,
        revision: i64,
    ) -> Result<bool, Status> {
        check_live_write_time(until)?;
        let group = self.shard(&key);
        let name = name.to_owned();
        let payload = match payload {
            VerifiedUpload::Buffered(payload) => payload,
            VerifiedUpload::Sealed { spool, transfer } => {
                self.check_stream_replacement_profile()?;
                let until = until.ok_or_else(|| Status::internal("missing replay deadline"))?;
                if self.tolerate_one {
                    let size = spool.len();
                    let replies = self
                        .sealed_attempts(group, name, spool, transfer, until, false)
                        .await?;
                    let degraded = finish_sealed_wave(replies, (key, size), until, async |item| {
                        self.record(vec![item]).await
                    })
                    .await?;
                    if degraded && let Some(metrics) = self.mirror_metrics(group) {
                        metrics.degraded_write_items.add(1);
                    }
                    // Local publication has no catalog receipt to suppress.
                    return Ok(false);
                }
                self.mirror_wave(group, WaveKind::Upload, async move |channel| {
                    replay_upload::send(channel, &name, spool.clone(), transfer.clone(), until)
                        .await
                })
                .await?;
                return Ok(false);
            }
        };
        let size = payload.bytes.len() as u64;
        let large_deadline = until.filter(|_| self.tolerate_one && self.spool.is_some());
        let wave_end = large_deadline.map(wave_deadline).transpose()?;
        let wave = self.mirror_wave(group, WaveKind::Upload, async move |channel| {
            let peer_end = Instant::now() + PEER_TIMEOUT;
            let deadline = match wave_end {
                Some(end) => end.min(peer_end),
                None => until.unwrap_or(peer_end),
            };
            check_live_write_time(Some(deadline))?;
            write_channel(channel, name.clone(), &payload, deadline).await
        });
        let acknowledgements = match wave_end {
            Some(end) => tokio::time::timeout_at(end, wave)
                .await
                .map_err(|_| Status::deadline_exceeded("buffered replica wave timed out"))??,
            None => wave.await?,
        };
        let omitted = acknowledgements.iter().any(Option::is_none);
        if let Some(end) = large_deadline {
            finish_large_upload(omitted, (key, size), end, async |item| {
                self.record_mutation_at(vec![item], None, revision).await
            })
            .await?;
        } else {
            if replacement.is_some() {
                let exact = self.masked_member(group).is_some_and(|masked| {
                    acknowledgements
                        .iter()
                        .enumerate()
                        .all(|(member, ack)| ack.is_none() == (member == masked))
                });
                if !exact {
                    return Err(Status::failed_precondition(
                        "replacement requires both surviving replicas",
                    ));
                }
            }
            if omitted {
                self.record_mutation_at(vec![(key, size)], replacement, revision)
                    .await?;
            }
        }
        if omitted {
            if let Some(metrics) = self.mirror_metrics(group) {
                metrics.degraded_write_items.add(1);
            }
            return Ok(self.catalog().is_some());
        }
        Ok(false)
    }

    #[cfg(test)]
    async fn write_verified(
        &self,
        key: [u8; 32],
        name: &str,
        payload: VerifiedUpload,
    ) -> Result<Response<WriteResponse>, Status> {
        self.write_verified_until(key, name, payload, None).await
    }

    async fn write_verified_until(
        &self,
        key: [u8; 32],
        name: &str,
        payload: VerifiedUpload,
        rpc_deadline: Option<Instant>,
    ) -> Result<Response<WriteResponse>, Status> {
        let payload = match payload {
            VerifiedUpload::Sealed { spool, transfer }
                if self.catalog().is_some_and(|catalog| catalog.large()) =>
            {
                let size = spool.len();
                let until = sealed_replay_deadline(Instant::now(), rpc_deadline);
                self.write_shared_sealed((key, size), name, spool, transfer, until)
                    .await?;
                return Ok(Response::new(WriteResponse {
                    committed_size: size as i64,
                }));
            }
            payload => payload,
        };
        let sealed = matches!(&payload, VerifiedUpload::Sealed { .. });
        if sealed && !matches!(&self.actions, Authority::Local(_)) {
            return Err(Status::failed_precondition(
                "sealed uploads require a local authority",
            ));
        }
        let size = payload.len();
        let receipt = [(key, size)];
        let admission = if let Some(catalog) = self.catalog() {
            Some(catalog.preflight(&receipt).await?)
        } else {
            None
        };
        // Select placement after verification. The live authority's outer
        // handler holds its route and writer guard through both waves.
        let (view, revision, _) = self.admitted_route(admission.as_ref())?;
        let pending = admission.is_some_and(|check| !check.missing.is_empty());
        let route = view.as_ref();
        route.check_stream_replacement_profile()?;
        let group = route.shard(&key);
        if sealed
            && route.tolerate_one
            && (route.spool.is_none() || route.debt.is_some() || route.staging.is_some())
        {
            return Err(Status::failed_precondition(
                "degraded sealed uploads require a fixed local large authority",
            ));
        }
        let replay_deadline = if sealed {
            Some(sealed_replay_deadline(Instant::now(), rpc_deadline))
        } else {
            rpc_deadline
        };
        let (recorded, writer, revision) = if route.replacement_group() == Some(group) {
            if !route.tolerate_one || route.masked_member(group).is_none() {
                return Err(Status::failed_precondition(
                    "replacement requires one masked replica",
                ));
            }
            let replacement = route.admit_replacement_write()?;
            let until = replay_deadline.unwrap_or_else(|| Instant::now() + PEER_TIMEOUT);
            // Keep the replacement lease through the candidate, the two
            // survivors and the durable repair record.
            let recorded = live_write(until, async {
                let VerifiedUpload::Buffered(buffered) = &payload else {
                    return Err(Status::failed_precondition(
                        "replacement requires a buffered upload",
                    ));
                };
                let peer = replacement.candidate();
                let channel = peer.dispatch(peer.upload_slot()?)?;
                write_channel(channel, name.to_owned(), buffered, until).await?;
                route
                    .write_upload(key, name, payload, Some(until), Some(replacement), revision)
                    .await
            })
            .await?;
            (recorded, std::borrow::Cow::Borrowed(route), revision)
        } else if let Some(target) = route.destination()
            && target.shard(&key) != group
        {
            let until = replay_deadline.unwrap_or_else(|| Instant::now() + PEER_TIMEOUT);
            live_write(until, async {
                // Per-peer deadlines retain observed failures from a wave
                // while leaving the source enough time after a permitted abort.
                let end = route.destination_deadline(until);
                let staged = route.resolve_destination(
                    target
                        .write_upload(key, name, payload.clone(), Some(end), None, revision)
                        .await,
                );
                let (writer, revision) = self.after_destination(route, revision, staged).await?;
                let recorded = writer
                    .write_upload(key, name, payload, Some(until), None, revision)
                    .await?;
                Ok((recorded, writer, revision))
            })
            .await?
        } else {
            let recorded = route
                .write_upload(key, name, payload, replay_deadline, None, revision)
                .await?;
            (recorded, std::borrow::Cow::Borrowed(route), revision)
        };
        // The degraded path already published the receipt atomically
        // with the ticket. Do not repeat that metadata operation.
        // A large catalog can activate protection while a duplicate is
        // with the owners, including a write admitted at serial zero.
        if !recorded
            && let Some(catalog) = self.catalog()
            && (pending || writer.receipt_serial() != 0 || catalog.large())
        {
            self.publish_routed(
                catalog,
                &writer,
                revision,
                super::catalog::Publication::Stream(&receipt),
            )
            .await?;
        }
        Ok(Response::new(WriteResponse {
            committed_size: size as i64,
        }))
    }

    async fn read_candidate(
        &self,
        group: usize,
        member: usize,
        plan: &Plan,
        bytes: &mut Vec<u8>,
        first_budget: Option<Duration>,
    ) -> Result<ReadAttempt, Status> {
        if let Some(metrics) = self.mirror_metrics(group) {
            metrics.peers[member].read_attempts.add(1);
        }
        let peer = &self.shards[group][member];
        read_attempt(peer, plan, bytes, first_budget).await
    }

    /// Complete a standard upload with an already acquired transfer permit.
    pub(super) async fn write_standard_intake(
        &self,
        intake: WriteIntake,
    ) -> Result<Response<WriteResponse>, Status> {
        let ((key, name, bytes), permit) = intake.buffered().await?;
        self.finish_buffered_write(key, name, bytes, permit, None)
            .await
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(super) async fn write_named_intake(
        &self,
        intake: WriteIntake,
        canonical: crate::bytestream::CanonicalUpload,
    ) -> Result<Response<WriteResponse>, Status> {
        assert!(self.spool.is_none());
        let ((key, name, bytes), permit) = intake.buffered_as(canonical).await?;
        self.finish_buffered_write(key, name, bytes, permit, None)
            .await
    }

    async fn finish_buffered_write(
        &self,
        key: [u8; 32],
        name: String,
        bytes: Vec<u8>,
        permit: OwnedSemaphorePermit,
        rpc_deadline: Option<Instant>,
    ) -> Result<Response<WriteResponse>, Status> {
        // Keep a large digest check cancellable without detaching the buffer
        // from its permit or queuing work on the blocking pool.
        let mut hash = Sha256::new();
        for chunk in bytes.chunks(1 << 20) {
            hash.update(chunk);
            tokio::task::yield_now().await;
        }
        if <[u8; 32]>::from(hash.finalize()) != key {
            return Err(Status::invalid_argument("upload digest mismatch"));
        }
        self.write_verified_until(
            key,
            &name,
            VerifiedUpload::Buffered(Arc::new(Upload {
                bytes,
                _transfer: permit,
            })),
            rpc_deadline,
        )
        .await
    }

    pub(super) async fn stream_permit(&self) -> Result<OwnedSemaphorePermit, Status> {
        let pool = self.transport();
        transfer(&pool.transfers, &pool.transfer_waiters).await
    }

    async fn replay_read(
        &self,
        range: crate::bytestream::ReadRange,
        permit: OwnedSemaphorePermit,
        until: Instant,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let lease = self
            .spool
            .as_ref()
            .filter(|_| range.size <= LARGE_OBJECT_LIMIT as u64)
            .ok_or_else(|| Status::not_found("blob exceeds owner limit"))?;
        let transfer = Arc::new(permit);
        let group = self.shard(&range.key);
        let mut failure = Status::not_found("missing blob");
        for member in self.rotation.order(group) {
            let peer = &self.shards[group][member];
            if let Some(metrics) = self.mirror_metrics(group) {
                metrics.peers[member].read_attempts.add(1);
            }
            let deadline = until.min(Instant::now() + payload_peer_timeout(range.size));
            match replay_fetch::foreground(
                peer,
                range.key,
                range.size,
                lease,
                transfer.clone(),
                deadline,
                range.start..range.end,
            )
            .await
            {
                Ok(payload) => {
                    if let Some(metrics) = self.mirror_metrics(group) {
                        metrics.peers[member].read_selected_items.add(1);
                    }
                    let output = match payload {
                        replay_fetch::ReadPayload::Spooled(spool) => {
                            replay_response::stream(spool, range.start..range.end, transfer, until)
                        }
                        replay_fetch::ReadPayload::Buffered(bytes) => {
                            replay_response::buffered(bytes, range.start, transfer, until)
                        }
                    };
                    return Ok(Response::new(output));
                }
                Err(error) if replay_fetch::is_local_failure(&error) => return Err(error),
                Err(error) => {
                    self.observe_failure(group, member, &error);
                    if error.code() != Code::NotFound && failure.code() != Code::DataLoss {
                        failure = error;
                    }
                }
            }
        }
        Err(failure)
    }

    fn verification_limit(&self) -> usize {
        if self.spool.is_some() {
            LARGE_OBJECT_LIMIT
        } else {
            OBJECT_LIMIT
        }
    }

    /// Large catalog file publications may omit one pinned identity for
    /// the whole closure. Only a fresh refusal or reset at stream open
    /// qualifies. A status, missing blob, partial body or failed trailer
    /// always fails the proof, even if two other replicas were verified.
    pub(super) async fn verify_publication_file(
        &self,
        key: [u8; 32],
        size: u64,
        omitted: &mut Option<hyper::header::HeaderValue>,
    ) -> Result<bool, Status> {
        self.check_stream_replacement_profile()?;
        let _permit = self.stream_permit().await?;
        if size > self.verification_limit() as u64 {
            return Err(Status::not_found("blob exceeds owner limit"));
        }
        let plan = Plan::verify_only(key, size, false);
        let group = self.shard(&key);
        let mut degraded = false;
        for (member, peer) in self.shards[group].iter().enumerate() {
            let pin = peer.replica.as_ref().ok_or_else(|| {
                Status::failed_precondition("degraded publication requires pinned owners")
            })?;
            if let Some(metrics) = self.mirror_metrics(group) {
                metrics.peers[member].read_attempts.add(1);
            }
            let until = Instant::now() + payload_peer_timeout(size);
            let opening = async { open_replica(peer, &plan).await.map(Response::new) };
            let input = match forward_until(opening, until).await {
                Err(error)
                    if crate::frontend::disconnected(&error)
                        && !degraded
                        && omitted.as_ref().is_none_or(|owner| owner == pin) =>
                {
                    *omitted = Some(pin.clone());
                    degraded = true;
                    continue;
                }
                result => result?.into_inner(),
            };
            // Opening and body share one deadline. Do not classify a body
            // error as an omission, even before the first DATA message.
            let body = async {
                receive_replica(
                    std::future::ready(Ok(input)),
                    &plan,
                    &mut Vec::new(),
                    None,
                    async |stream| {
                        completion::finish(stream).await.map_err(after_evidence)?;
                        Ok(())
                    },
                )
                .await
                .map(Response::new)
            };
            forward_until(body, until).await?;
        }
        Ok(degraded)
    }

    pub(super) async fn verify_dependency(
        &self,
        key: [u8; 32],
        size: u64,
        check: DependencyCheck,
    ) -> Result<bool, Status> {
        self.check_stream_replacement_profile()?;
        let _permit = self.stream_permit().await?;
        if size > self.verification_limit() as u64 {
            return Err(Status::not_found("blob exceeds owner limit"));
        }
        let at_owner = match check {
            DependencyCheck::Publish => self.verify_mutations_at_owner(),
            DependencyCheck::Presence => self.local_verify,
            DependencyCheck::ActionHit => {
                self.local_verify || self.catalog().is_some_and(|c| c.large_action_proofs())
            }
        };
        let plan = Plan::verify_only(key, size, at_owner);
        if check != DependencyCheck::Publish {
            self.fetch_verified(&plan, None).await?;
            return Ok(false);
        }
        let mut bytes = Vec::new();
        let mut skipped = false;
        let group = self.shard(&key);
        let masked = self.masked_member(group);
        for member in 0..self.shards[group].len() {
            let read = self.read_candidate(group, member, &plan, &mut bytes, None);
            if let Err(error) = self.mirror(group, member, &mut skipped, read).await {
                if self.tolerate_one
                    && !skipped
                    && masked.is_none()
                    && error.code() == Code::NotFound
                {
                    skipped = true;
                } else {
                    return Err(error);
                }
            }
        }
        Ok(skipped)
    }

    // Reuse one charged buffer. Never splice a failed replica's prefix into
    // another read. Authenticate the whole response against the selected plan.
    async fn fetch_verified(
        &self,
        plan: &Plan,
        first_budget: Option<Duration>,
    ) -> Result<Vec<u8>, Status> {
        // Only an action dependency that retains no payload may traverse
        // the ordinary verification path above the in-memory limit.
        if plan.size > self.verification_limit() || plan.retain.len() > OBJECT_LIMIT {
            return Err(Status::not_found("blob exceeds owner limit"));
        }
        let mut bytes = Vec::with_capacity(plan.retain.len());
        let mut failure = Status::not_found("missing blob");
        let group = self.shard(&plan.key);
        let masked = self.masked_member(group);
        let mut eligible = self
            .rotation
            .order(group)
            .into_iter()
            .filter(|&member| masked != Some(member));
        let primary = eligible.next().expect("a replacement leaves two survivors");
        let mut deferred = false;
        for (index, member) in std::iter::once(primary)
            .chain(eligible)
            .chain(std::iter::once(primary))
            .enumerate()
        {
            if index != 0 && member == primary && !deferred {
                break;
            }
            let budget = if index == 0 { first_budget } else { None };
            match self
                .read_candidate(group, member, plan, &mut bytes, budget)
                .await
            {
                Ok(ReadAttempt::Verified) => {
                    if let Some(metrics) = self.mirror_metrics(group) {
                        metrics.peers[member].read_selected_items.add(1);
                    }
                    return Ok(bytes);
                }
                // A short read budget is local to this request. It must not
                // mark a transport timeout or create a write cooldown.
                Ok(ReadAttempt::Deferred) => deferred = true,
                Err(error) => {
                    self.observe_failure(group, member, &error);
                    if error.code() != Code::NotFound && failure.code() != Code::DataLoss {
                        failure = error;
                    }
                }
            }
        }
        Err(failure)
    }

    async fn read_frames(
        &self,
        range: &ReadRange,
        deadline: Instant,
    ) -> Result<BoxStream<ReadResponse>, Status> {
        let budget = self.early_fallback.then_some(FIRST_FRAME_BUDGET);
        if let Some(cache) = &self.ram {
            if let Some(bytes) = cache.get(range) {
                return Ok(ram::frames(bytes, range));
            }
            if cache.can_fill(range) {
                // Candidate selection still verifies the complete object.
                // A partial range proof cannot populate the RAM cache.
                let bytes = if cache.coalesces() {
                    let route = self.clone();
                    let fill_cache = cache.clone();
                    cache
                        .coalesce(range, deadline, move |range| async move {
                            let plan = Plan::whole(range.key, range.size);
                            fill_cache
                                .fill_verified(
                                    &range,
                                    deadline,
                                    route.fetch_verified(&plan, budget),
                                )
                                .await
                        })
                        .await?
                } else {
                    let plan = Plan::whole(range.key, range.size);
                    cache
                        .fill_verified(range, deadline, self.fetch_verified(&plan, budget))
                        .await?
                };
                return Ok(ram::frames(bytes, range));
            }
        }
        let plan = self.proofs.streaming(range);
        let bytes = self.fetch_verified(&plan, budget).await?;
        let base = plan.offset + plan.retain.start;
        let mut data =
            Bytes::from(bytes).slice(range.start as usize - base..range.end as usize - base);
        let stream = tokio_stream::iter(std::iter::from_fn(move || {
            if data.is_empty() {
                return None;
            }
            Some(Ok(ReadResponse {
                data: data.split_to(data.len().min(FRAME)),
            }))
        }));
        Ok(Box::pin(stream))
    }
}

#[tonic::async_trait]
impl ByteStream for Cluster {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let range = validate_read(request.get_ref())?;
        let admission = if let Some(catalog) = self.catalog() {
            // The canonical empty object has neither a catalog row nor any
            // storage bytes. Serve it independently of the current layout.
            // Still bound the response lifetime like every other read.
            if range.size == 0 && range.key == <[u8; 32]>::from(Sha256::digest([])) {
                let permit = self.stream_permit().await?;
                return Ok(Response::new(timed(
                    Box::pin(tokio_stream::empty()),
                    permit,
                    Instant::now() + OWNER_TIMEOUT,
                )));
            }
            let check = catalog.missing(&[(range.key, range.size)]).await?;
            if !check.missing.is_empty() {
                return Err(Status::not_found("object is not published"));
            }
            Some(check)
        } else {
            None
        };
        let (view, _, _) = self.admitted_route(admission.as_ref())?;
        drop(admission);
        let route = view.as_ref();
        route.check_stream_replacement_profile()?;
        let permit = route.stream_permit().await?;
        let deadline = Instant::now() + OWNER_TIMEOUT;
        if range.size > OBJECT_LIMIT as u64 {
            return route.replay_read(range, permit, deadline).await;
        }
        let stream = route.read_frames(&range, deadline).await?;
        Ok(Response::new(timed(stream, permit, deadline)))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        // Charge ingress staging against the enclosing RPC for the new mode.
        // Leave a response margin inside the service's transport deadline.
        let rpc_deadline = (self.tolerate_one && self.spool.is_some())
            .then(|| Instant::now() + crate::RPC_TIMEOUT - Duration::from_secs(1));
        let permit = self.stream_permit().await?;
        let ((key, name, bytes), permit) = if let Some(lease) = &self.spool {
            use crate::bytestream::{RouterUpload, router_upload};
            let mut permit = Some(permit);
            let input = router_upload(request.into_inner(), lease, &mut permit, |_| Ok(())).await?;
            let permit = permit.ok_or_else(|| Status::internal("missing upload slot"))?;
            match input {
                RouterUpload::Buffered(key, name, bytes) => ((key, name, bytes), permit),
                RouterUpload::Sealed(key, name, spool) => {
                    return self
                        .write_verified_until(
                            key,
                            &name,
                            VerifiedUpload::Sealed {
                                spool,
                                transfer: Arc::new(permit),
                            },
                            rpc_deadline,
                        )
                        .await;
                }
            }
        } else {
            return self
                .write_standard_intake(WriteIntake::open(request.into_inner(), permit).await?)
                .await;
        };
        self.finish_buffered_write(key, name, bytes, permit, rpc_deadline)
            .await
    }

    async fn query_write_status(
        &self,
        request: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        let request = request.into_inner();
        let (key, size) = resource(&request.resource_name, true)?;
        let large_catalog = self.catalog().filter(|catalog| catalog.large());
        if large_catalog.is_some() && size > LARGE_OBJECT_LIMIT as u64 {
            return Err(Status::invalid_argument(
                "blob exceeds the large owner limit",
            ));
        }
        let receipt = if let Some(catalog) = self.catalog() {
            Some(catalog.receipt_revision(key, size).await?)
        } else {
            None
        };
        let (view, revision) = self.routed()?;
        let route = view.as_ref();
        if large_catalog.is_some() {
            route.check_shared_sealed_view(revision)?;
        } else {
            route.check_stream_replacement_profile()?;
        }
        let group = route.shard(&key);
        // Before the walker reaches an existing receipt, only its current
        // triple is authoritative. Always check that triple. New receipts
        // and unfenced local uploads also require the moving destination.
        if let Some(target) = route.destination()
            && receipt.is_none_or(|created| created > revision)
            && target.shard(&key) != group
        {
            // A cancelled pre-transition upload can finish on the old
            // owners after the growth inventory has passed its digest.
            let until = Instant::now() + PEER_TIMEOUT;
            live_lookup(until, async {
                let omitted = route
                    .upload_status_omitted(group, request.clone(), size, false)
                    .await?;
                if (omitted && !route.repair_pending(key, size).await?)
                    || route.resolve_destination(
                        target
                            .upload_status_omitted(target.shard(&key), request, size, true)
                            .await,
                    )? == Some(true)
                {
                    return Err(Status::not_found("retry upload to confirm both placements"));
                }
                Ok(())
            })
            .await?;
        } else if route
            .upload_status_omitted(group, request, size, false)
            .await?
            // A quorum receipt comes from a three-copy proof or an atomic
            // two-copy proof with durable debt. Retirement verifies all
            // copies first. An already repaired blob stays complete while a
            // different owner is unavailable. Local receipts lack this fence.
            && receipt.is_none()
            && !route.repair_pending(key, size).await?
        {
            // Two owner commits can outlive a cancelled request whose
            // repair transaction never committed. A query is read-only.
            return Err(Status::not_found("retry upload to confirm replication"));
        }
        if let Some(catalog) = large_catalog {
            // Confirm that the receipt and CONFIG still describe the peers
            // just queried. A status call cannot publish missing metadata.
            let current = catalog.receipt_revision(key, size).await?;
            if receipt != Some(current) || self.routed()?.1 != revision {
                return Err(Status::aborted("placement changed during write status"));
            }
        }
        Ok(Response::new(QueryWriteStatusResponse {
            committed_size: size as i64,
            complete: true,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::ready;
    use tokio_stream::wrappers::UnboundedReceiverStream;

    #[test]
    fn peer_payload_budget_increases_only_above_the_standard_limit() {
        for size in [0, 1, (OBJECT_LIMIT - 1) as u64, OBJECT_LIMIT as u64] {
            assert_eq!(payload_peer_timeout(size), Duration::from_secs(5));
        }
        for size in [OBJECT_LIMIT as u64 + 1, LARGE_OBJECT_LIMIT as u64] {
            assert_eq!(payload_peer_timeout(size), Duration::from_secs(8));
        }
    }

    #[test]
    fn large_readback_uses_wire_work_even_when_it_retains_no_payload() {
        let size = LARGE_OBJECT_LIMIT as u64;
        let plan = Plan::verify_only([0; 32], size, false);
        assert!(plan.retain.is_empty());
        assert_eq!(plan.length as u64, size);
        assert_eq!(
            payload_peer_timeout(plan.size as u64),
            Duration::from_secs(8)
        );
    }

    #[tokio::test]
    async fn a_silent_body_defers_without_hiding_an_owner_error() {
        let key = Sha256::digest(b"abcd").into();
        let mut bytes = Vec::new();
        let cutoff = Instant::now();
        let (_send, receive) = tokio::sync::mpsc::unbounded_channel();
        let silent = receive_replica(
            ready(Ok(UnboundedReceiverStream::new(receive))),
            &Plan::whole(key, 4),
            &mut bytes,
            Some(cutoff),
            async |_| Ok(()),
        )
        .await
        .unwrap();
        assert!(matches!(silent, ReadAttempt::Deferred));
        assert!(bytes.is_empty());
        let refused = receive_replica(
            ready(Err::<tokio_stream::Empty<_>, _>(Status::data_loss(
                "corrupt replica",
            ))),
            &Plan::whole(key, 4),
            &mut bytes,
            Some(cutoff),
            async |_| Ok(()),
        )
        .await;
        assert!(matches!(refused, Err(error) if error.code() == Code::DataLoss));
    }

    #[tokio::test]
    async fn verification_continues_after_the_first_frame_budget_expires() {
        let (send, receive) = tokio::sync::mpsc::unbounded_channel();
        let frame = |data| Ok(ReadResponse { data });
        send.send(frame(Bytes::from_static(b"ab"))).unwrap();
        let cutoff = Instant::now();
        let mut bytes = Vec::new();
        let plan = Plan::whole(Sha256::digest(b"abcd").into(), 4);
        let read = receive_replica(
            ready(Ok(UnboundedReceiverStream::new(receive))),
            &plan,
            &mut bytes,
            Some(cutoff),
            async |_| Ok(()),
        );
        let rest = async move {
            tokio::time::sleep_until(cutoff + Duration::from_millis(1)).await;
            send.send(frame(Bytes::from_static(b"cd"))).unwrap();
        };
        let (read, ()) = tokio::join!(read, rest);
        assert!(matches!(read, Ok(ReadAttempt::Verified)));
        assert_eq!(bytes, b"abcd");
    }

    #[tokio::test]
    async fn only_a_complete_verified_replica_can_supply_a_range() {
        let key = Sha256::digest(b"abcd").into();
        let frame = |data: &'static [u8]| {
            Ok(ReadResponse {
                data: Bytes::from_static(data),
            })
        };
        let mut bytes = Vec::new();
        for frames in [
            vec![frame(b"ab")],
            vec![frame(b"ab"), frame(b"ce")],
            vec![frame(b"abcd"), frame(b"e")],
            vec![frame(b"abcd"), frame(b"")],
            vec![frame(b"abcd"), Err(Status::data_loss("bad trailers"))],
            vec![frame(b"ab"), Err(Status::not_found("late miss"))],
        ] {
            let error = collect(tokio_stream::iter(frames), &Plan::whole(key, 4), &mut bytes)
                .await
                .unwrap_err();
            assert_eq!(error.code(), Code::DataLoss);
        }
        let valid = tokio_stream::iter([frame(b"ab"), frame(b"cd")]);
        collect(valid, &Plan::whole(key, 4), &mut bytes)
            .await
            .unwrap();
        assert_eq!(bytes, b"abcd");
    }

    #[tokio::test]
    async fn reject_oversized_frames_even_for_matching_content() {
        let data = Bytes::from(vec![1; FRAME + 1]);
        let key = Sha256::digest(&data).into();
        let frames = tokio_stream::iter([Ok(ReadResponse { data })]);
        let mut bytes = Vec::new();
        let error = collect(frames, &Plan::whole(key, (FRAME + 1) as u64), &mut bytes)
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::DataLoss);
        assert!(bytes.is_empty());
    }
}

#[cfg(test)]
mod range_tests;

//! Authenticate a full pinned read before exposing any requested bytes.

use super::{after_evidence, blob_name};
use crate::{
    bytestream::{FRAME, ReadRange},
    frontend::{
        Frontend, completion, disconnected, forward_until,
        spool_lease::{Reservation, SpoolFile, SpoolLease, SpoolWriter, capacity_error},
    },
    wire::google::bytestream::{ReadRequest, ReadResponse, byte_stream_client::ByteStreamClient},
};
use forge_service::store::LARGE_OBJECT_LIMIT;
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{error::Error, fmt, future::Future, io, ops::Range, sync::Arc};
use tokio::{sync::OwnedSemaphorePermit, task::JoinHandle, time::Instant};
use tonic::{Request, Response, Status, Streaming};
use tower::ServiceExt as _;

const MAX_FRAMES: usize = 16_384;

/// Local failures are terminal for this fetch. A remote gRPC status cannot
/// supply this process-local source, even if its code and message match.
pub(in crate::frontend::cluster) fn is_local_failure(status: &Status) -> bool {
    status
        .source()
        .is_some_and(|source| source.is::<ScratchFailure>())
}

#[derive(Debug)]
struct ScratchFailure(io::Error);

impl fmt::Display for ScratchFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl Error for ScratchFailure {}

fn scratch_error(error: io::Error) -> Status {
    let mut status = match error.kind() {
        io::ErrorKind::TimedOut => Status::deadline_exceeded("read scratch timed out"),
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded | io::ErrorKind::WouldBlock => {
            Status::resource_exhausted("read scratch capacity unavailable")
        }
        _ => Status::internal("read scratch failed"),
    };
    status.set_source(Arc::new(ScratchFailure(error)));
    status
}

fn scratch_timeout() -> Status {
    scratch_error(io::ErrorKind::TimedOut.into())
}

struct AbortQueued<T>(JoinHandle<T>);

impl<T> Drop for AbortQueued<T> {
    fn drop(&mut self) {
        // Abort before the job starts. A running job keeps its own charge.
        self.0.abort();
    }
}

async fn blocking<T: Send + 'static>(
    transfer: &Arc<OwnedSemaphorePermit>,
    until: Instant,
    job: impl FnOnce() -> Result<T, Status> + Send + 'static,
) -> Result<T, Status> {
    if Instant::now() >= until {
        return Err(scratch_timeout());
    }
    let transfer = Arc::clone(transfer);
    let mut task = AbortQueued(tokio::task::spawn_blocking(move || {
        // A cancelled waiter cannot release scratch or its transfer slot
        // while this job still has a writer or an outstanding syscall.
        let _transfer = transfer;
        if Instant::now() >= until {
            return Err(scratch_timeout());
        }
        job()
    }));
    let result = tokio::time::timeout_at(until, &mut task.0)
        .await
        .map_err(|_| scratch_timeout())?
        .map_err(|err| scratch_error(io::Error::other(err)))?;
    if Instant::now() >= until {
        return Err(scratch_timeout());
    }
    result
}

async fn owner_wait<T>(
    until: Instant,
    call: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    if Instant::now() >= until {
        return Err(Status::deadline_exceeded("owner timed out"));
    }
    let call = async { call.await.map(Response::new) };
    forward_until(call, until).await.map(Response::into_inner)
}

fn frame_end(count: usize, offset: u64, len: usize, size: u64) -> Result<u64, Status> {
    if count > MAX_FRAMES || len == 0 || len > FRAME || len as u64 > size.saturating_sub(offset) {
        return Err(Status::data_loss("invalid replica frame"));
    }
    Ok(offset + len as u64)
}

fn seal_error(error: io::Error) -> Status {
    // The caller checked the length. SpoolWriter uses a synthetic InvalidInput
    // for digest disagreement. Failed syscalls carry an OS error instead.
    if error.kind() == io::ErrorKind::InvalidInput && error.raw_os_error().is_none() {
        return Status::data_loss("invalid replica digest");
    }
    scratch_error(error)
}

#[derive(Clone, Copy)]
pub(in crate::frontend::cluster) enum Purpose {
    Foreground,
    Disposable,
    Growth,
    AfterActivation,
}

pub(in crate::frontend::cluster) async fn fetch(
    peer: &Frontend,
    key: [u8; 32],
    size: u64,
    lease: &SpoolLease,
    transfer: Arc<OwnedSemaphorePermit>,
    until: Instant,
    purpose: Purpose,
) -> Result<Arc<SpoolFile>, Status> {
    fetch_from(
        std::slice::from_ref(peer),
        key,
        size,
        lease,
        transfer,
        until,
        purpose,
    )
    .await
}

// A lagging publisher may lose an acknowledged owner just as the new
// placement takes over. Only a local disconnect while opening a source
// qualifies. Share the transfer slot and deadline across all candidates.
pub(in crate::frontend::cluster) async fn fetch_from(
    peers: &[Frontend],
    key: [u8; 32],
    size: u64,
    lease: &SpoolLease,
    transfer: Arc<OwnedSemaphorePermit>,
    until: Instant,
    purpose: Purpose,
) -> Result<Arc<SpoolFile>, Status> {
    let mut lost = None;
    let mut missing = None;
    for peer in peers {
        check_source(peer, size)?;
        // Reserve before dispatch. Waiting for scratch holds no owner channel.
        let reservation = match purpose {
            Purpose::Foreground | Purpose::Disposable => lease.reserve(size),
            Purpose::Growth | Purpose::AfterActivation => {
                tokio::time::timeout_at(until, lease.reserve_background(size))
                    .await
                    .map_err(|_| scratch_timeout())?
            }
        }
        .map_err(scratch_error)?;
        let strict = matches!(purpose, Purpose::Disposable);
        let result = match ReplicaInput::open(peer, key, size, until, strict).await {
            Ok(input) => seal(input, reservation, key, transfer.clone(), until).await,
            Err(error)
                if matches!(purpose, Purpose::AfterActivation)
                    && lost.is_none()
                    && disconnected(&error) =>
            {
                lost = Some(error);
                continue;
            }
            Err(error) => Err(error),
        };
        match result {
            Err(error) if error.code() == tonic::Code::NotFound => missing = Some(error),
            other => return other,
        }
    }
    Err(lost
        .or(missing)
        .unwrap_or_else(|| Status::internal("no replica candidates")))
}

async fn seal(
    mut input: ReplicaInput,
    reservation: Reservation,
    key: [u8; 32],
    transfer: Arc<OwnedSemaphorePermit>,
    until: Instant,
) -> Result<Arc<SpoolFile>, Status> {
    let mut writer = blocking(&transfer, until, move || {
        reservation.create().map_err(scratch_error)
    })
    .await?;
    while let Some((offset, data)) = input.next().await? {
        writer = blocking(&transfer, until, move || {
            writer.append(offset, &data).map_err(scratch_error)
        })
        .await?;
    }
    input.finish().await?;
    blocking(&transfer, until, move || {
        writer.seal(key).map_err(seal_error)
    })
    .await
}

enum Capture {
    Spool(SpoolWriter),
    Digest(Sha256),
}

impl Capture {
    async fn push(
        self,
        offset: u64,
        data: Bytes,
        transfer: &Arc<OwnedSemaphorePermit>,
        until: Instant,
    ) -> Result<Self, Status> {
        match self {
            Self::Spool(writer) => {
                blocking(transfer, until, move || {
                    match writer
                        .append_or_drain(offset, &data)
                        .map_err(scratch_error)?
                    {
                        Ok(writer) => Ok(Self::Spool(writer)),
                        Err(hash) => Ok(Self::Digest(hash)),
                    }
                })
                .await
            }
            Self::Digest(mut hash) => {
                hash.update(&data);
                Ok(Self::Digest(hash))
            }
        }
    }
}

// One strict owner proof also fills the handoff spool. Opening misses leave
// the reservation available to the next eligible home. Local capacity loss
// drains the same source and still checks every byte and the terminal status.
pub(in crate::frontend::cluster) async fn handoff(
    peer: &Frontend,
    key: [u8; 32],
    size: u64,
    reservation: &mut Option<Reservation>,
    transfer: &Arc<OwnedSemaphorePermit>,
    until: Instant,
) -> Result<Option<Arc<SpoolFile>>, Status> {
    check_source(peer, size)?;
    let mut input = ReplicaInput::open(peer, key, size, until, true).await?;
    let reservation = reservation
        .take()
        .expect("handoff reservation before opening");
    let mut capture = blocking(transfer, until, move || match reservation.create() {
        Ok(writer) => Ok(Capture::Spool(writer)),
        Err(error) if capacity_error(&error) => Ok(Capture::Digest(Sha256::new())),
        Err(error) => Err(scratch_error(error)),
    })
    .await?;
    while let Some((offset, data)) = input.next().await? {
        capture = capture.push(offset, data, transfer, until).await?;
        if input.count.is_multiple_of(16) {
            tokio::task::yield_now().await;
        }
    }
    input.finish().await?;
    match capture {
        Capture::Spool(writer) => {
            blocking(transfer, until, move || match writer.seal(key) {
                Ok(file) => Ok(Some(file)),
                Err(error) if capacity_error(&error) => Ok(None),
                Err(error) => Err(seal_error(error)),
            })
            .await
        }
        Capture::Digest(hash) => {
            if <[u8; 32]>::from(hash.finalize()) != key {
                return Err(Status::data_loss("invalid replica digest"));
            }
            Ok(None)
        }
    }
}

pub(in crate::frontend::cluster) enum ReadPayload {
    Spooled(Arc<SpoolFile>),
    Buffered(Bytes),
}

const BUFFERED_LIMIT: u64 = 128 << 10;

pub(super) async fn foreground(
    peer: &Frontend,
    key: [u8; 32],
    size: u64,
    lease: &SpoolLease,
    transfer: Arc<OwnedSemaphorePermit>,
    until: Instant,
    range: Range<u64>,
) -> Result<ReadPayload, Status> {
    foreground_read(
        peer,
        ReadRange {
            key,
            size,
            start: range.start,
            end: range.end,
        },
        lease,
        transfer,
        until,
        Purpose::Foreground,
    )
    .await
}

pub(in crate::frontend::cluster) async fn disposable_foreground(
    peer: &Frontend,
    range: ReadRange,
    lease: &SpoolLease,
    transfer: Arc<OwnedSemaphorePermit>,
    until: Instant,
) -> Result<ReadPayload, Status> {
    foreground_read(peer, range, lease, transfer, until, Purpose::Disposable).await
}

async fn foreground_read(
    peer: &Frontend,
    ReadRange {
        key,
        size,
        start,
        end,
    }: ReadRange,
    lease: &SpoolLease,
    transfer: Arc<OwnedSemaphorePermit>,
    until: Instant,
    purpose: Purpose,
) -> Result<ReadPayload, Status> {
    let range = start..end;
    if range.start > range.end || range.end > size {
        return Err(Status::out_of_range("read range exceeds object"));
    }
    let len = range.end - range.start;
    if len > BUFFERED_LIMIT || len == size {
        return fetch(peer, key, size, lease, transfer, until, purpose)
            .await
            .map(ReadPayload::Spooled);
    }

    check_source(peer, size)?;
    // Charge the same slot and declared bytes as scratch before dispatch.
    let reservation = lease.reserve(size).map_err(scratch_error)?;
    let mut input = ReplicaInput::open(
        peer,
        key,
        size,
        until,
        matches!(purpose, Purpose::Disposable),
    )
    .await?;
    let mut captured = Vec::new();
    captured
        .try_reserve_exact(len as usize)
        .map_err(|_| scratch_error(io::ErrorKind::StorageFull.into()))?;
    let mut hash = Sha256::new();
    while let Some((offset, data)) = input.next().await? {
        hash.update(&data);
        let start = offset.max(range.start);
        let end = input.offset.min(range.end);
        if start < end {
            captured.extend_from_slice(&data[(start - offset) as usize..(end - offset) as usize]);
        }
        // An already buffered stream can otherwise monopolize this task's worker.
        if input.count.is_multiple_of(16) {
            tokio::task::yield_now().await;
        }
    }
    input.finish().await?;
    if Instant::now() >= until {
        return Err(scratch_timeout());
    }
    if <[u8; 32]>::from(hash.finalize()) != key {
        return Err(Status::data_loss("invalid replica digest"));
    }
    debug_assert_eq!(captured.len(), len as usize);
    Ok(ReadPayload::Buffered(Bytes::from_owner(BufferedRange {
        captured,
        _reservation: reservation,
        _transfer: transfer,
    })))
}

struct BufferedRange {
    captured: Vec<u8>,
    _reservation: Reservation,
    _transfer: Arc<OwnedSemaphorePermit>,
}

impl AsRef<[u8]> for BufferedRange {
    fn as_ref(&self) -> &[u8] {
        &self.captured
    }
}

fn check_source(peer: &Frontend, size: u64) -> Result<(), Status> {
    if peer.replica.is_none() {
        return Err(Status::failed_precondition(
            "spooled reads require a pinned owner",
        ));
    }
    if size > LARGE_OBJECT_LIMIT as u64 {
        return Err(Status::invalid_argument(
            "spooled read exceeds the object limit",
        ));
    }
    Ok(())
}

struct ReplicaInput {
    stream: Streaming<ReadResponse>,
    size: u64,
    offset: u64,
    count: usize,
    until: Instant,
    headers_are_evidence: bool,
}

pub(in crate::frontend::cluster) async fn open_disposable(
    peer: &Frontend,
    key: [u8; 32],
    size: u64,
    until: Instant,
) -> Result<Streaming<ReadResponse>, Status> {
    check_source(peer, size)?;
    open_stream(peer, key, size, until, true).await
}

async fn open_stream(
    peer: &Frontend,
    key: [u8; 32],
    size: u64,
    until: Instant,
    strict: bool,
) -> Result<Streaming<ReadResponse>, Status> {
    let channel = peer
        .request_channel(&peer.read_bodies, "owner read queue full")?
        .map_response(move |reply| {
            if strict {
                completion::receipt(reply)
            } else {
                reply
            }
        });
    let mut client = ByteStreamClient::new(channel)
        .max_encoding_message_size(256)
        .max_decoding_message_size(FRAME + 16);
    let mut request = Request::new(ReadRequest {
        resource_name: blob_name(key, size),
        read_offset: 0,
        read_limit: 0,
    });
    request.set_timeout(until.saturating_duration_since(Instant::now()));
    let reply = owner_wait(until, client.read(request))
        .await
        .map_err(|status| {
            if strict && disconnected(&status) {
                Status::not_found("storage owner absent")
            } else {
                status
            }
        })?;
    if reply.metadata().contains_key("grpc-status") {
        return Err(Status::data_loss(
            "replica returned an early terminal status",
        ));
    }
    Ok(reply.into_inner())
}

impl ReplicaInput {
    async fn open(
        peer: &Frontend,
        key: [u8; 32],
        size: u64,
        until: Instant,
        headers_are_evidence: bool,
    ) -> Result<Self, Status> {
        Ok(Self {
            stream: open_stream(peer, key, size, until, headers_are_evidence).await?,
            size,
            offset: 0,
            count: 0,
            until,
            headers_are_evidence,
        })
    }

    async fn next(&mut self) -> Result<Option<(u64, Bytes)>, Status> {
        let next = owner_wait(self.until, self.stream.message()).await;
        // A single-copy read treats successful opening headers as evidence
        // even when the owner has yet to transmit the first data frame.
        let Some(frame) = (if self.count == 0 && !self.headers_are_evidence {
            next?
        } else {
            next.map_err(after_evidence)?
        }) else {
            return Ok(None);
        };
        let offset = self.offset;
        self.count += 1;
        self.offset = frame_end(self.count, offset, frame.data.len(), self.size)?;
        Ok(Some((offset, frame.data)))
    }

    async fn finish(&mut self) -> Result<(), Status> {
        let trailers = owner_wait(self.until, self.stream.trailers())
            .await
            .map_err(after_evidence)?;
        let trailers =
            trailers.ok_or_else(|| Status::data_loss("missing replica terminal status"))?;
        let statuses = trailers.get_all("grpc-status");
        let mut statuses = statuses.iter();
        if statuses.next().map(|value| value.as_encoded_bytes()) != Some(b"0".as_slice())
            || statuses.next().is_some()
            || self.offset != self.size
        {
            return Err(Status::data_loss("invalid replica completion"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;
    use std::{future::poll_fn, sync::mpsc, task::Poll, time::Duration};
    use tokio::{
        runtime,
        sync::{Semaphore, oneshot},
        time::timeout_at,
    };
    use tonic::Code;

    #[test]
    fn rejects_empty_oversized_excess_and_excessively_fragmented_frames() {
        let size = (2 * FRAME) as u64;
        assert_eq!(
            frame_end(MAX_FRAMES, FRAME as u64, FRAME, size).unwrap(),
            size
        );
        for (count, at, len) in [
            (1, 0, 0),
            (1, 0, FRAME + 1),
            (2, size - 8, 9),
            (MAX_FRAMES + 1, 0, 1),
        ] {
            assert_eq!(
                frame_end(count, at, len, size).unwrap_err().code(),
                Code::DataLoss
            );
        }
    }

    #[test]
    fn only_local_scratch_errors_carry_the_terminal_marker() {
        let local = scratch_error(io::ErrorKind::StorageFull.into());
        assert_eq!(local.code(), Code::ResourceExhausted);
        assert!(is_local_failure(&local));
        assert!(!is_local_failure(&Status::new(
            local.code(),
            local.message()
        )));
        assert!(is_local_failure(&scratch_timeout()));

        let wrong_digest = seal_error(io::Error::new(io::ErrorKind::InvalidInput, "mismatch"));
        assert_eq!(wrong_digest.code(), Code::DataLoss);
        assert!(!is_local_failure(&wrong_digest));
        assert!(is_local_failure(&seal_error(io::Error::from_raw_os_error(
            rustix::io::Errno::INVAL.raw_os_error()
        ))));
    }

    #[test]
    fn scratch_cancel_skips_queued_replay_before_its_deadline() {
        let dir = Dir::new();
        let late_write = dir.0.join("late-write");
        let budget = Duration::from_secs(15);
        runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .unwrap()
            .block_on(async {
                let (entered, started) = oneshot::channel();
                let (release, finish) = mpsc::channel();
                let blocker = tokio::task::spawn_blocking(move || {
                    entered.send(()).unwrap();
                    finish.recv_timeout(budget).unwrap();
                });
                let until = Instant::now() + budget;
                timeout_at(until, started).await.unwrap().unwrap();

                let pool = Arc::new(Semaphore::new(1));
                let transfer = Arc::new(pool.clone().try_acquire_owned().unwrap());
                let path = late_write.clone();
                let mut queued = Box::pin(blocking(&transfer, until, move || {
                    std::fs::write(path, b"queued replay ran").map_err(scratch_error)
                }));
                poll_fn(|cx| {
                    assert!(queued.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                assert_eq!(Arc::strong_count(&transfer), 2);
                drop(queued);
                drop(transfer);

                release.send(()).unwrap();
                timeout_at(until, blocker).await.unwrap().unwrap();
                drop(timeout_at(until, pool.acquire()).await.unwrap().unwrap());
                assert!(
                    Instant::now() < until,
                    "deadline could mask a late replay write"
                );
                assert_eq!(
                    late_write.symlink_metadata().unwrap_err().kind(),
                    io::ErrorKind::NotFound
                );
            });
    }

    #[tokio::test]
    async fn cancelled_waiter_keeps_the_transfer_charged_until_the_job_finishes() {
        let pool = Arc::new(Semaphore::new(1));
        let transfer = Arc::new(pool.clone().try_acquire_owned().unwrap());
        let (entered, started) = oneshot::channel();
        let (release, finish) = mpsc::sync_channel(1);
        let budget = Duration::from_secs(5);
        let until = Instant::now() + budget;
        let waiter = tokio::spawn(async move {
            blocking(&transfer, until, move || {
                entered.send(()).unwrap();
                finish.recv_timeout(budget).unwrap();
                Ok(())
            })
            .await
        });
        timeout_at(until, started).await.unwrap().unwrap();
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        assert_eq!(pool.available_permits(), 0);
        release.send(()).unwrap();
        drop(timeout_at(until, pool.acquire()).await.unwrap().unwrap());
    }
}

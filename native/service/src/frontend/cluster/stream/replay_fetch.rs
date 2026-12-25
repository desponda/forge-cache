//! Authenticate a full pinned read into bounded anonymous scratch.

use super::{after_evidence, blob_name};
use crate::{
    bytestream::FRAME,
    frontend::{
        Frontend, forward_until,
        spool_lease::{SpoolFile, SpoolLease},
    },
    wire::google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient},
};
use forge_service::store::LARGE_OBJECT_LIMIT;
use std::{error::Error, fmt, future::Future, io, sync::Arc};
use tokio::{sync::OwnedSemaphorePermit, task::JoinHandle, time::Instant};
use tonic::{Request, Response, Status};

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

pub(in crate::frontend::cluster) enum Purpose {
    Foreground,
    Growth,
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
    // A background copy may wait for scratch, but never hold an owner
    // channel or extend the transfer deadline to do so.
    let reservation = match purpose {
        Purpose::Foreground => lease.reserve(size),
        Purpose::Growth => tokio::time::timeout_at(until, lease.reserve_background(size))
            .await
            .map_err(|_| scratch_timeout())?,
    }
    .map_err(scratch_error)?;
    let channel = peer.request_channel(&peer.read_bodies, "owner read queue full")?;
    let mut client = ByteStreamClient::new(channel)
        .max_encoding_message_size(256)
        .max_decoding_message_size(FRAME + 16);
    let mut request = Request::new(ReadRequest {
        resource_name: blob_name(key, size),
        read_offset: 0,
        read_limit: 0,
    });
    request.set_timeout(until.saturating_duration_since(Instant::now()));
    let reply = owner_wait(until, client.read(request)).await?;
    if reply.metadata().contains_key("grpc-status") {
        return Err(Status::data_loss(
            "replica returned an early terminal status",
        ));
    }
    let mut input = reply.into_inner();

    let mut writer = blocking(&transfer, until, move || {
        reservation.create().map_err(scratch_error)
    })
    .await?;
    let mut offset = 0;
    let mut count = 0;
    loop {
        let next = owner_wait(until, input.message()).await;
        let Some(frame) = (if count == 0 {
            next?
        } else {
            next.map_err(after_evidence)?
        }) else {
            break;
        };
        count += 1;
        let end = frame_end(count, offset, frame.data.len(), size)?;
        writer = blocking(&transfer, until, move || {
            writer.append(offset, &frame.data).map_err(scratch_error)
        })
        .await?;
        offset = end;
    }
    let trailers = owner_wait(until, input.trailers())
        .await
        .map_err(after_evidence)?;
    let trailers = trailers.ok_or_else(|| Status::data_loss("missing replica terminal status"))?;
    let statuses = trailers.get_all("grpc-status");
    let mut statuses = statuses.iter();
    if statuses.next().map(|value| value.as_encoded_bytes()) != Some(b"0".as_slice())
        || statuses.next().is_some()
        || offset != size
    {
        return Err(Status::data_loss("invalid replica completion"));
    }
    blocking(&transfer, until, move || {
        writer.seal(key).map_err(seal_error)
    })
    .await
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

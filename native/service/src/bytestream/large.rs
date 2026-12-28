//! Dedicated owner reads. Only one blocking chunk request may be in
//! flight for a stream, even when the peer stops granting HTTP/2 credit.
use super::{Cache, FRAME, ReadResponse, storage_error, timed};
use forge_service::store::{LARGE_READ_BUFFER_LIMIT, LargeRead};
use prost::bytes::Bytes;
use std::{
    io,
    ops::Range,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{sync::OwnedSemaphorePermit, task::JoinHandle};
use tokio_stream::Stream;
use tonic::{Response, Status, codegen::BoxStream};

pub(super) fn scratch_error(error: io::Error) -> Status {
    match error.kind() {
        io::ErrorKind::WouldBlock => Status::resource_exhausted(super::STAGING_BUSY),
        _ => storage_error(error),
    }
}

pub(crate) struct AbortQueued<T>(pub(crate) JoinHandle<T>);

impl<T> Drop for AbortQueued<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

// Cancellation skips queued jobs. A running job still owns both the scratch
// reservation and the transfer permit, with scratch first in its result.
pub(super) async fn blocking<T: Send + 'static>(
    transfer: &mut Option<OwnedSemaphorePermit>,
    job: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> Result<T, Status> {
    let permit = transfer
        .take()
        .ok_or_else(|| Status::internal("missing upload transfer permit"))?;
    let mut worker = AbortQueued(tokio::task::spawn_blocking(move || (job(), permit)));
    let (result, permit) = (&mut worker.0)
        .await
        .map_err(|_| Status::internal("upload worker failed"))?;
    *transfer = Some(permit);
    result.map_err(scratch_error)
}

pub(super) async fn read(
    cache: &Cache,
    key: [u8; 32],
    size: u64,
    range: Range<usize>,
    permit: OwnedSemaphorePermit,
) -> Result<Response<BoxStream<ReadResponse>>, Status> {
    cache.flights.record_origin();
    // Aborting a blocking task can only stop it while queued. A worker
    // waiting for the store lock has started, even if it has read no bytes.
    let (caller, _interest) = tokio::sync::oneshot::channel::<()>();
    #[cfg(test)]
    let probe = tests::VERIFY_PROBE.with(|probe| probe.borrow_mut().take());
    let budget = cache.staging.clone();
    let mut worker = AbortQueued(cache.start_work(move |db| {
        #[cfg(test)]
        let verifying = probe.map(|(started, verifying)| {
            let _ = started.send(());
            verifying
        });
        let db = super::view::read(db, budget.as_ref())?;
        if caller.is_closed() {
            return Err(Status::cancelled("large read abandoned"));
        }
        #[cfg(test)]
        if let Some(verifying) = verifying {
            let _ = verifying.send(());
        }
        let permit = Arc::new(permit);
        let live = || !caller.is_closed();
        let (state, data) = if range.len() <= LARGE_READ_BUFFER_LIMIT {
            let bytes = db
                .large_read_buffered_while(key, size, range, live)
                .map_err(storage_error)?
                .ok_or_else(|| Status::not_found("missing blob"))?;
            (
                State::Done,
                Bytes::from_owner(BufferedRange {
                    bytes,
                    _permit: permit.clone(),
                }),
            )
        } else {
            let reader = db
                .large_read_while(key, size, range, live)
                .map_err(storage_error)?
                .ok_or_else(|| Status::not_found("missing blob"))?;
            (State::Ready(reader), Bytes::new())
        };
        Ok((state, data, permit))
    })?);
    let (state, data, permit) = (&mut worker.0)
        .await
        .map_err(|_| Status::internal("storage worker failed"))??;
    let frames = Frames {
        state,
        data,
        permit: permit.clone(),
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    Ok(Response::new(timed(Box::pin(frames), permit, deadline)))
}

// Retained slices may outlive their response stream. Keep the transfer
// charged until the last descendant releases the backing allocation.
struct BufferedRange {
    bytes: Vec<u8>,
    _permit: Arc<OwnedSemaphorePermit>,
}

impl AsRef<[u8]> for BufferedRange {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

trait ChunkRead {
    fn read(&mut self) -> io::Result<Option<Vec<u8>>>;
}

impl ChunkRead for LargeRead {
    fn read(&mut self) -> io::Result<Option<Vec<u8>>> {
        self.next_chunk()
    }
}

#[cfg(target_os = "linux")]
impl ChunkRead for forge_service::store::CycleRead {
    fn read(&mut self) -> io::Result<Option<Vec<u8>>> {
        self.next_chunk()
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn cycle_frames(
    reader: forge_service::store::CycleRead,
    permit: OwnedSemaphorePermit,
) -> BoxStream<ReadResponse> {
    let permit = Arc::new(permit);
    let frames = Frames {
        state: State::Ready(reader),
        data: Bytes::new(),
        permit: permit.clone(),
    };
    timed(
        Box::pin(frames),
        permit,
        tokio::time::Instant::now() + Duration::from_secs(30),
    )
}

#[cfg(target_os = "linux")]
pub(crate) fn cycle_small_frames(
    bytes: Vec<u8>,
    permit: OwnedSemaphorePermit,
) -> BoxStream<ReadResponse> {
    let permit = Arc::new(permit);
    let frames = Frames::<LargeRead> {
        state: State::Done,
        data: Bytes::from_owner(BufferedRange {
            bytes,
            _permit: permit.clone(),
        }),
        permit: permit.clone(),
    };
    timed(
        Box::pin(frames),
        permit,
        tokio::time::Instant::now() + Duration::from_secs(30),
    )
}

enum State<R> {
    Ready(R),
    Pending(AbortQueued<ChunkResult<R>>),
    Done,
}

type ChunkResult<R> = io::Result<(R, Option<Vec<u8>>)>;

struct Frames<R> {
    state: State<R>,
    data: Bytes,
    permit: Arc<OwnedSemaphorePermit>,
}

impl<R: ChunkRead + Send + Unpin + 'static> Stream for Frames<R> {
    type Item = Result<ReadResponse, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if !self.data.is_empty() {
                let len = self.data.len().min(FRAME);
                return Poll::Ready(Some(Ok(ReadResponse {
                    data: self.data.split_to(len),
                })));
            }
            match std::mem::replace(&mut self.state, State::Done) {
                State::Ready(mut reader) => {
                    // The HTTP body may time out during a positioned read.
                    // Keep its transfer charge alive until the worker exits.
                    let permit = self.permit.clone();
                    let worker = tokio::task::spawn_blocking(move || {
                        let _guard = permit;
                        let data = reader.read()?;
                        Ok((reader, data))
                    });
                    self.state = State::Pending(AbortQueued(worker));
                }
                State::Pending(mut worker) => match Pin::new(&mut worker.0).poll(cx) {
                    Poll::Pending => {
                        self.state = State::Pending(worker);
                        return Poll::Pending;
                    }
                    Poll::Ready(Ok(Ok((reader, Some(bytes))))) => {
                        self.data = bytes.into();
                        self.state = State::Ready(reader);
                    }
                    Poll::Ready(Ok(Ok((_, None)))) => return Poll::Ready(None),
                    Poll::Ready(Ok(Err(error))) => {
                        return Poll::Ready(Some(Err(storage_error(error))));
                    }
                    Poll::Ready(Err(_)) => {
                        return Poll::Ready(Some(Err(Status::internal("read worker failed"))));
                    }
                },
                State::Done => return Poll::Ready(None),
            }
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[test]
fn scratch_cancel_skips_queued_upload_and_keeps_running_transfer_charged() {
    use crate::cas_dir::Dir;
    use std::{future::poll_fn, sync::mpsc};
    use tokio::{
        runtime,
        sync::{Semaphore, oneshot},
        time::timeout,
    };

    let dir = Dir::new();
    let late_write = dir.0.join("late-write");
    let budget = Duration::from_secs(15);
    runtime::Builder::new_current_thread()
        .enable_time()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            let running_pool = Arc::new(Semaphore::new(1));
            let queued_pool = Arc::new(Semaphore::new(1));
            let mut running_permit = Some(running_pool.clone().try_acquire_owned().unwrap());
            let mut queued_permit = Some(queued_pool.clone().try_acquire_owned().unwrap());
            let (entered, started) = oneshot::channel();
            let (release, finish) = mpsc::channel();
            let running = tokio::spawn(async move {
                blocking(&mut running_permit, move || {
                    entered.send(()).unwrap();
                    finish.recv_timeout(budget).unwrap();
                    Ok(())
                })
                .await
            });
            timeout(budget, started).await.unwrap().unwrap();

            let path = late_write.clone();
            let mut queued = Box::pin(blocking(&mut queued_permit, move || {
                std::fs::write(path, b"queued upload ran")
            }));
            poll_fn(|cx| {
                assert!(queued.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(queued);
            assert!(
                queued_permit.is_none(),
                "the queued job did not take its permit"
            );
            running.abort();
            assert!(
                timeout(budget, running)
                    .await
                    .unwrap()
                    .unwrap_err()
                    .is_cancelled()
            );
            assert_eq!(running_pool.available_permits(), 0);

            release.send(()).unwrap();
            drop(
                timeout(budget, running_pool.acquire())
                    .await
                    .unwrap()
                    .unwrap(),
            );
            drop(
                timeout(budget, queued_pool.acquire())
                    .await
                    .unwrap()
                    .unwrap(),
            );
            assert_eq!(
                late_write.symlink_metadata().unwrap_err().kind(),
                io::ErrorKind::NotFound
            );
        });
}

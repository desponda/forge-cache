//! Deliver authenticated spool bytes with one demand-driven read at a time.

use crate::{
    bytestream::{FRAME, replay::frame as read_frame, timed},
    frontend::spool_lease::SpoolFile,
    wire::google::bytestream::ReadResponse,
};
use prost::bytes::Bytes;
use std::{
    future::Future,
    io,
    ops::Range,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};
use tokio::{
    sync::OwnedSemaphorePermit,
    task::{JoinHandle, spawn_blocking},
    time::Instant,
};
use tokio_stream::Stream;
use tonic::{Status, codegen::BoxStream};

pub(in crate::frontend::cluster) fn stream(
    spool: Arc<SpoolFile>,
    range: Range<u64>,
    transfer: Arc<OwnedSemaphorePermit>,
    deadline: Instant,
) -> BoxStream<ReadResponse> {
    replay(spool, range, transfer, deadline, false)
}

pub(in crate::frontend::cluster) fn handoff(
    spool: Arc<SpoolFile>,
    range: Range<u64>,
    transfer: Arc<OwnedSemaphorePermit>,
    deadline: Instant,
) -> BoxStream<ReadResponse> {
    replay(spool, range, transfer, deadline, true)
}

fn replay(
    spool: Arc<SpoolFile>,
    range: Range<u64>,
    transfer: Arc<OwnedSemaphorePermit>,
    deadline: Instant,
    hold_file: bool,
) -> BoxStream<ReadResponse> {
    if range.start > range.end || range.end > spool.len() {
        return Box::pin(tokio_stream::once(Err(Status::out_of_range(
            "read range exceeds sealed spool",
        ))));
    }
    let frames = Frames {
        spool,
        range,
        transfer: Arc::clone(&transfer),
        read: None,
        hold_file,
    };
    timed(Box::pin(frames), transfer, deadline)
}

pub(in crate::frontend::cluster) fn buffered(
    mut data: Bytes,
    mut offset: u64,
    transfer: Arc<OwnedSemaphorePermit>,
    deadline: Instant,
) -> BoxStream<ReadResponse> {
    let frames = std::iter::from_fn(move || {
        if data.is_empty() {
            return None;
        }
        let len = frame_len(offset, data.len() as u64);
        offset += len as u64;
        Some(Ok(ReadResponse {
            data: data.split_to(len),
        }))
    });
    timed(Box::pin(tokio_stream::iter(frames)), transfer, deadline)
}

fn frame_len(offset: u64, remaining: u64) -> usize {
    remaining.min(FRAME as u64 - offset % FRAME as u64) as usize
}

struct Frames {
    spool: Arc<SpoolFile>,
    range: Range<u64>,
    transfer: Arc<OwnedSemaphorePermit>,
    read: Option<JoinHandle<io::Result<FrameBytes>>>,
    hold_file: bool,
}

struct FrameBytes {
    data: Vec<u8>,
    _transfer: Arc<OwnedSemaphorePermit>,
    _spool: Option<Arc<SpoolFile>>,
}

impl AsRef<[u8]> for FrameBytes {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Frames {
    fn start_read(
        &self,
        len: usize,
        read: impl FnOnce(Arc<SpoolFile>, u64, usize) -> io::Result<Vec<u8>> + Send + 'static,
    ) -> JoinHandle<io::Result<FrameBytes>> {
        let spool = Arc::clone(&self.spool);
        let transfer = Arc::clone(&self.transfer);
        let offset = self.range.start;
        let held = self.hold_file.then(|| spool.clone());
        spawn_blocking(move || {
            let data = read(spool, offset, len);
            data.map(|data| FrameBytes {
                data,
                _transfer: transfer,
                _spool: held,
            })
        })
    }
}

impl Drop for Frames {
    fn drop(&mut self) {
        if let Some(read) = &self.read {
            // Abort queued work. Running positional I/O cannot be interrupted
            // here and retains the spool and its transfer charge until exit.
            read.abort();
        }
    }
}

impl Stream for Frames {
    type Item = Result<ReadResponse, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.range.is_empty() {
            return Poll::Ready(None);
        }
        if self.read.is_none() {
            // Align later frames to the checked windows, even after a
            // partial first response. Interior windows need no extra copy.
            let len = frame_len(self.range.start, self.range.end - self.range.start);
            self.read = Some(self.start_read(len, read_frame));
        }
        let read = self.read.as_mut().expect("spool read started");
        let result = ready!(Pin::new(read).poll(cx));
        self.read = None;
        let frame = match result {
            Ok(Ok(frame)) => frame,
            Ok(Err(_)) => {
                self.range.start = self.range.end;
                return Poll::Ready(Some(Err(Status::data_loss("sealed spool read failed"))));
            }
            Err(_) => {
                self.range.start = self.range.end;
                return Poll::Ready(Some(Err(Status::internal("spool read worker failed"))));
            }
        };
        self.range.start += frame.data.len() as u64;
        Poll::Ready(Some(Ok(ReadResponse {
            data: Bytes::from_owner(frame),
        })))
    }
}

#[cfg(test)]
mod read_cost;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{cas_dir::Dir, frontend::spool_lease::SpoolLease};
    use sha2::{Digest, Sha256};
    use std::time::Duration;
    use tokio::{
        sync::{Semaphore, oneshot},
        time::timeout,
    };
    use tokio_stream::StreamExt;
    use tonic::Code;

    const WAIT: Duration = Duration::from_secs(3);

    fn seal(dir: &Dir, data: &[u8]) -> Arc<SpoolFile> {
        SpoolLease::open(&dir.0, 1, data.len() as u64)
            .unwrap()
            .create(data.len() as u64)
            .unwrap()
            .append(0, data)
            .unwrap()
            .seal(Sha256::digest(data).into())
            .unwrap()
    }

    fn permit(slots: &Arc<Semaphore>) -> Arc<OwnedSemaphorePermit> {
        Arc::new(Arc::clone(slots).try_acquire_owned().unwrap())
    }

    #[tokio::test]
    async fn replay_response_frames_match_full_and_unaligned_eof_ranges() {
        let dir = Dir::new();
        let data: Vec<_> = (0..FRAME + 19).map(|i| (i % 251) as u8).collect();
        let spool = seal(&dir, &data);
        let slots = Arc::new(Semaphore::new(1));

        for range in [0..data.len(), FRAME - 3..data.len(), data.len()..data.len()] {
            let mut result = stream(
                Arc::clone(&spool),
                range.start as u64..range.end as u64,
                permit(&slots),
                Instant::now() + WAIT,
            );
            let mut pos = range.start;
            while pos < range.end {
                let end = range.end.min((pos / FRAME + 1) * FRAME);
                let frame = timeout(WAIT, result.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                assert_eq!(frame.data.as_ref(), &data[pos..end]);
                pos = end;
            }
            assert!(result.next().await.is_none());
            assert!(result.next().await.is_none());
            assert_eq!(slots.available_permits(), 1);
        }
    }

    #[tokio::test]
    async fn replay_response_short_read_does_not_emit_prefix_or_extra_frames() {
        let dir = Dir::new();
        let spool = seal(&dir, b"six!!!");
        spool.truncate_for_test(3).unwrap();
        let slots = Arc::new(Semaphore::new(1));
        let mut result = stream(spool, 1..6, permit(&slots), Instant::now() + WAIT);
        let status = timeout(WAIT, result.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(status.code(), Code::DataLoss);
        assert!(result.next().await.is_none());
        assert_eq!(slots.available_permits(), 1);
    }

    #[tokio::test]
    async fn replay_response_charges_queued_frame_after_body_drop() {
        let dir = Dir::new();
        let spool = seal(&dir, b"payload");
        let slots = Arc::new(Semaphore::new(1));
        let mut result = stream(spool, 1..3, permit(&slots), Instant::now() + WAIT);
        let frame = timeout(WAIT, result.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(frame.data.as_ref(), b"ay");
        drop(result);
        assert_eq!(slots.available_permits(), 0);
        drop(frame);
        assert_eq!(slots.available_permits(), 1);
    }

    #[tokio::test]
    async fn handoff_replay_keeps_file_charged_through_last_slice_after_cancel() {
        let dir = Dir::new();
        let spool = seal(&dir, b"retained");
        let file = Arc::downgrade(&spool);
        let slots = Arc::new(Semaphore::new(1));
        let mut result = handoff(spool, 0..1, permit(&slots), Instant::now() + WAIT);
        let frame = timeout(WAIT, result.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(frame.data.as_ref(), b"r");
        let last = frame.data.slice(..);
        drop(frame);
        drop(result);
        assert!(file.upgrade().is_some());
        assert_eq!(slots.available_permits(), 0);
        drop(last);
        assert!(file.upgrade().is_none());
        assert_eq!(slots.available_permits(), 1);
    }

    #[tokio::test]
    async fn replay_response_keeps_blocking_work_charged_after_body_drop() {
        let dir = Dir::new();
        let spool = seal(&dir, b"payload");
        let file = Arc::downgrade(&spool);
        let slots = Arc::new(Semaphore::new(1));
        let transfer = permit(&slots);
        let mut frames = Frames {
            spool,
            range: 0..1,
            transfer: Arc::clone(&transfer),
            read: None,
            hold_file: false,
        };
        let (started, entered) = oneshot::channel();
        let (release, gate) = std::sync::mpsc::channel();
        frames.read = Some(frames.start_read(1, move |spool, offset, len| {
            started.send(()).unwrap();
            gate.recv_timeout(WAIT).unwrap();
            read_frame(spool, offset, len)
        }));
        let result = timed(Box::pin(frames), transfer, Instant::now() + WAIT);
        timeout(WAIT, entered).await.unwrap().unwrap();
        drop(result);
        assert_eq!(slots.available_permits(), 0);
        assert!(file.upgrade().is_some());
        release.send(()).unwrap();
        let _permit = timeout(WAIT, slots.acquire()).await.unwrap().unwrap();
        assert!(file.upgrade().is_none());
    }

    #[tokio::test]
    async fn replay_response_idle_deadline_releases_spool_after_prefix() {
        let dir = Dir::new();
        let data = vec![7; FRAME + 1];
        let spool = seal(&dir, &data);
        let file = Arc::downgrade(&spool);
        let slots = Arc::new(Semaphore::new(1));
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut result = stream(spool, 0..data.len() as u64, permit(&slots), deadline);
        let frame = timeout(WAIT, result.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(frame.data.as_ref(), &data[..FRAME]);
        drop(frame);
        assert_eq!(slots.available_permits(), 0);
        // Do not poll for the missing suffix. The watchdog owns expiration.
        let _permit = timeout(WAIT, slots.acquire()).await.unwrap().unwrap();
        assert!(file.upgrade().is_none());
        let status = result.next().await.unwrap().unwrap_err();
        assert_eq!(status.code(), Code::DeadlineExceeded);
        assert!(result.next().await.is_none());
    }
}

//! Replay a sealed upload without buffering it in the router.
use crate::{
    bytestream::FRAME,
    frontend::{RequestChannel, completion, disconnected, forward_until, spool_lease::SpoolFile},
    wire::google::bytestream::WriteRequest,
};
use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{Arc, Mutex, Weak},
    task::{Context, Poll, ready},
};
use tokio::{
    sync::{Notify, OwnedSemaphorePermit},
    task::{AbortHandle, JoinHandle, spawn_blocking},
    time::Instant,
};
use tokio_stream::Stream;
use tonic::Status;

enum Progress {
    Sending,
    Finished,
    Failed(Status),
}

// The RPC owns this guard even when the transport retains its request body.
struct Replay {
    source: Arc<Source>,
}

struct Source {
    spool: Arc<SpoolFile>,
    transfer: Arc<OwnedSemaphorePermit>,
    progress: Mutex<Progress>,
    failed: Notify,
    read: Mutex<ReadJob>,
}

enum ReadJob {
    Unstarted,
    Idle,
    Submitted(AbortHandle),
    Closed,
}

impl Replay {
    fn new(spool: Arc<SpoolFile>, transfer: Arc<OwnedSemaphorePermit>) -> Self {
        Self {
            source: Arc::new(Source {
                spool,
                transfer,
                progress: Mutex::new(Progress::Sending),
                failed: Notify::new(),
                read: Mutex::new(ReadJob::Unstarted),
            }),
        }
    }

    fn verify_reply(&self, reply: Result<i64, Status>) -> Result<(), Status> {
        let progress = self.source.progress.lock().unwrap();
        if let Progress::Failed(error) = &*progress {
            return Err(error.clone());
        }
        let committed = reply?;
        if !matches!(*progress, Progress::Finished) {
            return Err(Status::data_loss("owner acknowledged an incomplete replay"));
        }
        if u64::try_from(committed) != Ok(self.source.spool.len()) {
            return Err(Status::data_loss("unexpected owner acknowledgement"));
        }
        Ok(())
    }

    fn verify_degraded_reply(&self, reply: Result<i64, Status>) -> Result<PeerAck, Status> {
        let result = self.verify_reply(reply);
        if let Err(error) = &result
            && disconnected(error)
            && self.source.spool.len() != 0
        {
            // Close the read gate under the same mutex as start_read. Once
            // local I/O has begun, a coincident socket error can hide a local
            // replay failure or an ambiguous acknowledgement. Refuse it.
            let mut read = self.source.read.lock().unwrap();
            if matches!(*read, ReadJob::Unstarted) {
                *read = ReadJob::Closed;
                return Ok(PeerAck::Disconnected(error.clone()));
            }
        }
        result.map(|()| PeerAck::Committed)
    }
}

impl Drop for Replay {
    fn drop(&mut self) {
        let mut read = self.source.read.lock().unwrap();
        if let ReadJob::Submitted(read) = std::mem::replace(&mut *read, ReadJob::Closed) {
            read.abort();
        }
    }
}

impl Source {
    fn start_read(
        &self,
        offset: u64,
        wanted: usize,
        read_frame: impl FnOnce(Arc<SpoolFile>, u64, usize) -> io::Result<Vec<u8>> + Send + 'static,
    ) -> Option<JoinHandle<io::Result<Vec<u8>>>> {
        // Register atomically with RPC teardown. An already running read
        // keeps both charges until its positional I/O returns.
        let mut read = self.read.lock().unwrap();
        if matches!(*read, ReadJob::Closed) {
            return None;
        }
        let spool = Arc::clone(&self.spool);
        let transfer = Arc::clone(&self.transfer);
        let job = spawn_blocking(move || {
            let _transfer = transfer;
            read_frame(spool, offset, wanted)
        });
        *read = ReadJob::Submitted(job.abort_handle());
        Some(job)
    }

    fn finish_read(&self) {
        let mut read = self.read.lock().unwrap();
        if matches!(*read, ReadJob::Submitted(_)) {
            *read = ReadJob::Idle;
        }
    }
}

struct Frames {
    // The transport may outlive send(). Its ordinary outbound body permit
    // charges queued DATA, but it cannot start another read after send exits.
    replay: Weak<Source>,
    name: String,
    offset: u64,
    done: bool,
    read: Option<JoinHandle<io::Result<Vec<u8>>>>,
}

impl Frames {
    fn new(replay: &Replay, name: &str) -> Self {
        Self {
            replay: Arc::downgrade(&replay.source),
            name: name.to_owned(),
            offset: 0,
            done: false,
            read: None,
        }
    }
}

impl Drop for Frames {
    fn drop(&mut self) {
        if let Some(read) = &self.read {
            // Abort queued work. An already running read retains both
            // leases until its positional I/O returns.
            read.abort();
        }
    }
}

impl Stream for Frames {
    type Item = WriteRequest;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<WriteRequest>> {
        let Some(replay) = self.replay.upgrade().filter(|_| !self.done) else {
            return Poll::Ready(None);
        };
        let offset = self.offset;
        let wanted = (replay.spool.len() - offset).min(FRAME as u64) as usize;
        let data = if wanted == 0 {
            Vec::new()
        } else {
            if self.read.is_none() {
                self.read = replay.start_read(offset, wanted, crate::bytestream::replay::frame);
            }
            let Some(read) = self.read.as_mut() else {
                return Poll::Ready(None);
            };
            let result = ready!(Pin::new(read).poll(cx))
                .map_err(|error| Status::internal(format!("upload replay worker: {error}")))
                .and_then(|read| {
                    read.map_err(|error| Status::data_loss(format!("read sealed upload: {error}")))
                });
            self.read = None;
            replay.finish_read();
            match result {
                Ok(data) => data,
                Err(status) => {
                    self.done = true;
                    *replay.progress.lock().unwrap() = Progress::Failed(status);
                    replay.failed.notify_one();
                    return Poll::Ready(None);
                }
            }
        };
        self.offset += data.len() as u64;
        self.done = self.offset == replay.spool.len();
        if self.done {
            *replay.progress.lock().unwrap() = Progress::Finished;
        }
        Poll::Ready(Some(WriteRequest {
            resource_name: std::mem::take(&mut self.name),
            write_offset: offset as i64,
            finish_write: self.done,
            data,
        }))
    }
}

async fn replay_reply(
    channel: RequestChannel,
    name: &str,
    spool: Arc<SpoolFile>,
    transfer: Arc<OwnedSemaphorePermit>,
    until: Instant,
) -> Result<(Replay, Result<i64, Status>), Status> {
    if Instant::now() >= until {
        return Err(Status::deadline_exceeded("owner timed out"));
    }
    if spool.len() > i64::MAX as u64 {
        return Err(Status::internal("upload replay length exceeds wire range"));
    }
    let replay = Replay::new(spool, transfer);
    let request = Frames::new(&replay, name);
    let result = tokio::select! {
        biased;
        () = replay.source.failed.notified() => Err(Status::internal("upload replay failed")),
        reply = forward_until(completion::write(channel, request), until) => {
            reply.map(|reply| reply.into_inner().committed_size)
        }
    };
    Ok((replay, result))
}

pub(in crate::frontend::cluster) async fn send(
    channel: RequestChannel,
    name: &str,
    spool: Arc<SpoolFile>,
    transfer: Arc<OwnedSemaphorePermit>,
    until: Instant,
) -> Result<(), Status> {
    let (replay, reply) = replay_reply(channel, name, spool, transfer, until).await?;
    replay.verify_reply(reply)
}

#[derive(Debug)]
pub(super) enum PeerAck {
    Committed,
    Disconnected(Status),
}

pub(super) async fn send_degraded(
    channel: RequestChannel,
    name: &str,
    spool: Arc<SpoolFile>,
    transfer: Arc<OwnedSemaphorePermit>,
    until: Instant,
) -> Result<PeerAck, Status> {
    let (replay, reply) = replay_reply(channel, name, spool, transfer, until).await?;
    replay.verify_degraded_reply(reply)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{cas_dir::Dir, frontend::spool_lease::SpoolLease};
    use sha2::{Digest, Sha256};
    use std::time::Duration;
    use tokio::{sync::Semaphore, time::timeout};
    use tokio_stream::StreamExt;
    use tonic::Code;

    const NAME: &str = "uploads/replay/blobs/test/size";
    const WAIT: Duration = Duration::from_secs(2);

    fn replay(bytes: &[u8]) -> Replay {
        let dir = Dir::new();
        let lease = SpoolLease::open(&dir.0, 1, bytes.len().max(1) as u64).unwrap();
        replay_with(&lease, &Arc::new(Semaphore::new(1)), bytes)
    }

    fn replay_with(lease: &SpoolLease, slots: &Arc<Semaphore>, bytes: &[u8]) -> Replay {
        let spool = lease
            .create(bytes.len() as u64)
            .unwrap()
            .append(0, bytes)
            .unwrap()
            .seal(Sha256::digest(bytes).into())
            .unwrap();
        let transfer = Arc::clone(slots).try_acquire_owned().unwrap();
        Replay::new(spool, Arc::new(transfer))
    }

    fn socket_error(kind: io::ErrorKind) -> Status {
        let mut error = Status::unavailable("test socket error");
        error.set_source(Arc::new(io::Error::from(kind)));
        crate::frontend::owner_unavailable(&error)
    }

    #[tokio::test]
    async fn a_bound_but_unlistened_owner_causes_a_real_eligible_refusal() {
        use crate::frontend::{Frontend, owner::Owner};
        use std::net::{Ipv4Addr, SocketAddrV4};
        use tokio::net::TcpSocket;
        use tonic::transport::Endpoint;

        // Keep the port claimed so another test cannot turn this into a
        // listening endpoint between choosing it and dialing it.
        let socket = TcpSocket::new_v4().unwrap();
        socket
            .bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0).into())
            .unwrap();
        let address = socket.local_addr().unwrap();
        let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
        let mut peer = Frontend::new(Owner::new(endpoint, address.port()), false);
        peer.replica = Some(crate::incoming::large_member_pin(
            &crate::incoming::member_header(&[7; 32]),
        ));
        let channel = peer.dispatch(peer.upload_slot().unwrap()).unwrap();
        let source = replay(b"refused");
        let ack = send_degraded(
            channel,
            NAME,
            source.source.spool.clone(),
            source.source.transfer.clone(),
            Instant::now() + WAIT,
        )
        .await
        .unwrap();
        assert!(matches!(ack, PeerAck::Disconnected(error) if disconnected(&error)));
        drop(socket);
    }

    #[tokio::test]
    async fn reset_during_local_replay_is_hard_and_an_untouched_omission_closes_the_read_gate() {
        let untouched = replay(b"untouched");
        let reset = socket_error(io::ErrorKind::ConnectionReset);
        let reply = untouched.verify_degraded_reply(Err(reset.clone())).unwrap();
        assert!(matches!(reply, PeerAck::Disconnected(_)));
        let late = untouched
            .source
            .start_read(0, 1, |_, _, _| panic!("read gate was closed"));
        assert!(late.is_none());

        let source = replay(b"read in progress");
        let (started, entered) = tokio::sync::oneshot::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let read = source
            .source
            .start_read(0, 1, move |_, _, _| {
                started.send(()).unwrap();
                gate.recv_timeout(WAIT).unwrap();
                Err(io::Error::new(io::ErrorKind::InvalidData, "damaged spool"))
            })
            .unwrap();
        timeout(WAIT, entered).await.unwrap().unwrap();
        assert!(source.verify_degraded_reply(Err(reset)).is_err());
        release.send(()).unwrap();
        assert_eq!(
            timeout(WAIT, read)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn a_socket_like_wire_status_does_not_authorize_a_sealed_omission() {
        let tagged = socket_error(io::ErrorKind::ConnectionRefused);
        let wire = Status::from_header_map(tagged.into_http::<()>().headers()).unwrap();
        assert!(!disconnected(&wire));
        let source = replay(b"wire refusal");
        assert!(source.verify_degraded_reply(Err(wire)).is_err());
        assert!(
            source
                .verify_degraded_reply(Err(Status::deadline_exceeded("upload timeout")))
                .is_err()
        );
    }

    #[test]
    fn replay_upload_cancels_queued_read_with_body_retained() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = Dir::new();
            let data = b"queued";
            let lease = SpoolLease::open(&dir.0, 1, data.len() as u64).unwrap();
            let slots = Arc::new(Semaphore::new(1));
            let source = replay_with(&lease, &slots, data);
            let mut frames = Frames::new(&source, NAME);

            let (started, entered) = tokio::sync::oneshot::channel();
            let (release, gate) = std::sync::mpsc::channel();
            let blocker = spawn_blocking(move || {
                started.send(()).unwrap();
                gate.recv_timeout(WAIT).unwrap();
            });
            timeout(WAIT, entered).await.unwrap().unwrap();

            let mut context = Context::from_waker(std::task::Waker::noop());
            assert!(Pin::new(&mut frames).poll_next(&mut context).is_pending());
            drop(source);
            // Leave the body idle after the RPC has gone away. A late read
            // must not start even when the blocking worker becomes available.
            release.send(()).unwrap();
            timeout(WAIT, blocker).await.unwrap().unwrap();
            let error = timeout(WAIT, frames.read.as_mut().unwrap())
                .await
                .unwrap()
                .expect_err("a queued read ran after its RPC was dropped");
            assert!(error.is_cancelled());
            assert_eq!(slots.available_permits(), 1);
            assert!(lease.reserve(data.len() as u64).is_ok());
            assert!(frames.next().await.is_none());
        });
    }

    #[tokio::test]
    async fn replay_upload_keeps_running_read_charged_through_teardown() {
        let dir = Dir::new();
        let data = b"running";
        let lease = SpoolLease::open(&dir.0, 1, data.len() as u64).unwrap();
        let slots = Arc::new(Semaphore::new(1));
        let source = replay_with(&lease, &slots, data);
        let mut frames = Frames::new(&source, NAME);
        let (started, entered) = tokio::sync::oneshot::channel();
        let (release, gate) = std::sync::mpsc::channel();
        frames.read = source
            .source
            .start_read(0, data.len(), move |spool, offset, len| {
                started.send(()).unwrap();
                gate.recv_timeout(WAIT).unwrap();
                crate::bytestream::replay::frame(spool, offset, len)
            });
        timeout(WAIT, entered).await.unwrap().unwrap();

        // Model a concurrent body poll that upgraded the weak source just
        // before teardown. It must not be able to submit a read afterward.
        let retained = Arc::clone(&source.source);
        let (started, entered) = tokio::sync::oneshot::channel();
        let rpc = tokio::spawn(async move {
            let _replay = source;
            started.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        timeout(WAIT, entered).await.unwrap().unwrap();
        rpc.abort();
        assert!(
            timeout(WAIT, rpc)
                .await
                .unwrap()
                .unwrap_err()
                .is_cancelled()
        );
        assert!(
            retained
                .start_read(0, data.len(), |_, _, _| panic!("replay closed"))
                .is_none()
        );
        drop(retained);
        drop(frames);
        assert_eq!(slots.available_permits(), 0);
        assert!(lease.reserve(data.len() as u64).is_err());

        release.send(()).unwrap();
        let _permit = timeout(WAIT, slots.acquire()).await.unwrap().unwrap();
        assert!(lease.reserve(data.len() as u64).is_ok());
    }

    #[tokio::test]
    async fn replay_upload_frames_require_exact_completion() {
        let bytes = [vec![7; FRAME], vec![19; FRAME], vec![31; 37]].concat();
        let source = replay(&bytes);
        let mut frames = Frames::new(&source, NAME);
        let expected = bytes.len() as i64;
        for (index, chunk) in bytes.chunks(FRAME).enumerate() {
            assert_eq!(
                source.verify_reply(Ok(expected)).unwrap_err().code(),
                Code::DataLoss
            );
            let frame = timeout(WAIT, frames.next()).await.unwrap().unwrap();
            assert_eq!(frame.resource_name, if index == 0 { NAME } else { "" });
            assert_eq!(frame.write_offset, (index * FRAME) as i64);
            assert_eq!(frame.data, chunk);
            assert_eq!(frame.finish_write, index == 2);
        }
        assert!(timeout(WAIT, frames.next()).await.unwrap().is_none());
        assert_eq!(
            source.verify_reply(Ok(expected - 1)).unwrap_err().code(),
            Code::DataLoss
        );
        source.verify_reply(Ok(expected)).unwrap();
    }

    #[tokio::test]
    async fn replay_upload_short_read_wins_over_owner_reply() {
        let source = replay(&vec![3; FRAME + 1]);
        source.source.spool.truncate_for_test(FRAME as u64).unwrap();
        let mut frames = Frames::new(&source, NAME);
        let frame = timeout(WAIT, frames.next()).await.unwrap().unwrap();
        assert_eq!(frame.data.len(), FRAME);
        assert!(!frame.finish_write);
        assert!(timeout(WAIT, frames.next()).await.unwrap().is_none());
        timeout(WAIT, source.source.failed.notified())
            .await
            .unwrap();
        let failure = source
            .verify_reply(Err(Status::unavailable("owner offline")))
            .unwrap_err();
        assert_eq!(failure.code(), Code::DataLoss);
        assert!(failure.message().contains("spool truncated"));
    }

    #[tokio::test]
    async fn replay_upload_empty_and_reclaimed_source_are_distinct() {
        let source = replay(&[]);
        let mut frames = Frames::new(&source, NAME);
        let frame = frames.next().await.unwrap();
        assert_eq!(frame.resource_name, NAME);
        assert_eq!(frame.write_offset, 0);
        assert!(frame.data.is_empty() && frame.finish_write);
        source.verify_reply(Ok(0)).unwrap();
        assert!(frames.next().await.is_none());

        let source = replay(b"unpolled");
        let mut cancelled = Frames::new(&source, NAME);
        drop(source);
        assert!(cancelled.next().await.is_none());
    }
}

//! Replay a sealed upload without buffering it in the router.
use crate::{
    bytestream::FRAME,
    frontend::{RequestChannel, completion, disconnected, owner_response, spool_lease::SpoolFile},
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

    fn omit_silent_peer(&self) -> bool {
        // Idle means the last local read succeeded. A pending or failed
        // read keeps its Submitted state until teardown, which must win.
        let mut read = self.source.read.lock().unwrap();
        if !matches!(*read, ReadJob::Idle) {
            return false;
        }
        *read = ReadJob::Closed;
        true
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
            match result {
                Ok(data) => {
                    replay.finish_read();
                    data
                }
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
    allow_silence: bool,
) -> Result<ReplayReply, Status> {
    if Instant::now() >= until {
        return Err(Status::deadline_exceeded("owner timed out"));
    }
    if spool.len() > i64::MAX as u64 {
        return Err(Status::internal("upload replay length exceeds wire range"));
    }
    let replay = Replay::new(spool, transfer);
    let request = Frames::new(&replay, name);
    let progress = Arc::new(if allow_silence {
        completion::WriteProgress::watch_silence()
    } else {
        completion::WriteProgress::default()
    });
    let write = completion::write_observed(channel, request, Arc::clone(&progress));
    let result = tokio::select! {
        biased;
        () = replay.source.failed.notified() => Err(Status::internal("upload replay failed")),
        reply = tokio::time::timeout_at(until, write) => match reply {
            Ok(reply) => owner_response(reply).map(|reply| reply.into_inner().committed_size),
            Err(_)
                if allow_silence
                    && progress.waiting_for_response()
                    && replay.omit_silent_peer() =>
            {
                return Ok(ReplayReply::Silent);
            }
            Err(_) => Err(Status::deadline_exceeded("owner timed out")),
        },
    };
    Ok(ReplayReply::Received(replay, result))
}

enum ReplayReply {
    Received(Replay, Result<i64, Status>),
    Silent,
}

pub(in crate::frontend::cluster) async fn send(
    channel: RequestChannel,
    name: &str,
    spool: Arc<SpoolFile>,
    transfer: Arc<OwnedSemaphorePermit>,
    until: Instant,
) -> Result<(), Status> {
    match replay_reply(channel, name, spool, transfer, until, false).await? {
        ReplayReply::Received(replay, reply) => replay.verify_reply(reply),
        ReplayReply::Silent => Err(Status::internal("unexpected silent replay omission")),
    }
}

#[derive(Debug)]
pub(super) enum PeerAck {
    Committed,
    Disconnected(Status),
    Silent,
}

pub(super) async fn send_degraded(
    channel: RequestChannel,
    name: &str,
    spool: Arc<SpoolFile>,
    transfer: Arc<OwnedSemaphorePermit>,
    until: Instant,
    allow_silence: bool,
) -> Result<PeerAck, Status> {
    match replay_reply(channel, name, spool, transfer, until, allow_silence).await? {
        ReplayReply::Received(replay, reply) => replay.verify_degraded_reply(reply),
        ReplayReply::Silent => Ok(PeerAck::Silent),
    }
}

#[cfg(test)]
mod response_boundary_tests;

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

    pub(super) fn replay(bytes: &[u8]) -> Replay {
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
            false,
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
        assert!(!untouched.omit_silent_peer(), "no replay has been sent");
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
        assert!(!source.omit_silent_peer(), "local read is still running");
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

    #[tokio::test]
    async fn sealed_replay_omits_only_local_silence_before_response() {
        use crate::wire::google::bytestream::WriteResponse;
        use http_body_util::{Limited, StreamBody};
        use hyper::{server::conn::http2, service::service_fn};
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use prost::Message as _;
        use std::{convert::Infallible, future::ready};
        use tokio::{io::duplex, sync::oneshot, task::JoinSet};
        use tonic::codec::Codec;
        use tonic::{body::Body, transport::Endpoint};

        #[derive(Clone, Copy)]
        enum Reply {
            Silent,
            PartialAck,
            Status(Code),
        }

        async fn attempt(
            reply: Reply,
            allow_silence: bool,
            name: &str,
            payload: &[u8],
            deadline: Duration,
        ) -> Result<PeerAck, Status> {
            let expected_size = payload.len();
            let expected_hash = Sha256::digest(payload);
            let resource = name.to_owned();
            let (client, server) = duplex(16 << 10);
            let stream = Mutex::new(Some(client));
            let endpoint = Endpoint::from_static("http://sealed-replay.test");
            let channel = endpoint
                .clone()
                .connect_with_connector_lazy(tower::service_fn(move |_| {
                    ready(
                        stream
                            .lock()
                            .unwrap()
                            .take()
                            .map(TokioIo::new)
                            .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected)),
                    )
                }));
            let (sent, seen) = oneshot::channel();
            let sent = Mutex::new(Some(sent));
            let mut servers = JoinSet::new();
            servers.spawn(http2::Builder::new(TokioExecutor::new()).serve_connection(
                TokioIo::new(server),
                service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                    let sent = sent.lock().unwrap().take().unwrap();
                    let resource = resource.clone();
                    async move {
                        // A final one-byte WriteRequest has its own gRPC and
                        // protobuf headers. Verify the decoded stream instead
                        // of treating its wire suffix as raw object bytes.
                        let body = Limited::new(request.into_body(), expected_size + 16 * 1024);
                        let decoder =
                            tonic_prost::ProstCodec::<WriteResponse, WriteRequest>::default()
                                .decoder();
                        let mut frames =
                            tonic::Streaming::new_request(decoder, body, None, Some(FRAME + 1024));
                        let mut offset = 0;
                        let mut hash = Sha256::new();
                        while let Some(write) = frames.message().await.unwrap() {
                            assert_eq!(write.write_offset, offset as i64);
                            assert_eq!(
                                write.resource_name,
                                if offset == 0 { &resource } else { "" }
                            );
                            assert!(!write.data.is_empty());
                            offset += write.data.len();
                            assert!(offset <= expected_size);
                            assert_eq!(write.finish_write, offset == expected_size);
                            hash.update(&write.data);
                        }
                        assert_eq!(offset, expected_size);
                        assert_eq!(hash.finalize(), expected_hash);
                        sent.send(()).unwrap();
                        let response = match reply {
                            Reply::Silent => std::future::pending().await,
                            Reply::PartialAck => {
                                use hyper::body::{Bytes, Frame};

                                let message = WriteResponse { committed_size: 12 };
                                let mut frame = vec![0];
                                frame.extend((message.encoded_len() as u32).to_be_bytes());
                                message.encode(&mut frame).unwrap();
                                let body = tokio_stream::once(Ok::<_, Infallible>(Frame::data(
                                    Bytes::from(frame),
                                )))
                                .chain(tokio_stream::pending());
                                hyper::Response::builder()
                                    .header("content-type", "application/grpc")
                                    .body(Body::new(StreamBody::new(body)))
                                    .unwrap()
                            }
                            Reply::Status(code) => {
                                Status::new(code, "fixture owner refusal").into_http()
                            }
                        };
                        Ok::<_, Infallible>(response)
                    }
                }),
            ));
            let channel = RequestChannel {
                channel,
                replica: None,
                owner: crate::frontend::owner::Owner::new(endpoint, 0),
                permit: Arc::new(Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap()),
            };
            let source = replay(payload);
            let attempt = send_degraded(
                channel,
                name,
                source.source.spool.clone(),
                source.source.transfer.clone(),
                Instant::now() + deadline,
                allow_silence,
            );
            tokio::pin!(attempt);
            tokio::select! {
                biased;
                receipt = seen => receipt.expect("owner saw request DATA"),
                result = &mut attempt => panic!("attempt completed before the owner saw the body: {result:?}"),
            }
            attempt.await
        }

        let (silent, strict, partial_ack, wire_deadline, corrupt) = tokio::join!(
            attempt(Reply::Silent, true, NAME, b"test payload", WAIT),
            attempt(Reply::Silent, false, NAME, b"test payload", WAIT),
            attempt(Reply::PartialAck, true, NAME, b"test payload", WAIT),
            attempt(
                Reply::Status(Code::DeadlineExceeded),
                true,
                NAME,
                b"test payload",
                WAIT
            ),
            attempt(
                Reply::Status(Code::DataLoss),
                true,
                NAME,
                b"test payload",
                WAIT
            ),
        );
        assert!(matches!(silent.unwrap(), PeerAck::Silent));
        for refusal in [strict, partial_ack, wire_deadline] {
            assert_eq!(refusal.unwrap_err().code(), Code::DeadlineExceeded);
        }
        assert_eq!(corrupt.unwrap_err().code(), Code::DataLoss);

        // Exercise the same connected-but-silent owner with a real sealed
        // object over the standard large threshold. The deadline is the
        // production large peer timeout; no policy window is extended.
        let large = vec![0x5b; forge_service::store::OBJECT_LIMIT + 1];
        let digest = Sha256::digest(&large);
        let key: [u8; 32] = digest.into();
        let name = format!("uploads/replay/blobs/{digest:x}/{}", large.len());
        let timeout = super::super::payload_peer_timeout(large.len() as u64);
        let silent = attempt(Reply::Silent, true, &name, &large, timeout)
            .await
            .expect("complete large replay to a connected silent owner");
        assert!(matches!(silent, PeerAck::Silent));

        let ticket = (key, large.len() as u64);
        let mut publications = 0;
        super::super::publish_shared_sealed_waves(
            ticket,
            super::super::SharedSealedRoute::Active,
            |_| {
                std::future::ready(Ok([
                    Some(Ok(PeerAck::Committed)),
                    Some(Ok(PeerAck::Silent)),
                    Some(Ok(PeerAck::Committed)),
                ]))
            },
            async |actual, repair| {
                assert_eq!(actual, ticket);
                assert!(repair, "one silent owner must create one repair receipt");
                publications += 1;
                Ok(())
            },
        )
        .await
        .expect("two committed copies plus one silent peer are publishable");
        assert_eq!(publications, 1);

        // One additional omission makes the same active two-ack publication
        // fail closed and must not issue a second receipt or repair ticket.
        let refused = super::super::publish_shared_sealed_waves(
            ticket,
            super::super::SharedSealedRoute::Active,
            |_| {
                std::future::ready(Ok([
                    Some(Ok(PeerAck::Committed)),
                    Some(Ok(PeerAck::Silent)),
                    Some(Ok(PeerAck::Silent)),
                ]))
            },
            async |_, _| -> Result<(), Status> {
                panic!("dual omission attempted publication or repair")
            },
        )
        .await
        .unwrap_err();
        assert_eq!(refused.code(), Code::DeadlineExceeded);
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

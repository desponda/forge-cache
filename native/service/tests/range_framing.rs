#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
//! Verify range authentication with uneven owner frames and held or failed trailers.
//! Run `cargo test --offline --locked --manifest-path native/service/Cargo.toml --test range_framing`.
//! Counts cover the owner wire payload and frames. The fixture does not sample router memory.

#[allow(dead_code)] // The fixture uses the shared router lifecycle.
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Generated protobuf bindings.
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use prost::bytes::Bytes;
use sha2::{Digest as _, Sha256};
use std::{
    net::Ipv4Addr,
    os::unix::process::ExitStatusExt,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::{JoinHandle, JoinSet, spawn_blocking},
    time::timeout,
};
use tokio_stream::{StreamExt, wrappers::TcpListenerStream};
use tonic::{
    Code, Request, Response, Status,
    codegen::BoxStream,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint, Server},
};
use wire::{
    build::bazel::remote::execution::v2::{
        GetCapabilitiesRequest, ServerCapabilities,
        capabilities_server::{Capabilities, CapabilitiesServer},
    },
    google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_client::ByteStreamClient,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};

const PIN: &str = "x-forge-static-replica-v1";
const BLOCK: usize = 64 * 1024;
const TAIL: usize = 43;
const SIZE: usize = 3 * BLOCK + TAIL;
const INTERRUPTED_PREFIX: usize = 70_000;
const FRAME_SIZES: [usize; 5] = [17, 40_003, 29_851, 65_519, 1_021];
const START: Duration = Duration::from_secs(10);
const EVENT: Duration = Duration::from_secs(2);
const QUIET: Duration = Duration::from_millis(150);
const RPC: Duration = Duration::from_secs(8);
const CLEANUP: Duration = Duration::from_secs(3);

const CROSSING: ClientRange = ClientRange {
    offset: BLOCK - 5,
    limit: 17,
};
const CLIPPED_TAIL: ClientRange = ClientRange {
    offset: 3 * BLOCK - 13,
    limit: 128,
};
const SHORT_BLOCK: ClientRange = ClientRange {
    offset: 3 * BLOCK + 11,
    limit: 19,
};

#[derive(Clone, Copy)]
struct ClientRange {
    offset: usize,
    limit: usize,
}

impl ClientRange {
    fn expected(self, payload: &[u8]) -> &[u8] {
        &payload[self.offset..(self.offset + self.limit).min(payload.len())]
    }
}

#[derive(Default)]
struct Stats {
    bytes: AtomicUsize,
    frames: AtomicUsize,
}

impl Stats {
    fn check(&self, bytes: usize, frames: usize) {
        assert_eq!(self.bytes.load(Relaxed), bytes, "owner payload bytes");
        assert_eq!(self.frames.load(Relaxed), frames, "owner data frames");
    }
}

struct Call {
    member: usize,
    offset: usize,
    limit: usize,
    stats: Arc<Stats>,
    response: oneshot::Sender<Result<Body, Status>>,
}

impl Call {
    fn check(&self, offset: usize, limit: usize) {
        assert_eq!(
            (self.offset, self.limit),
            (offset, limit),
            "owner {} request offset and limit",
            self.member
        );
    }

    fn send(self, response: Result<Body, Status>) -> Arc<Stats> {
        self.response.send(response).expect("reply to owner read");
        self.stats
    }

    fn serve(self, corrupt_last_byte: bool) -> Arc<Stats> {
        self.send(Ok(Body {
            corrupt_last_byte,
            trailer: None,
            interrupt_after: None,
        }))
    }

    fn interrupt(self, prefix: usize) -> Arc<Stats> {
        assert!(
            prefix > 0 && prefix < SIZE,
            "fixture needs a real partial read"
        );
        self.send(Ok(Body {
            corrupt_last_byte: false,
            trailer: None,
            interrupt_after: Some(prefix),
        }))
    }

    fn miss(self) -> Arc<Stats> {
        self.send(Err(Status::not_found("fixture object absent")))
    }

    fn hold(self) -> (Arc<Stats>, HeldTrailer) {
        let (sent, delivered) = oneshot::channel();
        let (release, trailer) = oneshot::channel();
        let stats = self.send(Ok(Body {
            corrupt_last_byte: false,
            trailer: Some(Trailer { sent, trailer }),
            interrupt_after: None,
        }));
        (stats, HeldTrailer { delivered, release })
    }
}

#[derive(Debug)]
struct Body {
    corrupt_last_byte: bool,
    trailer: Option<Trailer>,
    interrupt_after: Option<usize>,
}

#[derive(Debug)]
struct Trailer {
    sent: oneshot::Sender<()>,
    trailer: oneshot::Receiver<Option<Status>>,
}

struct HeldTrailer {
    delivered: oneshot::Receiver<()>,
    release: oneshot::Sender<Option<Status>>,
}

impl HeldTrailer {
    fn release(self, error: Option<Status>) {
        self.release
            .send(error)
            .expect("release held owner trailer");
    }
}

#[derive(Clone)]
struct Peer {
    member: usize,
    identity: MetadataValue<Ascii>,
    name: Arc<str>,
    payload: Bytes,
    calls: mpsc::Sender<Call>,
}

#[tonic::async_trait]
impl Capabilities for Peer {
    async fn get_capabilities(
        &self,
        _: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        let mut response = Response::new(ServerCapabilities::default());
        response.metadata_mut().insert(PIN, self.identity.clone());
        Ok(response)
    }
}

#[tonic::async_trait]
impl ByteStream for Peer {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        if request.metadata().get(PIN) != Some(&self.identity) {
            return Err(Status::failed_precondition("incorrect fixture replica pin"));
        }
        let query = request.into_inner();
        if query.resource_name != *self.name {
            return Err(Status::not_found("unexpected fixture object"));
        }
        let offset = usize::try_from(query.read_offset)
            .ok()
            .filter(|&offset| offset < SIZE)
            .ok_or_else(|| Status::out_of_range("fixture offset out of range"))?;
        let limit = usize::try_from(query.read_limit)
            .map_err(|_| Status::invalid_argument("fixture negative limit"))?;
        let end = if limit == 0 {
            SIZE
        } else {
            offset.saturating_add(limit).min(SIZE)
        };
        let (response, control) = oneshot::channel();
        let stats = Arc::new(Stats::default());
        self.calls
            .try_send(Call {
                member: self.member,
                offset,
                limit,
                stats: stats.clone(),
                response,
            })
            .map_err(|_| Status::resource_exhausted("fixture call queue bound"))?;
        let reply = timeout(RPC, control)
            .await
            .map_err(|_| Status::internal("fixture omitted peer reply"))?
            .map_err(|_| Status::cancelled("fixture dropped peer reply"))??;
        let mut data = self.payload.slice(offset..end);
        if reply.corrupt_last_byte {
            let mut damaged = data.to_vec();
            *damaged.last_mut().expect("nonempty fault payload") ^= 0xff;
            data = Bytes::from(damaged);
        }
        let interrupt_after = reply.interrupt_after;
        if let Some(prefix) = interrupt_after {
            data = data.slice(..prefix.min(data.len()));
        }

        let mut sizes = FRAME_SIZES.into_iter().cycle();
        let frames = tokio_stream::iter(std::iter::from_fn(move || {
            if data.is_empty() {
                return None;
            }
            let data = data.split_to(data.len().min(sizes.next().unwrap()));
            stats.bytes.fetch_add(data.len(), Relaxed);
            stats.frames.fetch_add(1, Relaxed);
            Some(Ok(ReadResponse { data }))
        }));
        let interruption = tokio_stream::iter(
            interrupt_after.map(|_| Err(Status::unavailable("fixture interrupted owner read"))),
        );
        let trailer = tokio_stream::once(reply.trailer)
            .then(|hold| async move {
                let hold = hold?;
                let _ = hold.sent.send(());
                match timeout(RPC, hold.trailer).await {
                    Ok(Ok(error)) => error,
                    _ => Some(Status::internal("fixture did not release owner trailer")),
                }
            })
            .filter_map(|error| error.map(Err));
        Ok(Response::new(Box::pin(
            frames.chain(interruption).chain(trailer),
        )))
    }
}

struct Pending {
    outcome: JoinHandle<(Vec<u8>, Result<(), Status>)>,
    received: Arc<AtomicUsize>,
}

impl Pending {
    fn waiting(&self) {
        assert!(
            !self.outcome.is_finished(),
            "router finished before the owner trailer"
        );
        assert_eq!(
            self.received.load(Relaxed),
            0,
            "router emitted unauthenticated bytes"
        );
    }

    async fn verified(self, expected: &[u8]) {
        let (bytes, status) = self.outcome.await.unwrap();
        status.expect("verified range and clean router trailer");
        assert_eq!(bytes, expected);
    }

    async fn failed(self, code: Code) {
        let (bytes, status) = self.outcome.await.unwrap();
        assert!(
            bytes.is_empty(),
            "failed authentication emitted range bytes"
        );
        assert_eq!(status.unwrap_err().code(), code);
    }
}

struct Fixture {
    router: Service,
    peers: JoinSet<()>,
    client: ByteStreamClient<Channel>,
    calls: mpsc::Receiver<Call>,
    name: Arc<str>,
    payload: Bytes,
}

impl Fixture {
    async fn start() -> Self {
        let mut seed = 42u32;
        let payload = Bytes::from(
            (0..SIZE)
                .map(|_| {
                    seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                    (seed >> 24) as u8
                })
                .collect::<Vec<_>>(),
        );
        let name: Arc<str> = format!("blobs/{:x}/{SIZE}", Sha256::digest(&payload)).into();
        let (send, calls) = mpsc::channel(12);
        let mut peers = JoinSet::new();
        let mut ports = [0; 3];
        for (member, port) in ports.iter_mut().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let peer = Peer {
                member,
                identity: format!("{:064x}", member + 1).parse().unwrap(),
                name: name.clone(),
                payload: payload.clone(),
                calls: send.clone(),
            };
            peers.spawn(async move {
                Server::builder()
                    .add_service(CapabilitiesServer::new(peer.clone()))
                    .add_service(ByteStreamServer::new(peer))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .expect("serve pinned range fixture peer");
            });
        }
        let router = spawn_blocking(move || {
            let root = TestRoot::new().unwrap();
            let path = root.store("router").unwrap();
            root.start(root.router(&path, 0, &[ports]), START)
                .expect("start fixture router")
        })
        .await
        .unwrap();
        let channel = Endpoint::from_shared(format!("http://{}", router.ready.address))
            .unwrap()
            .connect_timeout(EVENT)
            .connect()
            .await
            .expect("connect to fixture router");
        Self {
            router,
            peers,
            client: ByteStreamClient::new(channel).max_decoding_message_size(BLOCK + 16),
            calls,
            name,
            payload,
        }
    }

    fn read(&self, range: ClientRange) -> Pending {
        let mut client = self.client.clone();
        let mut request = Request::new(ReadRequest {
            resource_name: self.name.to_string(),
            read_offset: range.offset as i64,
            read_limit: range.limit as i64,
        });
        request.set_timeout(RPC);
        let received = Arc::new(AtomicUsize::new(0));
        let count = received.clone();
        let outcome = tokio::spawn(async move {
            let mut bytes = Vec::with_capacity(range.limit);
            let result = timeout(RPC, async {
                let mut reply = client.read(request).await?.into_inner();
                while let Some(frame) = reply.message().await? {
                    assert!(frame.data.len() <= range.limit - bytes.len());
                    bytes.extend_from_slice(&frame.data);
                    count.store(bytes.len(), Relaxed);
                }
                Ok(())
            })
            .await
            .expect("client range deadline");
            (bytes, result)
        });
        Pending { outcome, received }
    }

    async fn next(&mut self, offset: usize, limit: usize) -> Call {
        let call = timeout(EVENT, self.calls.recv())
            .await
            .expect("expected owner range request")
            .expect("fixture peers exited");
        call.check(offset, limit);
        call
    }

    async fn wait_for_trailer(&mut self, held: &mut HeldTrailer, pending: &Pending) {
        timeout(EVENT, &mut held.delivered)
            .await
            .expect("owner did not finish sending all data")
            .expect("owner did not reach trailer");
        assert!(
            timeout(QUIET, self.calls.recv()).await.is_err(),
            "fallback started before the owner trailer"
        );
        pending.waiting();
    }

    fn no_more_reads(&mut self) {
        assert!(
            matches!(self.calls.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
            "unexpected extra peer range request"
        );
    }

    async fn finish(mut self) {
        self.no_more_reads();
        let exit = self.router.crash(CLEANUP).expect("reap fixture router");
        assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
        timeout(CLEANUP, self.peers.shutdown())
            .await
            .expect("stop scripted peers");
    }
}

#[tokio::test]
async fn uneven_cold_frames_wait_for_clean_eof_and_prove_a_short_tail() {
    let mut fixture = Fixture::start().await;
    let cold = fixture.read(CROSSING);
    let (stats, mut held) = fixture.next(0, 0).await.hold();
    fixture.wait_for_trailer(&mut held, &cold).await;
    stats.check(SIZE, 8);
    held.release(None);
    cold.verified(CROSSING.expected(&fixture.payload)).await;
    fixture.no_more_reads();

    let tail = fixture.read(CLIPPED_TAIL);
    let stats = fixture.next(2 * BLOCK, BLOCK + TAIL).await.serve(false);
    tail.verified(CLIPPED_TAIL.expected(&fixture.payload)).await;
    stats.check(BLOCK + TAIL, 3);

    let short = fixture.read(SHORT_BLOCK);
    let attempt = fixture.next(3 * BLOCK, TAIL).await;
    let first_member = attempt.member;
    let (stats, mut held) = attempt.hold();
    fixture.wait_for_trailer(&mut held, &short).await;
    stats.check(TAIL, 2);
    held.release(Some(Status::not_found("fixture failure after final block")));
    let fallback = fixture.next(3 * BLOCK, TAIL).await;
    assert_ne!(fallback.member, first_member);
    let stats = fallback.serve(false);
    short.verified(SHORT_BLOCK.expected(&fixture.payload)).await;
    stats.check(TAIL, 2);
    fixture.finish().await;
}

#[tokio::test]
async fn late_corruption_and_bad_trailers_do_not_warm_the_next_range() {
    let mut fixture = Fixture::start().await;
    let cold = fixture.read(CROSSING);
    let corrupt = fixture.next(0, 0).await;
    let corrupt_member = corrupt.member;
    let corrupt_stats = corrupt.serve(true);

    let bad_trailer = fixture.next(0, 0).await;
    assert_ne!(bad_trailer.member, corrupt_member);
    let bad_trailer_member = bad_trailer.member;
    let (trailer_stats, mut held) = bad_trailer.hold();
    fixture.wait_for_trailer(&mut held, &cold).await;
    trailer_stats.check(SIZE, 8);
    held.release(Some(Status::not_found(
        "fixture failure after full payload",
    )));

    let absent = fixture.next(0, 0).await;
    assert!(![corrupt_member, bad_trailer_member].contains(&absent.member));
    let absent_stats = absent.miss();
    cold.failed(Code::DataLoss).await;
    corrupt_stats.check(SIZE, 8);
    absent_stats.check(0, 0);
    fixture.no_more_reads();

    // Use a different downstream window. Both the miss and its successful
    // fallback must still use the cold whole-object request.
    let retry = fixture.read(CLIPPED_TAIL);
    let missed = fixture.next(0, 0).await;
    let missed_member = missed.member;
    let missed_stats = missed.miss();
    let fallback = fixture.next(0, 0).await;
    assert_ne!(fallback.member, missed_member);
    let retry_stats = fallback.serve(false);
    retry
        .verified(CLIPPED_TAIL.expected(&fixture.payload))
        .await;
    missed_stats.check(0, 0);
    retry_stats.check(SIZE, 8);
    fixture.no_more_reads();

    let warm = fixture.read(CROSSING);
    let warm_stats = fixture.next(0, 2 * BLOCK).await.serve(false);
    warm.verified(CROSSING.expected(&fixture.payload)).await;
    warm_stats.check(2 * BLOCK, 4);
    fixture.finish().await;
}

#[tokio::test]
async fn interrupted_replica_read_falls_back_without_exposing_a_prefix() {
    let mut fixture = Fixture::start().await;
    let pending = fixture.read(CROSSING);

    let first = fixture.next(0, 0).await;
    let first_member = first.member;
    let first_stats = first.interrupt(INTERRUPTED_PREFIX);
    let fallback = fixture.next(0, 0).await;
    assert_ne!(fallback.member, first_member);
    let (fallback_stats, mut held) = fallback.hold();
    timeout(EVENT, &mut held.delivered)
        .await
        .expect("fallback did not reach its held completion")
        .expect("fallback dropped its completion gate");

    // The fallback call is observed before the client RPC can complete. No
    // prefix from the failed owner is eligible for downstream publication.
    pending.waiting();
    held.release(None);
    pending.verified(CROSSING.expected(&fixture.payload)).await;
    first_stats.check(INTERRUPTED_PREFIX, 4);
    fallback_stats.check(SIZE, 8);
    fixture.finish().await;
}

#[tokio::test]
async fn interrupted_reads_from_every_replica_expose_no_prefix() {
    let mut fixture = Fixture::start().await;
    let pending = fixture.read(CROSSING);
    let mut members = Vec::new();
    let mut stats = Vec::new();

    for _ in 0..3 {
        let call = fixture.next(0, 0).await;
        assert!(!members.contains(&call.member), "reused an owner attempt");
        members.push(call.member);
        stats.push(call.interrupt(INTERRUPTED_PREFIX));
    }

    pending.failed(Code::Unavailable).await;
    for owner in stats {
        owner.check(INTERRUPTED_PREFIX, 4);
    }
    fixture.finish().await;
}

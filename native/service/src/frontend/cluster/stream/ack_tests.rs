//! Raw ByteStream acknowledgements after a complete pinned owner upload.
use super::{Cluster, Upload, VerifiedUpload, replay_upload, write_channel};
use crate::{
    Cache, Store,
    bytestream::FRAME,
    cas_dir::Dir,
    frontend::{
        Frontend,
        cluster::{Authority, Placement, live::Bridge, rotation},
        owner::Owner,
        spool_lease::SpoolLease,
        upload_bodies::UploadBodies,
    },
    incoming::{REPLICA, member_header},
    wire::google::bytestream::{WriteRequest, WriteResponse},
};
use http_body_util::{BodyExt, Limited, StreamBody};
use hyper::{
    Method, Request, Response,
    body::{Bytes, Frame, Incoming},
    header::{HeaderMap, HeaderValue},
    server::conn::http2,
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::{Message, bytes::Buf};
use sha2::{Digest, Sha256};
use std::{
    convert::Infallible,
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{
            AtomicUsize,
            Ordering::{Relaxed, SeqCst},
        },
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::Semaphore,
    task::{JoinHandle, JoinSet},
    time::{Instant, timeout},
};
use tonic::{Code, body::Body, transport::Endpoint};

const WRITE: &str = "/google.bytestream.ByteStream/Write";
const STATUS: &str = "grpc-status";
const WAIT: Duration = Duration::from_secs(3);
const PIN: [u8; 32] = [0x42; 32];
const LEN: usize = FRAME + 17;

#[derive(Clone, Copy, Debug)]
enum Wire {
    Clean,
    ExtraMessage,
    ConflictingTrailers([&'static str; 2]),
    InitialOnly,
    ConflictingInitial(&'static str, &'static str),
    LateError,
    CleanError,
}

const CASES: [(Wire, Code); 10] = [
    (Wire::Clean, Code::Ok),
    (Wire::ExtraMessage, Code::DataLoss),
    (Wire::ConflictingTrailers(["0", "14"]), Code::DataLoss),
    (Wire::ConflictingTrailers(["14", "0"]), Code::DataLoss),
    (Wire::ConflictingTrailers(["0", "0"]), Code::DataLoss),
    (Wire::InitialOnly, Code::DataLoss),
    (Wire::ConflictingInitial("0", "14"), Code::DataLoss),
    (Wire::ConflictingInitial("14", "0"), Code::DataLoss),
    (Wire::LateError, Code::DataLoss),
    (Wire::CleanError, Code::Unavailable),
];

fn message() -> Frame<Bytes> {
    let payload = WriteResponse {
        committed_size: LEN as i64,
    }
    .encode_to_vec();
    let mut bytes = vec![0];
    bytes.extend(u32::try_from(payload.len()).unwrap().to_be_bytes());
    bytes.extend(payload);
    Frame::data(bytes.into())
}

fn response(wire: Wire) -> Response<Body> {
    let mut reply = Response::builder().header("content-type", "application/grpc");
    if matches!(wire, Wire::CleanError) {
        return reply
            .header(STATUS, "14")
            .header("grpc-message", "fixture-rejected")
            .body(Body::empty())
            .unwrap();
    }

    let mut frames = vec![Ok::<_, Infallible>(message())];
    let mut trailers = HeaderMap::new();
    trailers.insert(STATUS, HeaderValue::from_static("0"));
    match wire {
        Wire::Clean => (),
        Wire::ExtraMessage => frames.push(Ok(message())),
        Wire::ConflictingTrailers([first, second]) => {
            trailers.insert(STATUS, HeaderValue::from_static(first));
            trailers.append(STATUS, HeaderValue::from_static(second));
        }
        Wire::InitialOnly => reply = reply.header(STATUS, "0"),
        Wire::ConflictingInitial(first, last) => {
            reply = reply.header(STATUS, first);
            trailers.insert(STATUS, HeaderValue::from_static(last));
        }
        Wire::LateError => {
            trailers.insert(STATUS, HeaderValue::from_static("14"));
        }
        Wire::CleanError => unreachable!(),
    }
    if !matches!(wire, Wire::InitialOnly) {
        frames.push(Ok(Frame::trailers(trailers)));
    }
    reply
        .body(Body::new(StreamBody::new(tokio_stream::iter(frames))))
        .unwrap()
}

struct Fixture {
    data: Vec<u8>,
    resource: String,
    digest: [u8; 32],
}

impl Fixture {
    fn new() -> Self {
        let data: Vec<_> = (0..LEN).map(|i| ((i * 17 + 3) % 251) as u8).collect();
        let digest = Sha256::digest(&data);
        Self {
            data,
            resource: format!("uploads/ack-fixture/blobs/{digest:x}/{LEN}"),
            digest: digest.into(),
        }
    }

    async fn read_upload(&self, request: Request<Incoming>) {
        assert_eq!(request.method(), Method::POST);
        assert_eq!(request.uri().path(), WRITE);
        let mut pins = request.headers().get_all(REPLICA).iter();
        assert_eq!(pins.next(), Some(&member_header(&PIN)));
        assert!(pins.next().is_none());

        // The owner must see request EOF before acknowledging. Decode the
        // wire messages to check the body independently of either sender.
        let mut payload = Limited::new(request.into_body(), LEN + 1024)
            .collect()
            .await
            .unwrap()
            .to_bytes();
        for (index, chunk) in self.data.chunks(FRAME).enumerate() {
            assert!(payload.remaining() >= 5, "short upload envelope");
            assert_eq!(payload.get_u8(), 0, "compressed upload frame");
            let len = payload.get_u32() as usize;
            assert!(payload.remaining() >= len, "short upload message");
            let frame = WriteRequest::decode(payload.split_to(len)).unwrap();
            assert_eq!(
                frame.resource_name,
                if index == 0 { &self.resource } else { "" }
            );
            assert_eq!(frame.write_offset, (index * FRAME) as i64);
            assert_eq!(frame.data, chunk);
            assert_eq!(frame.finish_write, (index + 1) * FRAME >= LEN);
        }
        assert!(
            !payload.has_remaining(),
            "request had an extra upload frame"
        );
    }
}

#[derive(Default)]
struct Visits {
    calls: AtomicUsize,
    complete: AtomicUsize,
}

struct Peer {
    frontend: Frontend,
    visits: Arc<Visits>,
    server: JoinHandle<()>,
}

impl Peer {
    async fn start(fixture: Arc<Fixture>, wire: Wire) -> Self {
        Self::start_after(fixture, wire, Vec::new()).await
    }

    async fn start_after(fixture: Arc<Fixture>, wire: Wire, prior: Vec<Arc<Visits>>) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let visits = Arc::new(Visits::default());
        let observed = visits.clone();
        let server = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            // Accept a second socket as well so a reconnect cannot hide a retry.
            for _ in 0..2 {
                let (socket, _) = listener.accept().await.unwrap();
                let fixture = fixture.clone();
                let observed = observed.clone();
                let prior = prior.clone();
                connections.spawn(async move {
                    let _ = http2::Builder::new(TokioExecutor::new())
                        .serve_connection(
                            TokioIo::new(socket),
                            service_fn(move |request| {
                                let fixture = fixture.clone();
                                let observed = observed.clone();
                                let prior = prior.clone();
                                async move {
                                    observed.calls.fetch_add(1, Relaxed);
                                    assert!(
                                        prior.iter().all(|peer| peer.complete.load(SeqCst) == 1),
                                        "source dispatched before the destination triple finished"
                                    );
                                    fixture.read_upload(request).await;
                                    observed.complete.fetch_add(1, SeqCst);
                                    // Real Write replies do not echo the replica pin.
                                    Ok::<_, Infallible>(response(wire))
                                }
                            }),
                        )
                        .await;
                });
            }
            while connections.join_next().await.is_some() {}
        });
        let endpoint = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_timeout(WAIT);
        let mut frontend = Frontend::new(Owner::new(endpoint, addr.port()), false);
        frontend.replica = Some(member_header(&PIN));
        frontend.transfers = Arc::new(Semaphore::new(1));
        frontend.upload_bodies = Arc::new(UploadBodies::new(1));
        Self {
            frontend,
            visits,
            server,
        }
    }

    async fn check(&self) {
        assert_eq!(self.visits.calls.load(Relaxed), 1, "owner RPC count");
        assert_eq!(
            self.visits.complete.load(Relaxed),
            1,
            "owner did not verify the full upload"
        );
        // Await release instead of racing the HTTP/2 body destructor.
        let transfer = timeout(WAIT, self.frontend.transfers.acquire())
            .await
            .expect("transfer credit leaked")
            .unwrap();
        drop(transfer);
        assert_eq!(self.frontend.transfers.available_permits(), 1);
        timeout(WAIT, self.frontend.upload_bodies.wait_for_available(1))
            .await
            .expect("outbound body credit leaked");
        assert_eq!(self.frontend.upload_bodies.available_permits(), 1);
        assert_eq!(
            self.visits.calls.load(Relaxed),
            1,
            "unexpected repeat upload"
        );
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.server.abort();
    }
}

#[derive(Clone, Copy)]
enum Sender {
    Buffered,
    Replay,
}

async fn exercise(sender: Sender) {
    let fixture = Arc::new(Fixture::new());
    let dir = Dir::new();
    let lease = SpoolLease::open(&dir.0, 1, LEN as u64).unwrap();
    let mut mismatches = Vec::new();
    for (wire, expected) in CASES {
        let peer = Peer::start(fixture.clone(), wire).await;
        let slot = peer.frontend.upload_slot().unwrap();
        let channel = peer.frontend.dispatch(slot).unwrap();
        let permit = peer.frontend.transfers.clone().try_acquire_owned().unwrap();
        let deadline = Instant::now() + WAIT;
        let reply = match sender {
            Sender::Buffered => {
                let upload = Arc::new(Upload {
                    bytes: fixture.data.clone(),
                    _transfer: permit,
                });
                write_channel(channel, fixture.resource.clone(), &upload, deadline).await
            }
            Sender::Replay => {
                let spool = lease
                    .create(LEN as u64)
                    .unwrap()
                    .append(0, &fixture.data)
                    .unwrap()
                    .seal(fixture.digest)
                    .unwrap();
                replay_upload::send(
                    channel,
                    &fixture.resource,
                    spool,
                    Arc::new(permit),
                    deadline,
                )
                .await
            }
        };
        peer.check().await;
        if matches!(sender, Sender::Replay) {
            drop(
                lease
                    .create(LEN as u64)
                    .expect("sealed replay credit leaked"),
            );
        }
        let code = reply
            .as_ref()
            .map_or_else(|status| status.code(), |()| Code::Ok);
        if code != expected {
            mismatches.push(format!("{wire:?}: expected {expected:?}, got {reply:?}"));
        }
        if matches!(wire, Wire::CleanError) {
            assert_eq!(reply.unwrap_err().message(), "fixture-rejected");
        }
    }
    assert!(
        mismatches.is_empty(),
        "invalid Write completion results:\n{}",
        mismatches.join("\n")
    );
}

#[tokio::test]
async fn buffered_write_requires_unambiguous_owner_completion() {
    exercise(Sender::Buffered).await;
}

#[tokio::test]
async fn sealed_replay_requires_unambiguous_owner_completion() {
    exercise(Sender::Replay).await;
}

#[tokio::test]
async fn sealed_live_upload_stages_before_source_and_fails_closed_on_bad_target() {
    let base = Placement::initial(1).unwrap();
    let next = Arc::new(base.append(1).unwrap());
    let base = Arc::new(base);
    let mut fixture = Fixture::new();
    for variant in 0..=u8::MAX {
        fixture.data[0] = variant;
        let digest = Sha256::digest(&fixture.data);
        fixture.resource = format!("uploads/ack-fixture/blobs/{digest:x}/{LEN}");
        fixture.digest = digest.into();
        if next.route(&fixture.digest) == 1 {
            break;
        }
    }
    assert_eq!(base.route(&fixture.digest), 0);
    assert_eq!(next.route(&fixture.digest), 1);
    let fixture = Arc::new(fixture);
    let scratch = Dir::new();
    let dir = Dir::new();
    let lease = SpoolLease::open(&scratch.0, 1, LEN as u64).unwrap();
    let actions = Authority::Local(Cache::new(Store::open(&dir.0, 4096, 8, 16).unwrap()));

    for wire in [Wire::Clean, Wire::LateError] {
        let destination = [
            Peer::start(fixture.clone(), Wire::Clean).await,
            Peer::start(fixture.clone(), Wire::Clean).await,
            Peer::start(fixture.clone(), wire).await,
        ];
        let prior: Vec<_> = destination.iter().map(|peer| peer.visits.clone()).collect();
        let source = [
            Peer::start_after(fixture.clone(), Wire::Clean, prior.clone()).await,
            Peer::start_after(fixture.clone(), Wire::Clean, prior.clone()).await,
            Peer::start_after(fixture.clone(), Wire::Clean, prior).await,
        ];
        let mut current = Cluster {
            staging: None,
            ledger_generation: None,
            spool: Some(lease.clone()),
            shards: Arc::new(vec![source.each_ref().map(|peer| peer.frontend.clone())]),
            actions: actions.clone(),
            debt: None,
            tolerate_one: false,
            early_fallback: false,
            local_verify: false,
            ram: None,
            proofs: Arc::default(),
            waves: None,
            rotation: Arc::new(rotation::Rotation::new(1)),
            placement: base.clone(),
            metrics: None,
        };
        current.staging = Some(Bridge::new(Cluster {
            shards: Arc::new(vec![
                current.shards[0].clone(),
                destination.each_ref().map(|peer| peer.frontend.clone()),
            ]),
            rotation: Arc::new(rotation::Rotation::new(2)),
            placement: next.clone(),
            ..current.clone()
        }));
        let transfer = source[0].frontend.transfers.clone();
        let upload = || VerifiedUpload::Sealed {
            spool: lease
                .create(LEN as u64)
                .unwrap()
                .append(0, &fixture.data)
                .unwrap()
                .seal(fixture.digest)
                .unwrap(),
            transfer: Arc::new(transfer.clone().try_acquire_owned().unwrap()),
        };
        let write = |route: Cluster| {
            let payload = upload();
            let fixture = fixture.clone();
            async move {
                timeout(
                    WAIT,
                    route.write_verified(fixture.digest, &fixture.resource, payload),
                )
                .await
                .expect("sealed bridge deadline")
            }
        };
        let result = write(current.clone()).await;
        for peer in &destination {
            peer.check().await;
        }
        if matches!(wire, Wire::LateError) {
            assert_eq!(result.unwrap_err().code(), Code::DataLoss);
            assert!(
                source
                    .iter()
                    .all(|peer| peer.visits.calls.load(Relaxed) == 0)
            );
            // Once an independent coordinator aborts, a fresh request on
            // the original route can use the same caller and spool budget.
            current.staging = None;
            assert_eq!(
                write(current).await.unwrap().into_inner().committed_size,
                LEN as i64
            );
        } else {
            assert_eq!(result.unwrap().into_inner().committed_size, LEN as i64);
        }
        for peer in &source {
            peer.check().await;
        }
        assert_eq!(transfer.available_permits(), 1);
        assert!(lease.reserve(LEN as u64).is_ok());
    }
}

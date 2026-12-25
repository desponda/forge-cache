#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

//! Four independent HTTP/2 clients, a real owner and a terminal-status gate.
#[allow(dead_code)]
#[path = "../examples/ram-load/local.rs"]
mod local;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use forge_service::store::Store;
use http_body_util::{BodyStream, StreamBody};
use local::{FrontendReads, Server, TrialDir, owner_reads};
use sha2::{Digest, Sha256};
use std::{
    convert::Infallible,
    net::{Ipv4Addr, SocketAddrV4},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::{AbortHandle, JoinHandle, JoinSet},
    time::{sleep, timeout},
};
use tokio_stream::{StreamExt, wrappers::TcpListenerStream};
use tonic::{
    Code, Request, Status,
    body::Body,
    codegen::http::{self, HeaderValue},
    transport::{Channel, Endpoint, Server as GrpcServer},
};
use tower::{ServiceExt, service_fn};
use wire::google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const EVENT: Duration = Duration::from_secs(5);
const CALL: Duration = Duration::from_secs(10);
const READERS: usize = 4;
const SIZE: usize = (128 << 10) + 17;
const MAX_BYTES: u64 = 8 << 20;
const MAX_OBJECTS: u64 = 64;
const MAX_PARTS: u64 = 256;
const READ_PATH: &str = "/google.bytestream.ByteStream/Read";

#[derive(Clone, Copy)]
enum End {
    Verified,
    DataLoss,
}

struct Hold {
    reached_trailers: oneshot::Receiver<()>,
    release: oneshot::Sender<End>,
}

impl Hold {
    async fn arrived(&mut self) {
        timeout(EVENT, &mut self.reached_trailers)
            .await
            .expect("owner must reach gRPC trailers")
            .expect("owner reply ended without reaching the gate");
    }

    fn finish(self, end: End) {
        assert!(self.release.send(end).is_ok(), "live read lost its gate");
    }

    async fn cancelled(mut self) {
        timeout(EVENT, self.release.closed())
            .await
            .expect("frontend restart must drop the old owner response");
    }
}

struct Relay {
    address: SocketAddrV4,
    calls: mpsc::Receiver<Hold>,
    task: JoinHandle<()>,
}

impl Relay {
    async fn start(owner: SocketAddrV4) -> Self {
        let endpoint = Endpoint::from_shared(format!("http://{owner}"))
            .unwrap()
            .connect_timeout(EVENT);
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let std::net::SocketAddr::V4(address) = listener.local_addr().unwrap() else {
            unreachable!()
        };
        let (send, calls) = mpsc::channel(READERS + 1);
        let proxy = service_fn(move |request: http::Request<Body>| {
            let endpoint = endpoint.clone();
            let send = send.clone();
            async move {
                if request.uri().path() != READ_PATH {
                    return Ok::<_, Infallible>(
                        Status::unimplemented("unexpected fixture method").into_http(),
                    );
                }
                let response = match endpoint.connect_lazy().oneshot(request).await {
                    Ok(reply) => reply,
                    Err(error) => return Ok(Status::unavailable(error.to_string()).into_http()),
                };
                let (arrived, reached_trailers) = oneshot::channel();
                let (release, end) = oneshot::channel();
                if send
                    .try_send(Hold {
                        reached_trailers,
                        release,
                    })
                    .is_err()
                {
                    return Ok(Status::resource_exhausted("fixture relay queue full").into_http());
                }
                let mut gate = Some((arrived, end));
                Ok(response.map(|body| {
                    let frames = BodyStream::new(body).then(move |frame| {
                        let hold = if frame.as_ref().is_ok_and(http_frame_is_trailers) {
                            gate.take()
                        } else {
                            None
                        };
                        async move {
                            let frame = frame?;
                            let Some((arrived, end)) = hold else {
                                return Ok(frame);
                            };
                            let mut trailers = frame.into_trailers().expect("owner gRPC trailers");
                            assert_eq!(trailers["grpc-status"], "0");
                            let _ = arrived.send(());
                            match timeout(CALL, end).await {
                                Ok(Ok(End::Verified)) => {}
                                Ok(Ok(End::DataLoss)) => {
                                    trailers.insert("grpc-status", HeaderValue::from_static("15"));
                                }
                                _ => return Err(Status::cancelled("fixture closed reply gate")),
                            }
                            Ok::<_, Status>(hyper::body::Frame::trailers(trailers))
                        }
                    });
                    Body::new(StreamBody::new(frames))
                }))
            }
        });
        let task = tokio::spawn(async move {
            GrpcServer::builder()
                .concurrency_limit_per_connection(READERS + 1)
                .serve_with_incoming(proxy, TcpListenerStream::new(listener))
                .await
                .expect("serve the owner relay");
        });
        Self {
            address,
            calls,
            task,
        }
    }

    async fn held(&mut self) -> Hold {
        let mut gate = timeout(EVENT, self.calls.recv())
            .await
            .expect("frontend must dispatch a backend read")
            .expect("relay calls channel");
        gate.arrived().await;
        gate
    }

    fn no_pending_call(&mut self) {
        assert!(matches!(
            self.calls.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
}

fn http_frame_is_trailers(frame: &hyper::body::Frame<prost::bytes::Bytes>) -> bool {
    frame.is_trailers()
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Frontend {
    process: Server,
    address: SocketAddrV4,
    metrics: SocketAddrV4,
}

impl Frontend {
    async fn start(root: &Arc<TrialDir>, backend: SocketAddrV4, port: u16, enabled: bool) -> Self {
        let mut command = Server::command(binary(), &root.0);
        command
            .env("FORGE_FRONTEND_RAM_BYTES", SIZE.to_string())
            .env(
                "FORGE_FRONTEND_RAM_COALESCE",
                if enabled { "1" } else { "0" },
            )
            .env("FORGE_FRONTEND_METRICS_PORT", "0")
            .arg("frontend")
            .arg(backend.port().to_string())
            .arg(port.to_string());
        let (process, address, metrics) = Server::start(command, root, Some(" metrics="))
            .await
            .unwrap();
        if port != 0 {
            assert_eq!(address.port(), port);
        }
        Self {
            process,
            address,
            metrics: metrics.unwrap(),
        }
    }

    async fn observe(&self, misses: u64, joins: u64, fills: u64, failures: u64) {
        timeout(EVENT, async {
            loop {
                let stats = FrontendReads::scrape(self.metrics).await.unwrap();
                assert_eq!(stats.hits, 0);
                assert!(stats.misses <= misses && stats.joins <= joins);
                assert!(stats.fills <= fills && stats.failures <= failures);
                if (stats.misses, stats.joins, stats.fills, stats.failures)
                    == (misses, joins, fills, failures)
                {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("independent frontend clients did not reach the expected admission state");
    }

    async fn close(mut self) {
        self.process
            .running()
            .expect("frontend stayed alive until stop");
        self.process
            .stop()
            .await
            .expect("kill and reap the frontend");
    }
}

fn binary() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_forge-service"))
}

struct Blob {
    bytes: Vec<u8>,
    resource: String,
}

impl Blob {
    fn new() -> Self {
        let mut state = 0x04cf_ba62u32;
        let bytes: Vec<_> = (0..SIZE)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                (state >> 24) as u8
            })
            .collect();
        let digest = Sha256::digest(&bytes);
        let resource = format!("blobs/{digest:x}/{SIZE}");
        Self { bytes, resource }
    }
}

async fn start_owner(root: &Arc<TrialDir>, blob: &Blob) -> (Server, SocketAddrV4, SocketAddrV4) {
    let path = root.0.join("owner");
    std::fs::create_dir(&path).unwrap();
    let mut store = Store::open(&path, MAX_BYTES, MAX_OBJECTS, MAX_PARTS).unwrap();
    store
        .put(Sha256::digest(&blob.bytes).into(), &blob.bytes)
        .unwrap();
    store.ensure_member_id().unwrap();
    drop(store);
    let mut command = Server::command(binary(), &root.0);
    command
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_MAX_BYTES", MAX_BYTES.to_string())
        .env("FORGE_MAX_OBJECTS", MAX_OBJECTS.to_string())
        .env("FORGE_MAX_PARTS", MAX_PARTS.to_string())
        .arg(&path)
        .arg("0");
    let (owner, address, metrics) = Server::start(command, root, Some(" inventory="))
        .await
        .unwrap();
    (owner, address, metrics.unwrap())
}

async fn connect(address: SocketAddrV4) -> Channel {
    Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(EVENT)
        .connect()
        .await
        .expect("independent frontend connection")
}

async fn verify(channel: Channel, blob: &Blob, limit: usize) -> std::result::Result<(), Status> {
    let mut request = Request::new(ReadRequest {
        resource_name: blob.resource.clone(),
        read_limit: limit as i64,
        ..Default::default()
    });
    request.set_timeout(CALL);
    let mut reply = ByteStreamClient::new(channel)
        .read(request)
        .await?
        .into_inner();
    let expected = if limit == 0 {
        &blob.bytes[..]
    } else {
        &blob.bytes[..limit]
    };
    let mut remaining = expected;
    loop {
        match reply.message().await {
            Ok(Some(frame)) => {
                assert!(!frame.data.is_empty());
                remaining = remaining
                    .strip_prefix(frame.data.as_ref())
                    .expect("incorrect frontend bytes");
            }
            Ok(None) => {
                assert!(remaining.is_empty(), "short successful frontend read");
                return Ok(());
            }
            Err(error) => {
                assert_eq!(remaining.len(), expected.len(), "failed fill exposed bytes");
                return Err(error);
            }
        }
    }
}

type Reads = JoinSet<std::result::Result<(), Status>>;

async fn read(
    frontend: &Frontend,
    blob: &Arc<Blob>,
    tasks: &mut Reads,
    limit: usize,
) -> AbortHandle {
    let channel = connect(frontend.address).await;
    let blob = Arc::clone(blob);
    tasks.spawn(async move { verify(channel, &blob, limit).await })
}

async fn drain(tasks: &mut Reads, error: Option<Code>, expected: usize) {
    assert_eq!(tasks.len(), expected);
    timeout(EVENT, async {
        while let Some(result) = tasks.join_next().await {
            let result = result.expect("reader task");
            match error {
                Some(code) => assert_eq!(result.expect_err("read must fail").code(), code),
                None => result.expect("exact bytes and successful EOF"),
            }
        }
    })
    .await
    .expect("drain independent readers");
}

async fn count(metrics: SocketAddrV4) -> u64 {
    // The owner may share a storage load. Count both origin and joined
    // participants to measure actual backend RPCs independently of that.
    owner_reads(metrics).await.unwrap().into_iter().sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn four_independent_clients_share_fills_through_cancellation_and_frontend_restart() {
    timeout(Duration::from_secs(45), exercise())
        .await
        .expect("bounded RAM fault fixture");
}

async fn exercise() {
    let root = Arc::new(TrialDir::new().unwrap());
    let blob = Arc::new(Blob::new());
    let (owner, address, owner_metrics) = start_owner(&root, &blob).await;
    let mut relay = Relay::start(address).await;

    let control = Frontend::start(&root, relay.address, 0, false).await;
    let port = control.address.port();
    let mut readers = Reads::new();
    for _ in 0..READERS {
        read(&control, &blob, &mut readers, 0).await;
    }
    let mut controls = Vec::new();
    for _ in 0..READERS {
        controls.push(relay.held().await);
    }
    control.observe(4, 0, 0, 0).await;
    assert_eq!(count(owner_metrics).await, 4);
    for gate in controls {
        gate.finish(End::Verified);
    }
    drain(&mut readers, None, 4).await;
    control.close().await;

    let coalesced = Frontend::start(&root, relay.address, port, true).await;
    let initiating = read(&coalesced, &blob, &mut readers, 0).await;
    let gate = relay.held().await;
    for _ in 1..READERS {
        read(&coalesced, &blob, &mut readers, 0).await;
    }
    coalesced.observe(4, 3, 0, 0).await;
    assert_eq!(count(owner_metrics).await, 5);
    relay.no_pending_call();

    initiating.abort();
    let cancelled = timeout(EVENT, readers.join_next()).await.unwrap().unwrap();
    assert!(
        cancelled
            .expect_err("initiator must be cancelled")
            .is_cancelled()
    );
    // A separate partial read must take the released permit while the other
    // three still wait on the original trailer gate.
    let mut partial = Reads::new();
    read(&coalesced, &blob, &mut partial, 7).await;
    relay.held().await.finish(End::Verified);
    drain(&mut partial, None, 1).await;
    assert_eq!(count(owner_metrics).await, 6);

    gate.finish(End::DataLoss);
    drain(&mut readers, Some(Code::DataLoss), 3).await;
    coalesced.observe(5, 3, 0, 1).await;
    assert_eq!(count(owner_metrics).await, 6);

    // Errors expire. A new cold wave must open exactly one new owner call.
    for _ in 0..READERS {
        read(&coalesced, &blob, &mut readers, 0).await;
    }
    let interrupted = relay.held().await;
    coalesced.observe(9, 6, 0, 1).await;
    assert_eq!(count(owner_metrics).await, 7);
    coalesced.close().await;
    interrupted.cancelled().await;
    timeout(EVENT, async {
        for _ in 0..READERS {
            readers
                .join_next()
                .await
                .unwrap()
                .unwrap()
                .expect_err("crashed frontend must not acknowledge");
        }
    })
    .await
    .expect("all disconnected clients finish");

    let restarted = Frontend::start(&root, relay.address, port, true).await;
    for _ in 0..READERS {
        read(&restarted, &blob, &mut readers, 0).await;
    }
    let fresh = relay.held().await;
    restarted.observe(4, 3, 0, 0).await;
    assert_eq!(count(owner_metrics).await, 8);
    fresh.finish(End::Verified);
    drain(&mut readers, None, 4).await;

    for _ in 0..READERS {
        read(&restarted, &blob, &mut readers, 0).await;
    }
    drain(&mut readers, None, 4).await;
    assert_eq!(count(owner_metrics).await, 8);
    let stats = FrontendReads::scrape(restarted.metrics).await.unwrap();
    assert_eq!((stats.hits, stats.misses, stats.joins), (4, 4, 3));
    assert_eq!((stats.fills, stats.failures), (1, 0));
    relay.no_pending_call();
    restarted.close().await;
    owner.stop().await.unwrap();
}

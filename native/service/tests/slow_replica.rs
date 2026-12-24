#![cfg(target_os = "linux")]
//! Fault the router's upstream ByteStream at controlled frame boundaries.

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Upstream protobuf comments.
mod wire {
    tonic::include_proto!("api");
}

// The generated REAPI bindings refer to the production codec by name.
// These trusted fixture endpoints only need the default protobuf codec.
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use cas_dir::Dir;
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{BufRead, BufReader, Read},
    net::{Ipv4Addr, SocketAddr},
    os::unix::fs::PermissionsExt,
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    thread,
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::{Instant, timeout},
};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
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
const DATA: &[u8] = b"abcdefgh";
const RANGE: &[u8] = b"bcde";
const RPC_LIMIT: Duration = Duration::from_secs(8);
const EVENT_LIMIT: Duration = Duration::from_millis(1500);
const STARTUP_LIMIT: Duration = Duration::from_secs(10);

fn resource_name() -> String {
    format!("blobs/{:x}/{}", Sha256::digest(DATA), DATA.len())
}

struct Call {
    replica: usize,
    opened: Instant,
    frames: mpsc::Sender<Result<ReadResponse, Status>>,
}

impl Call {
    fn finish(self, payload: &'static [u8]) {
        self.frames
            .try_send(Ok(ReadResponse {
                data: Bytes::from_static(payload),
            }))
            .expect("reply to live replica read");
    }

    fn miss(self) {
        self.frames
            .try_send(Err(Status::not_found("scripted miss")))
            .expect("reply to live replica read");
    }

    async fn cancelled(&self) {
        timeout(EVENT_LIMIT, self.frames.closed())
            .await
            .expect("router kept the replica stream open");
    }
}

#[derive(Clone)]
struct Replica {
    index: usize,
    identity: MetadataValue<Ascii>,
    initial: Option<Bytes>,
    calls: mpsc::Sender<Call>,
}

#[tonic::async_trait]
impl Capabilities for Replica {
    async fn get_capabilities(
        &self,
        _request: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        let mut response = Response::new(ServerCapabilities::default());
        response.metadata_mut().insert(PIN, self.identity.clone());
        Ok(response)
    }
}

#[tonic::async_trait]
impl ByteStream for Replica {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        if request.metadata().get(PIN) != Some(&self.identity) {
            return Err(Status::unavailable("wrong fixture replica pin"));
        }
        let request = request.into_inner();
        if request.resource_name != resource_name()
            || request.read_offset != 0
            || request.read_limit != 0
        {
            return Err(Status::invalid_argument("expected full replica read"));
        }
        let (frames, body) = mpsc::channel(2);
        if let Some(data) = &self.initial {
            frames
                .try_send(Ok(ReadResponse { data: data.clone() }))
                .expect("first fixture frame");
        }
        self.calls
            .try_send(Call {
                replica: self.index,
                opened: Instant::now(),
                frames,
            })
            .map_err(|_| Status::resource_exhausted("fixture call limit"))?;
        Ok(Response::new(Box::pin(ReceiverStream::new(body))))
    }
}

struct Router(Child);

impl Router {
    async fn start(dir: &Dir, addresses: &[SocketAddr]) -> (Self, ByteStreamClient<Channel>) {
        fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o700)).unwrap();
        let triple = addresses
            .iter()
            .map(|address| address.port().to_string())
            .collect::<Vec<_>>()
            .join(",");
        let child = Command::new(env!("CARGO_BIN_EXE_forge-service"))
            .env_clear()
            .env("FORGE_CLUSTER_READ_FALLBACK", "1")
            .arg("cluster")
            .arg(&dir.0)
            .args(["0", &triple])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .expect("start router");
        let mut router = Self(child);
        let stdout = router.0.stdout.take().unwrap();
        let (send, line) = oneshot::channel();
        thread::spawn(move || {
            let mut line = Vec::new();
            let result = BufReader::new(stdout.take(128)).read_until(b'\n', &mut line);
            let _ = send.send(result.map(|_| line));
        });
        let line = timeout(STARTUP_LIMIT, line)
            .await
            .expect("router did not announce its listener")
            .unwrap()
            .unwrap();
        let address: SocketAddr = std::str::from_utf8(line.strip_suffix(b"\n").unwrap())
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(address.ip(), Ipv4Addr::LOCALHOST);
        assert_ne!(address.port(), 0);
        let channel = Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_timeout(EVENT_LIMIT)
            .connect()
            .await
            .expect("connect to router");
        (router, ByteStreamClient::new(channel))
    }
}

impl Drop for Router {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let end = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            match self.0.try_wait() {
                Ok(None) if std::time::Instant::now() < end => {
                    thread::sleep(Duration::from_millis(10));
                }
                Ok(Some(_)) => return,
                _ if thread::panicking() => return,
                result => panic!("router cleanup failed: {result:?}"),
            }
        }
    }
}

struct Fixture {
    _router: Router,
    _servers: JoinSet<()>,
    _directory: Dir,
    client: ByteStreamClient<Channel>,
    calls: mpsc::Receiver<Call>,
    downstream_bytes: Arc<AtomicUsize>,
}

impl Fixture {
    async fn start(primary_prefix: Option<Bytes>) -> Self {
        let (events, calls) = mpsc::channel(24);
        let mut servers = JoinSet::new();
        let mut addresses = Vec::new();
        for index in 0..3 {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            addresses.push(listener.local_addr().unwrap());
            let replica = Replica {
                index,
                identity: format!("{:064x}", index + 1).parse().unwrap(),
                initial: if index == 0 {
                    primary_prefix.clone()
                } else {
                    None
                },
                calls: events.clone(),
            };
            servers.spawn(async move {
                Server::builder()
                    .add_service(CapabilitiesServer::new(replica.clone()))
                    .add_service(ByteStreamServer::new(replica))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .expect("serve scripted replica");
            });
        }
        drop(events);
        let directory = Dir::new();
        let (router, client) = Router::start(&directory, &addresses).await;
        Self {
            _router: router,
            _servers: servers,
            _directory: directory,
            client,
            calls,
            downstream_bytes: Arc::new(AtomicUsize::new(0)),
        }
    }

    async fn next_call(&mut self, limit: Duration) -> Call {
        timeout(limit, self.calls.recv())
            .await
            .expect("expected a replica attempt")
            .expect("replica servers exited")
    }

    fn start_read(&self, reads: &mut JoinSet<Result<Vec<u8>, Status>>) {
        let mut client = self.client.clone();
        let bytes_sent = self.downstream_bytes.clone();
        reads.spawn(async move {
            let mut request = Request::new(ReadRequest {
                resource_name: resource_name(),
                read_offset: 1,
                read_limit: RANGE.len() as i64,
            });
            request.set_timeout(RPC_LIMIT);
            timeout(RPC_LIMIT, async {
                let mut stream = client.read(request).await?.into_inner();
                let mut payload = Vec::new();
                while let Some(frame) = stream.message().await? {
                    bytes_sent.fetch_add(frame.data.len(), Relaxed);
                    assert!(payload.len() + frame.data.len() <= RANGE.len());
                    payload.extend_from_slice(&frame.data);
                }
                Ok(payload)
            })
            .await
            .expect("router read exceeded fixture deadline")
        });
    }
}

async fn result(reads: &mut JoinSet<Result<Vec<u8>, Status>>) -> Result<Vec<u8>, Status> {
    timeout(RPC_LIMIT, reads.join_next())
        .await
        .expect("router read did not complete")
        .expect("missing read task")
        .expect("router read task panicked")
}

#[tokio::test]
async fn silent_first_frame_defers_primary_before_retrying_it_after_two_misses() {
    let mut fixture = Fixture::start(None).await;
    let mut reads = JoinSet::new();
    let dispatched = Instant::now();
    fixture.start_read(&mut reads);
    let primary = fixture.next_call(EVENT_LIMIT).await;
    assert_eq!(primary.replica, 0);
    let second = fixture.next_call(EVENT_LIMIT).await;
    assert_eq!(second.replica, 1);
    assert!(second.opened.duration_since(dispatched) >= Duration::from_millis(150));
    primary.cancelled().await;
    second.miss();
    let third = fixture.next_call(EVENT_LIMIT).await;
    assert_eq!(third.replica, 2);
    third.miss();
    let retry = fixture.next_call(EVENT_LIMIT).await;
    assert_eq!(retry.replica, 0);
    assert_eq!(fixture.downstream_bytes.load(Relaxed), 0);
    retry.finish(DATA);
    assert_eq!(result(&mut reads).await.unwrap(), RANGE);
    assert!(fixture.calls.try_recv().is_err());
}

#[tokio::test]
async fn a_prefix_keeps_the_normal_peer_deadline_and_never_leaks_into_the_range() {
    // This prefix is deliberately different from the object the backup serves.
    let mut fixture = Fixture::start(Some(Bytes::from_static(b"xz"))).await;
    let mut reads = JoinSet::new();
    fixture.start_read(&mut reads);
    let primary = fixture.next_call(EVENT_LIMIT).await;
    assert_eq!(primary.replica, 0);
    assert!(
        timeout(Duration::from_millis(650), fixture.calls.recv())
            .await
            .is_err(),
        "fallback fired despite an initial frame"
    );
    assert!(!primary.frames.is_closed());
    assert_eq!(fixture.downstream_bytes.load(Relaxed), 0);
    let backup = fixture.next_call(Duration::from_secs(6)).await;
    assert_eq!(backup.replica, 1);
    assert!(backup.opened.duration_since(primary.opened) >= Duration::from_millis(4500));
    assert_eq!(fixture.downstream_bytes.load(Relaxed), 0);
    primary.cancelled().await;
    backup.finish(DATA);
    assert_eq!(result(&mut reads).await.unwrap(), RANGE);
    assert!(fixture.calls.try_recv().is_err());
}

#[tokio::test]
async fn cancellation_closes_upstream_bodies_and_releases_all_four_transfer_slots() {
    let mut fixture = Fixture::start(None).await;
    let mut stalled = JoinSet::new();
    for _ in 0..4 {
        fixture.start_read(&mut stalled);
    }
    let mut calls = Vec::new();
    for _ in 0..8 {
        calls.push(fixture.next_call(EVENT_LIMIT).await);
    }
    let mut queued = JoinSet::new();
    fixture.start_read(&mut queued);
    let error = result(&mut queued).await.unwrap_err();
    assert_eq!(error.code(), Code::ResourceExhausted);
    assert!(
        fixture.calls.try_recv().is_err(),
        "a fifth transfer reached an owner"
    );
    assert_eq!(fixture.downstream_bytes.load(Relaxed), 0);

    stalled.abort_all();
    timeout(EVENT_LIMIT, async {
        while let Some(task) = stalled.join_next().await {
            assert!(task.unwrap_err().is_cancelled());
        }
        for call in &calls {
            call.frames.closed().await;
        }
    })
    .await
    .expect("cancelled reads retained upstream bodies");

    let mut replacement = JoinSet::new();
    for _ in 0..4 {
        fixture.start_read(&mut replacement);
    }
    let mut admitted = Vec::new();
    for _ in 0..4 {
        admitted.push(fixture.next_call(EVENT_LIMIT).await);
    }
    for call in admitted {
        call.finish(DATA);
    }
    for _ in 0..4 {
        assert_eq!(result(&mut replacement).await.unwrap(), RANGE);
    }
    assert_eq!(fixture.downstream_bytes.load(Relaxed), 4 * RANGE.len());
}

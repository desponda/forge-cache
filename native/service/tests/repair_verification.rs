//! Run on Linux with cargo test --locked --offline --test repair_verification.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use forge_service::store::Store;
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, copy_bidirectional},
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch},
    task::{JoinHandle, JoinSet, spawn_blocking},
    time::{sleep, timeout},
};
use tokio_stream::{Stream, wrappers::TcpListenerStream};
use tonic::{
    Request, Response, Status, Streaming,
    metadata::{Ascii, MetadataValue},
    transport::Server,
};
use wire::{
    build::bazel::remote::execution::v2::{
        GetCapabilitiesRequest, ServerCapabilities,
        capabilities_server::{Capabilities, CapabilitiesServer},
    },
    forge::migration::v1::{
        Entry,
        content_verifier_server::{ContentVerifier, ContentVerifierServer},
    },
    google::bytestream::{
        ReadRequest, ReadResponse, WriteRequest, WriteResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};

const DATA: &[u8] = b"freshly verified immutable recovery bytes on three bounded loopback owners";
const PIN: &str = "x-forge-static-replica-v1";
const TIME: Duration = Duration::from_secs(12);
const STOP: Duration = Duration::from_secs(4);
const OWNER_CAP: u64 = 16 << 20;
const OWNER_CONNECTIONS: usize = 4;

fn key() -> [u8; 32] {
    Sha256::digest(DATA).into()
}

fn resource() -> String {
    format!("blobs/{:x}/{}", Sha256::digest(DATA), DATA.len())
}

fn open(dir: &Path) -> Store {
    Store::open(dir, OWNER_CAP, 1024, 4096).unwrap()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Call {
    Read(usize),
    SourceEof,
    Verify(usize, bool),
    Write,
}

#[derive(Clone)]
struct Peer {
    member: usize,
    dir: PathBuf,
    identity: MetadataValue<Ascii>,
    wrote: Arc<AtomicBool>,
    events: mpsc::Sender<Call>,
}

impl Peer {
    fn check<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let mut pins = request.metadata().get_all(PIN).iter();
        if pins.next() != Some(&self.identity) || pins.next().is_some() {
            return Err(Status::failed_precondition("missing fixture owner pin"));
        }
        Ok(())
    }

    fn event(&self, call: Call) -> Result<(), Status> {
        self.events
            .try_send(call)
            .map_err(|_| Status::internal("fixture ledger full or closed"))
    }
}

#[tonic::async_trait]
impl Capabilities for Peer {
    async fn get_capabilities(
        &self,
        _: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        let mut reply = Response::new(ServerCapabilities::default());
        reply.metadata_mut().insert(PIN, self.identity.clone());
        Ok(reply)
    }
}

#[tonic::async_trait]
impl ContentVerifier for Peer {
    async fn verify(&self, request: Request<Entry>) -> Result<Response<Entry>, Status> {
        self.check(&request)?;
        let entry = request.into_inner();
        assert_eq!(entry.digest, key());
        assert_eq!(entry.size, DATA.len() as u64);
        let wrote = self.wrote.load(Ordering::Acquire);
        self.event(Call::Verify(self.member, wrote))?;
        match (self.member, wrote) {
            (0, _) => Err(Status::unimplemented("source verifier disabled")),
            (2, false) => Err(Status::not_found("empty destination")),
            (2, true) => Err(Status::unavailable(
                "fresh destination verification offline",
            )),
            _ => {
                let mut reply = Response::new(entry);
                reply.metadata_mut().insert(PIN, self.identity.clone());
                Ok(reply)
            }
        }
    }
}

#[tonic::async_trait]
impl ByteStream for Peer {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<Pin<Box<dyn Stream<Item = Result<ReadResponse, Status>> + Send>>>, Status>
    {
        self.check(&request)?;
        let read = request.into_inner();
        assert_eq!(
            (read.resource_name, read.read_offset, read.read_limit),
            (resource(), 0, 0)
        );
        self.event(Call::Read(self.member))?;
        if self.member == 2 && !self.wrote.load(Ordering::Acquire) {
            return Err(Status::not_found("empty destination"));
        }
        let mut parts = DATA.chunks(DATA.len().div_ceil(2));
        let peer = self.clone();
        let mut eof = false;
        // Iterator polling is synchronous for these fixed synthetic frames.
        let stream = tokio_stream::iter(std::iter::from_fn(move || {
            if let Some(part) = parts.next() {
                Some(Ok(ReadResponse {
                    data: Bytes::from_static(part),
                }))
            } else if !std::mem::replace(&mut eof, true) && peer.member == 0 {
                peer.event(Call::SourceEof).err().map(Err)
            } else {
                None
            }
        }));
        Ok(Response::new(Box::pin(stream)))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        self.check(&request)?;
        assert_eq!(self.member, 2, "repair rewrote a healthy replica");
        let mut stream = request.into_inner();
        let mut offset = 0;
        let mut finished = false;
        while let Some(frame) = stream.message().await? {
            assert!(!finished);
            assert_eq!(frame.write_offset, offset as i64);
            if offset == 0 {
                assert_eq!(
                    frame.resource_name,
                    format!("uploads/repair/{}", resource())
                );
            }
            let end = offset + frame.data.len();
            assert!(end <= DATA.len());
            assert_eq!(&frame.data[..], &DATA[offset..end]);
            finished = frame.finish_write;
            offset = end;
        }
        assert!(finished);
        assert_eq!(offset, DATA.len());
        let dir = self.dir.clone();
        spawn_blocking(move || open(&dir).put(key(), DATA))
            .await
            .unwrap()
            .unwrap();
        self.wrote.store(true, Ordering::Release);
        self.event(Call::Write)?;
        Ok(Response::new(WriteResponse {
            committed_size: offset as i64,
        }))
    }
}

// Keep the enrolled endpoint bound while switching from the scripted peer
// to a real owner on a kernel-assigned port. Forward TCP without interpreting
// the gRPC calls, so pins, stream EOF and verifier responses are unchanged.
struct OwnerLink {
    port: u16,
    target: watch::Sender<SocketAddr>,
    task: JoinHandle<()>,
}

impl OwnerLink {
    async fn start(initial: SocketAddr) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (target, route) = watch::channel(initial);
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accept = listener.accept(), if connections.len() < OWNER_CONNECTIONS => {
                        let (mut client, _) = accept.expect("accept fixture owner link");
                        let mut route = route.clone();
                        let destination = *route.borrow_and_update();
                        connections.spawn(async move {
                            let relay = async {
                                if let Ok(Ok(mut owner)) = timeout(STOP, TcpStream::connect(destination)).await {
                                    let _ = copy_bidirectional(&mut client, &mut owner).await;
                                }
                            };
                            tokio::select! {
                                () = relay => {},
                                _ = route.changed() => {},
                            }
                        });
                    }
                    Some(result) = connections.join_next(), if !connections.is_empty() => {
                        result.expect("fixture owner link task");
                    }
                }
            }
        });
        Self { port, target, task }
    }

    fn retarget(&self, address: SocketAddrV4) {
        self.target
            .send(address.into())
            .expect("fixture owner link is live");
    }
}

impl Drop for OwnerLink {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Fixture {
    root: TestRoot,
    actions: PathBuf,
    dirs: [PathBuf; 3],
    ports: [u16; 3],
    identities: [[u8; 32]; 3],
    router: Service,
    scripted: JoinSet<()>,
    links: [OwnerLink; 3],
    events: mpsc::Receiver<Call>,
}

impl Fixture {
    async fn start(verify: bool) -> Self {
        let root = TestRoot::new().unwrap();
        let actions = root.store("actions").unwrap();
        let dirs = std::array::from_fn(|i| root.store(&format!("owner-{i}")).unwrap());
        let identities = std::array::from_fn(|i| {
            let mut store = open(&dirs[i]);
            let id = store.ensure_member_id().unwrap();
            if i != 2 {
                store.put(key(), DATA).unwrap();
            }
            id
        });
        let (send, events) = mpsc::channel(64);
        let mut links = Vec::with_capacity(3);
        let mut scripted = JoinSet::new();
        let wrote = Arc::new(AtomicBool::new(false));
        for (member, store) in dirs.iter().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            links.push(OwnerLink::start(listener.local_addr().unwrap()).await);
            let id = sha2::digest::Output::<Sha256>::from(identities[member]);
            let peer = Peer {
                member,
                dir: store.clone(),
                identity: format!("{id:x}").parse().unwrap(),
                wrote: wrote.clone(),
                events: send.clone(),
            };
            scripted.spawn(async move {
                Server::builder()
                    .add_service(CapabilitiesServer::new(peer.clone()))
                    .add_service(ContentVerifierServer::new(peer.clone()))
                    .add_service(ByteStreamServer::new(peer))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .expect("serve scripted repair owner");
            });
        }
        drop(send);
        let links: [OwnerLink; 3] = links.try_into().ok().expect("three enrolled owner links");
        let ports = links.each_ref().map(|link| link.port);
        let init = root.router(&actions, 0, &[ports]);
        let mut first = tokio::task::block_in_place(|| root.start(init, TIME)).unwrap();
        stop(&mut first);
        open(&actions)
            .queue_repairs(&[(key(), DATA.len() as u64)])
            .unwrap();
        let router = start_router(&root, &actions, ports, verify);
        Self {
            root,
            actions,
            dirs,
            ports,
            identities,
            router,
            scripted,
            links,
            events,
        }
    }

    async fn check_calls(&mut self, expected: &[Call]) {
        timeout(TIME, async {
            for call in expected {
                assert_eq!(self.events.recv().await, Some(*call));
            }
        })
        .await
        .expect("automatic repair call sequence");
    }

    async fn restart_real_owners(&mut self) -> [Service; 3] {
        timeout(STOP, self.scripted.shutdown()).await.unwrap();
        for port in self.ports {
            let error = TcpListener::bind((Ipv4Addr::LOCALHOST, port))
                .await
                .expect_err("enrolled owner address became available during handoff");
            assert_eq!(error.kind(), ErrorKind::AddrInUse);
        }
        std::array::from_fn(|member| {
            let mut command = self.root.owner(&self.dirs[member], 0);
            // The source is deliberately a standard owner with Verify off.
            if member != 0 {
                command.env("FORGE_LOCAL_VERIFY", "1");
            }
            let owner = tokio::task::block_in_place(|| self.root.start(command, TIME)).unwrap();
            self.links[member].retarget(owner.ready.address);
            owner
        })
    }

    fn debt(&self, pending: bool) {
        let expected = pending.then_some((key(), DATA.len() as u64));
        assert_eq!(
            open(&self.actions).pending_repairs(None).unwrap(),
            expected.as_slice()
        );
    }

    fn check_payloads(&self) {
        for (dir, id) in self.dirs.iter().zip(self.identities) {
            let store = open(dir);
            assert_eq!(store.member_id().unwrap(), Some(id));
            assert_eq!(
                store.get(key(), DATA.len() as u64).unwrap().as_deref(),
                Some(DATA)
            );
        }
    }
}

fn start_router(root: &TestRoot, actions: &Path, owners: [u16; 3], verify: bool) -> Service {
    // No consumer pins the fixture authority's RPC port across reopens.
    let mut command = root.router(actions, 0, &[owners]);
    command.env("FORGE_INVENTORY_PORT", "0");
    if verify {
        command.env("FORGE_LOCAL_VERIFY", "1");
    }
    tokio::task::block_in_place(|| root.start(command, TIME)).unwrap()
}

fn stop(service: &mut Service) {
    let exit = tokio::task::block_in_place(|| service.terminate(STOP)).unwrap();
    assert!(exit.status.success(), "{exit:?}");
}

async fn metric(addr: SocketAddrV4, name: &str) -> u64 {
    timeout(Duration::from_secs(2), async {
        let mut socket = TcpStream::connect(addr).await.unwrap();
        socket
            .write_all(
                format!("GET /metrics HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = String::new();
        socket
            .take(16 << 10)
            .read_to_string(&mut response)
            .await
            .unwrap();
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        let prefix = format!("forge_mirror_repair_{name}_total{{group=\"0\"}} ");
        response
            .lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .unwrap()
            .parse()
            .unwrap()
    })
    .await
    .expect("metrics deadline")
}

async fn wait_metric(router: &Service, name: &str) {
    let addr = router.ready.inventory.unwrap();
    timeout(TIME, async {
        while metric(addr, name).await == 0 {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no repair {name}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fresh_repair_holds_debt_until_post_write_verification_and_retries_after_rejoin() {
    let mut fixture = Fixture::start(true).await;
    fixture
        .check_calls(&[
            Call::Read(0),
            Call::SourceEof,
            Call::Verify(1, false),
            Call::Verify(2, false),
            Call::Write,
            Call::Verify(2, true),
        ])
        .await;
    wait_metric(&fixture.router, "failures").await;
    assert_eq!(
        metric(fixture.router.ready.inventory.unwrap(), "completions").await,
        0
    );
    stop(&mut fixture.router);
    fixture.debt(true);
    fixture.check_payloads();

    // Reproduce the bind refusal with a known competitor. Prefer the
    // just-retired address, but a different test may have already taken it.
    let contender = match TcpListener::bind(fixture.router.ready.address).await {
        Ok(listener) => listener,
        Err(error) if error.kind() == ErrorKind::AddrInUse => {
            TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap()
        }
        Err(error) => panic!("reserve occupied-port witness: {error}"),
    };
    let occupied = contender.local_addr().unwrap().port();
    let fixed = fixture
        .root
        .router(&fixture.actions, occupied, &[fixture.ports]);
    let error = tokio::task::block_in_place(|| fixture.root.start(fixed, TIME))
        .err()
        .expect("explicit occupied authority port was accepted");
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error.exit.unwrap();
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    assert!(exit.stderr.contains("kind: AddrInUse"), "{exit:?}");

    let mut owners = fixture.restart_real_owners().await;
    fixture.router = start_router(&fixture.root, &fixture.actions, fixture.ports, true);
    assert_ne!(fixture.router.ready.address.port(), occupied);
    drop(contender);
    wait_metric(&fixture.router, "completions").await;
    assert_eq!(
        metric(fixture.router.ready.inventory.unwrap(), "completions").await,
        1
    );
    stop(&mut fixture.router);
    fixture.debt(false);
    for owner in &mut owners {
        stop(owner);
    }
    fixture.check_payloads();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_repair_reads_existing_and_new_copies_as_streams() {
    let mut fixture = Fixture::start(false).await;
    fixture
        .check_calls(&[
            Call::Read(0),
            Call::SourceEof,
            Call::Read(1),
            Call::Read(2),
            Call::Write,
            Call::Read(2),
        ])
        .await;
    wait_metric(&fixture.router, "completions").await;
    stop(&mut fixture.router);
    fixture.debt(false);
    fixture.check_payloads();
    assert!(matches!(
        fixture.events.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    timeout(STOP, fixture.scripted.shutdown()).await.unwrap();
}

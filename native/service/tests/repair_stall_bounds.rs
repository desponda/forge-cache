#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

//! Hold real authority repairs at instrumented, identity-pinned loopback peers.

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
use sha2::{Digest as _, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::{Ipv4Addr, SocketAddrV4},
    os::{linux::net::SocketAddrExt, unix::fs::MetadataExt},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream, UnixStream},
    sync::{mpsc, oneshot},
    task::{JoinSet, spawn_blocking},
    time::{sleep, timeout},
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Request, Response, Status, Streaming,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint, Server},
};
use wire::{
    build::bazel::remote::execution::v2::{
        BatchUpdateBlobsRequest, BatchUpdateBlobsResponse, Digest, GetCapabilitiesRequest,
        ServerCapabilities, batch_update_blobs_request, batch_update_blobs_response,
        capabilities_server::{Capabilities, CapabilitiesServer},
        content_addressable_storage_client::ContentAddressableStorageClient,
        content_addressable_storage_server::{
            ContentAddressableStorage, ContentAddressableStorageServer,
        },
    },
    google::bytestream::{
        ReadRequest, ReadResponse, WriteRequest, WriteResponse,
        byte_stream_client::ByteStreamClient,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};

const PIN: &str = "x-forge-static-replica-v1";
const GROUPS: usize = 4;
const MEMBERS: usize = 3;
const FOREGROUND: usize = 3;
const DEBTS: usize = 6;
const EVENT: Duration = Duration::from_secs(3);
const RPC: Duration = Duration::from_secs(8);
const QUIET: Duration = Duration::from_millis(200);

struct Blob {
    group: usize,
    bytes: Vec<u8>,
    name: String,
    digest: Digest,
}

impl Blob {
    fn new(group: usize, id: usize) -> Self {
        for nonce in 0..1024 {
            let bytes = format!("repair stall fixture {group}/{id}/{nonce}").into_bytes();
            let key: [u8; 32] = Sha256::digest(&bytes).into();
            // Adjacent pairs in digest order make skipping a busy group observable.
            if usize::from(key[0]) % GROUPS != group || usize::from(key[0]) / 64 != group {
                continue;
            }
            let hash = format!("{:x}", sha2::digest::Output::<Sha256>::from(key));
            return Self {
                group,
                name: format!("blobs/{hash}/{}", bytes.len()),
                digest: Digest {
                    hash,
                    size_bytes: bytes.len() as i64,
                },
                bytes,
            };
        }
        panic!("no synthetic digest for group {group}/{id}");
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Stage {
    FirstRead,
    Readback,
    Upload,
}

#[derive(Debug)]
struct Gate {
    stage: Stage,
    item: usize,
    release: oneshot::Sender<()>,
}

impl Gate {
    fn release(self) {
        self.release.send(()).expect("peer still blocked");
    }
}

#[derive(Default)]
struct Replica {
    objects: BTreeMap<usize, Vec<u8>>,
    readbacks: BTreeSet<usize>,
}

#[derive(Clone)]
struct Peer {
    group: usize,
    member: usize,
    pin: MetadataValue<Ascii>,
    blobs: Arc<[Blob]>,
    replica: Arc<Mutex<Replica>>,
    events: mpsc::Sender<Gate>,
}

impl Peer {
    fn check(&self, request: &Request<impl Sized>) -> Result<(), Status> {
        if request.metadata().get(PIN) != Some(&self.pin) {
            return Err(Status::failed_precondition("wrong fixture replica pin"));
        }
        Ok(())
    }

    fn item(&self, matches: impl Fn(&Blob) -> bool) -> Result<usize, Status> {
        self.blobs
            .iter()
            .position(|blob| blob.group == self.group && matches(blob))
            .ok_or_else(|| Status::invalid_argument("unexpected fixture blob or group"))
    }

    async fn gate(&self, stage: Stage, item: usize) -> Result<(), Status> {
        let (release, wait) = oneshot::channel();
        self.events
            .try_send(Gate {
                stage,
                item,
                release,
            })
            .map_err(|_| Status::internal("fixture event queue closed or full"))?;
        timeout(RPC, wait)
            .await
            .map_err(|_| Status::internal("fixture gate deadline"))?
            .map_err(|_| Status::cancelled("fixture dropped gate"))
    }
}

#[tonic::async_trait]
impl Capabilities for Peer {
    async fn get_capabilities(
        &self,
        _: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        let mut reply = Response::new(ServerCapabilities::default());
        reply.metadata_mut().insert(PIN, self.pin.clone());
        Ok(reply)
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Peer {
    async fn batch_update_blobs(
        &self,
        request: Request<BatchUpdateBlobsRequest>,
    ) -> Result<Response<BatchUpdateBlobsResponse>, Status> {
        self.check(&request)?;
        let request = request.into_inner();
        let mut responses = Vec::new();
        for row in request.requests {
            let item = self.item(|blob| row.digest.as_ref() == Some(&blob.digest))?;
            assert!(item < DEBTS);
            assert_eq!(row.compressor, 0);
            assert_eq!(row.data, self.blobs[item].bytes);
            if self.member == 2 {
                return Err(Status::unavailable("fixture replica cannot accept seed"));
            }
            self.replica.lock().unwrap().objects.insert(item, row.data);
            responses.push(batch_update_blobs_response::Response {
                digest: row.digest,
                status: None,
            });
        }
        Ok(Response::new(BatchUpdateBlobsResponse { responses }))
    }
}

#[tonic::async_trait]
impl ByteStream for Peer {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<tonic::codegen::BoxStream<ReadResponse>>, Status> {
        self.check(&request)?;
        let request = request.into_inner();
        let item = self.item(|blob| blob.name == request.resource_name)?;
        assert!(item < DEBTS);
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        let bytes = self
            .replica
            .lock()
            .unwrap()
            .objects
            .get(&item)
            .cloned()
            .ok_or_else(|| Status::not_found("fixture replica missing blob"))?;
        if self.member == 0 {
            self.gate(Stage::FirstRead, item).await?;
        }
        if self.member == 2 {
            self.gate(Stage::Readback, item).await?;
            self.replica.lock().unwrap().readbacks.insert(item);
        }
        Ok(Response::new(Box::pin(tokio_stream::once(Ok(
            ReadResponse { data: bytes.into() },
        )))))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        self.check(&request)?;
        let mut frames = request.into_inner();
        let frame = frames.message().await?.expect("fixture write frame");
        let (id, name) = frame
            .resource_name
            .strip_prefix("uploads/")
            .and_then(|rest| rest.split_once('/'))
            .expect("fixture upload resource");
        let item = self.item(|blob| blob.name == name)?;
        assert_eq!(frame.write_offset, 0);
        assert!(frame.finish_write && frames.message().await?.is_none());
        assert_eq!(frame.data, self.blobs[item].bytes);
        if item < DEBTS {
            assert_eq!(id, "repair");
            assert_eq!(self.member, 2);
        } else {
            assert_eq!(id, "foreground");
            if self.member == 0 {
                self.gate(Stage::Upload, item).await?;
            }
        }
        let committed_size = frame.data.len() as i64;
        self.replica
            .lock()
            .unwrap()
            .objects
            .insert(item, frame.data);
        Ok(Response::new(WriteResponse { committed_size }))
    }
}

async fn event(calls: &mut mpsc::Receiver<Gate>, context: &str) -> Gate {
    timeout(EVENT, calls.recv())
        .await
        .unwrap_or_else(|_| panic!("deadline waiting for {context}"))
        .expect("peer event channel")
}

async fn quiet(calls: &mut mpsc::Receiver<Gate>) {
    if let Ok(call) = timeout(QUIET, calls.recv()).await {
        panic!("unexpected upstream dispatch while gates remained held: {call:?}");
    }
}

async fn seed<'a>(channel: &Channel, blobs: impl IntoIterator<Item = &'a Blob>) {
    let blobs: Vec<_> = blobs.into_iter().collect();
    let reply = ContentAddressableStorageClient::new(channel.clone())
        .batch_update_blobs(BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: blobs
                .iter()
                .map(|blob| batch_update_blobs_request::Request {
                    digest: Some(blob.digest.clone()),
                    data: blob.bytes.clone(),
                    compressor: 0,
                })
                .collect(),
            ..Default::default()
        })
        .await
        .expect("two-ack seed")
        .into_inner();
    assert_eq!(reply.responses.len(), blobs.len());
    for (item, blob) in reply.responses.iter().zip(blobs) {
        assert_eq!(item.digest.as_ref(), Some(&blob.digest));
        assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);
    }
}

fn upload(channel: &Channel, blobs: &[Blob], item: usize, tasks: &mut JoinSet<(usize, i64)>) {
    let mut client = ByteStreamClient::new(channel.clone());
    let frame = WriteRequest {
        resource_name: format!("uploads/foreground/{}", blobs[item].name),
        write_offset: 0,
        finish_write: true,
        data: blobs[item].bytes.clone(),
    };
    tasks.spawn(async move {
        let reply = timeout(RPC, client.write(tokio_stream::once(frame)))
            .await
            .expect("foreground upload deadline")
            .expect("foreground upload acknowledgement")
            .into_inner();
        (item, reply.committed_size)
    });
}

async fn finish_upload(call: Gate, blobs: &[Blob], tasks: &mut JoinSet<(usize, i64)>) {
    assert_eq!(call.stage, Stage::Upload);
    let item = call.item;
    call.release();
    let reply = timeout(EVENT, tasks.join_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(reply, (item, blobs[item].digest.size_bytes));
}

async fn counter(address: SocketAddrV4, name: &str) -> u64 {
    use tokio::io::AsyncWriteExt;
    let mut socket = TcpStream::connect(address).await.unwrap();
    socket
        .write_all(
            format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = String::new();
    socket
        .take(64 << 10)
        .read_to_string(&mut response)
        .await
        .unwrap();
    assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
    let prefix = format!("forge_mirror_{name}_total{{group=");
    let values: Vec<u64> = response
        .lines()
        .filter_map(|line| {
            line.strip_prefix(&prefix)
                .map(|fields| fields.split_once("} ").unwrap().1.parse().unwrap())
        })
        .collect();
    assert_eq!(values.len(), GROUPS, "missing fixture counter {name}");
    values.into_iter().sum()
}

async fn pending(path: &Path) -> serde_json::Value {
    let meta = path.metadata().unwrap();
    let (local, _) = UnixStream::pair().unwrap();
    let uid = local.peer_cred().unwrap().uid();
    let address = std::os::unix::net::SocketAddr::from_abstract_name(format!(
        "forge-repair-status-v1-{uid}-{}-{}",
        meta.dev(),
        meta.ino()
    ))
    .unwrap();
    timeout(EVENT, async {
        loop {
            let socket = UnixStream::connect_addr(&address.clone().into())
                .await
                .unwrap();
            let mut report = Vec::new();
            socket.take(4096).read_to_end(&mut report).await.unwrap();
            let reply: serde_json::Value = serde_json::from_slice(&report).unwrap();
            if let Some(report) = reply.get("report") {
                return report.clone();
            }
            assert_eq!(reply["error"], "repair status busy");
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("read live durable repair counts")
}

async fn start_router(
    root: Arc<TestRoot>,
    path: &Path,
    ports: [[u16; MEMBERS]; GROUPS],
) -> Service {
    let mut command = root.router(path, 0, &ports);
    command
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("TOKIO_WORKER_THREADS", "2");
    spawn_blocking(move || root.start(command, Duration::from_secs(10)).unwrap())
        .await
        .unwrap()
}

struct Fixture {
    path: std::path::PathBuf,
    blobs: Arc<[Blob]>,
    replicas: Vec<Arc<Mutex<Replica>>>,
    calls: mpsc::Receiver<Gate>,
    servers: JoinSet<()>,
    router: Service,
    channel: Channel,
    _root: Arc<TestRoot>,
}

impl Fixture {
    async fn start() -> Self {
        let root = Arc::new(TestRoot::new().unwrap());
        let path = root.store("actions").unwrap();
        let blobs: Arc<[Blob]> = (0..DEBTS)
            .map(|item| Blob::new(item / 2, item))
            .chain((0..2).map(|item| Blob::new(FOREGROUND, item)))
            .collect();
        let mut ports = [[0; MEMBERS]; GROUPS];
        let mut replicas = Vec::new();
        let (events, calls) = mpsc::channel(16);
        let mut servers = JoinSet::new();
        for (group, triple) in ports.iter_mut().enumerate() {
            for (member, port) in triple.iter_mut().enumerate() {
                let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
                *port = listener.local_addr().unwrap().port();
                let replica = Arc::new(Mutex::new(Replica::default()));
                let peer = Peer {
                    group,
                    member,
                    pin: format!("{:064x}", group * MEMBERS + member + 1)
                        .parse()
                        .unwrap(),
                    blobs: Arc::clone(&blobs),
                    replica: Arc::clone(&replica),
                    events: events.clone(),
                };
                replicas.push(replica);
                servers.spawn(async move {
                    Server::builder()
                        .add_service(CapabilitiesServer::new(peer.clone()))
                        .add_service(ContentAddressableStorageServer::new(peer.clone()))
                        .add_service(ByteStreamServer::new(peer))
                        .serve_with_incoming(TcpListenerStream::new(listener))
                        .await
                        .unwrap();
                });
            }
        }
        drop(events);
        let router = start_router(Arc::clone(&root), &path, ports).await;
        let channel = Endpoint::from_shared(format!("http://{}", router.ready.address))
            .unwrap()
            .connect_timeout(EVENT)
            .connect()
            .await
            .unwrap();
        Self {
            _root: root,
            path,
            blobs,
            replicas,
            calls,
            servers,
            router,
            channel,
        }
    }

    async fn verify_final(mut self, stored: impl IntoIterator<Item = usize>) {
        let stored: BTreeSet<_> = stored.into_iter().collect();
        let repairs = stored.iter().filter(|&&item| item < DEBTS).count() as u64;
        let metrics = self.router.ready.inventory.unwrap();
        wait_repairs(metrics, repairs).await;

        for (slot, replica) in self.replicas.iter().enumerate() {
            let group = slot / MEMBERS;
            let replica = replica.lock().unwrap();
            let expected: BTreeMap<_, _> = stored
                .iter()
                .copied()
                .filter(|&item| self.blobs[item].group == group)
                .map(|item| (item, self.blobs[item].bytes.clone()))
                .collect();
            assert_eq!(replica.objects, expected, "replica {slot}");
            if slot % MEMBERS == 2 && group != FOREGROUND {
                assert_eq!(replica.readbacks, expected.keys().copied().collect());
            } else {
                assert!(replica.readbacks.is_empty());
            }
        }
        self.router.crash(EVENT).expect("stop and reap authority");
        let store = Store::open(&self.path, 16 << 20, 1024, 4096).unwrap();
        assert!(store.pending_repairs(None).unwrap().is_empty());
        self.servers.shutdown().await;
    }
}

async fn wait_repairs(metrics: SocketAddrV4, repairs: u64) {
    timeout(RPC, async {
        loop {
            let completed = counter(metrics, "repair_completions").await;
            assert!(completed <= repairs);
            assert_eq!(counter(metrics, "repair_failures").await, 0);
            if completed == repairs {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("verified repairs were not retired");
}

#[tokio::test]
async fn stalled_repairs_respect_group_and_transfer_bounds_until_verified() {
    timeout(Duration::from_secs(40), exercise())
        .await
        .expect("repair stall fixture deadline");
}

async fn exercise() {
    let mut fixture = Fixture::start().await;
    let metrics = fixture.router.ready.inventory.unwrap();
    let Fixture {
        path,
        blobs,
        calls,
        channel,
        ..
    } = &mut fixture;

    // The authority durably queues every two-ack response in one page.
    timeout(EVENT, seed(channel, &blobs[..DEBTS]))
        .await
        .unwrap();
    let first = event(calls, "first admitted repair").await;
    assert_eq!(first.stage, Stage::FirstRead);
    let second = event(calls, "second repair while the first read is stalled").await;
    assert_eq!(second.stage, Stage::FirstRead);
    assert_ne!(blobs[first.item].group, blobs[second.item].group);
    // Give a third repair a chance to dispatch before foreground traffic
    // consumes the spare permits. Both observed reads are still blocked.
    quiet(calls).await;

    // Require both remaining slots to admit real transfers before releasing
    // a repair. The peer gates prove admission without probing for a timeout.
    let mut uploads = JoinSet::new();
    upload(channel, blobs, DEBTS, &mut uploads);
    let first_upload = event(calls, "foreground transfer using the third slot").await;
    assert_eq!(
        (first_upload.stage, first_upload.item),
        (Stage::Upload, DEBTS)
    );
    upload(channel, blobs, DEBTS + 1, &mut uploads);
    let second_upload = event(calls, "foreground transfer using the fourth slot").await;
    assert_eq!(
        (second_upload.stage, second_upload.item),
        (Stage::Upload, DEBTS + 1)
    );

    let first_item = first.item;
    first.release();
    let readback = event(calls, "post-copy verification").await;
    assert_eq!(
        (readback.stage, readback.item),
        (Stage::Readback, first_item)
    );
    let debt = pending(path).await;
    assert_eq!(debt["entries"], DEBTS);
    let groups = debt["groups"].as_array().unwrap();
    assert_eq!(groups.len(), GROUPS);
    for (group, row) in groups.iter().enumerate() {
        assert_eq!(row["group"], group);
        assert_eq!(row["entries"], if group == FOREGROUND { 0 } else { 2 });
    }
    assert_eq!(counter(metrics, "repair_completions").await, 0);

    readback.release();
    quiet(calls).await; // Two uploads and the other repair still hold permits.
    finish_upload(first_upload, blobs, &mut uploads).await;
    finish_upload(second_upload, blobs, &mut uploads).await;
    assert!(uploads.is_empty());

    // A staged repair remains active until its exact readback is released.
    // Future arrivals can interleave in any order allowed by the page worker.
    let mut active = BTreeSet::from([second.item]);
    let mut verified = BTreeSet::from([first_item]);
    second.release();
    while verified.len() != DEBTS {
        let call = event(calls, "remaining repair or readback").await;
        let item = call.item;
        assert!(item < DEBTS);
        match call.stage {
            Stage::FirstRead => {
                assert!(active.len() < 2, "a third repair was dispatched");
                assert!(
                    active
                        .iter()
                        .all(|&other| blobs[other].group != blobs[item].group),
                    "two repairs entered the same group"
                );
                assert!(!verified.contains(&item));
                assert!(active.insert(item));
            }
            Stage::Readback => {
                assert!(active.remove(&item));
                assert!(verified.insert(item));
            }
            Stage::Upload => panic!("unexpected extra foreground upload"),
        }
        call.release();
    }
    assert!(active.is_empty());
    fixture.verify_final(0..DEBTS + 2).await;
}

#[tokio::test]
async fn stalled_repair_with_two_held_uploads_leaves_alternate_slot_unused() {
    timeout(Duration::from_secs(30), exercise_foreground_headroom())
        .await
        .expect("foreground repair headroom fixture deadline");
}

async fn exercise_foreground_headroom() {
    let mut fixture = Fixture::start().await;
    let metrics = fixture.router.ready.inventory.unwrap();
    let Fixture {
        path,
        blobs,
        calls,
        channel,
        ..
    } = &mut fixture;
    let mut uploads = JoinSet::new();
    upload(channel, blobs, DEBTS, &mut uploads);
    let first_upload = event(calls, "first held upload before queuing repair").await;
    assert_eq!(
        (first_upload.stage, first_upload.item),
        (Stage::Upload, DEBTS)
    );
    upload(channel, blobs, DEBTS + 1, &mut uploads);
    let second_upload = event(calls, "second held upload before queuing repair").await;
    assert_eq!(
        (second_upload.stage, second_upload.item),
        (Stage::Upload, DEBTS + 1)
    );

    // One page contains a group 0 primary and an otherwise healthy group 1
    // candidate. A primary plus the two held uploads leaves only one slot.
    const STALLED: usize = 0;
    const HEALTHY: usize = 2;
    timeout(EVENT, seed(channel, [&blobs[STALLED], &blobs[HEALTHY]]))
        .await
        .unwrap();
    let primary = event(calls, "primary read with two foreground permits held").await;
    assert_eq!((primary.stage, primary.item), (Stage::FirstRead, STALLED));
    quiet(calls).await;
    assert!(uploads.try_join_next().is_none(), "a held upload completed");
    let debt = pending(path).await;
    assert_eq!(debt["entries"], 2);
    assert_eq!(debt["groups"][0]["entries"], 1);
    assert_eq!(debt["groups"][1]["entries"], 1);
    assert_eq!(counter(metrics, "repair_completions").await, 0);

    primary.release();
    let readback = event(calls, "primary readback with alternate still pending").await;
    assert_eq!((readback.stage, readback.item), (Stage::Readback, STALLED));
    assert_eq!(pending(path).await["entries"], 2);
    assert_eq!(counter(metrics, "repair_completions").await, 0);
    readback.release();

    // The healthy repair must now use the serial slot while both upload
    // gates remain closed. Its copied payload still needs readback.
    let healthy = event(calls, "healthy repair after the primary releases its slot").await;
    assert_eq!((healthy.stage, healthy.item), (Stage::FirstRead, HEALTHY));
    healthy.release();
    let readback = event(calls, "healthy repair readback").await;
    assert_eq!((readback.stage, readback.item), (Stage::Readback, HEALTHY));
    assert_eq!(pending(path).await["groups"][1]["entries"], 1);
    assert!(uploads.try_join_next().is_none(), "a held upload completed");
    readback.release();

    wait_repairs(metrics, 2).await;
    assert_eq!(pending(path).await["entries"], 0);
    assert!(uploads.try_join_next().is_none(), "a held upload completed");
    finish_upload(first_upload, blobs, &mut uploads).await;
    finish_upload(second_upload, blobs, &mut uploads).await;
    assert!(uploads.is_empty());
    fixture
        .verify_final([STALLED, HEALTHY, DEBTS, DEBTS + 1])
        .await;
}

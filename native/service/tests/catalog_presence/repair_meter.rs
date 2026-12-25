//! Bound the bytes read from healthy replicas while both routers see the same
//! repair ticket and the last member keeps returning Unavailable.
#[path = "repair_meter_slots.rs"]
mod slots;

use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use tokio::sync::{mpsc, oneshot};
use tonic::{
    Streaming,
    metadata::{Ascii, MetadataValue},
};
use wire::{
    build::bazel::remote::execution::v2::{
        FindMissingBlobsRequest, FindMissingBlobsResponse, GetCapabilitiesRequest,
        ServerCapabilities,
        capabilities_server::{Capabilities, CapabilitiesServer},
        content_addressable_storage_server::{
            ContentAddressableStorage, ContentAddressableStorageServer,
        },
    },
    google::bytestream::{
        QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
        WriteResponse,
        byte_stream_client::ByteStreamClient,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};

const DEBT: &[u8] = b"/forge/v1/debt";
const SIZE: usize = 64 << 10;
const FRAME: usize = 16 << 10;
const SWEEPS: usize = 3;
// Allow one speculative two-source pass per router. No further payload is
// justified while the same pinned destination continues refusing requests.
const MAX_READS: usize = 4;

struct Blob {
    bytes: Vec<u8>,
    digest: Digest,
    name: String,
}

impl Blob {
    fn new() -> Self {
        let bytes: Vec<_> = (0..SIZE).map(|i| (i ^ (i >> 9)) as u8).collect();
        let hash = format!("{:x}", Sha256::digest(&bytes));
        Self {
            digest: Digest {
                hash: hash.clone(),
                size_bytes: SIZE as i64,
            },
            name: format!("blobs/{hash}/{SIZE}"),
            bytes,
        }
    }

    fn key(&self, prefix: &[u8]) -> Vec<u8> {
        let mut key = prefix.to_vec();
        key.extend(Sha256::digest(&self.bytes));
        key.extend((SIZE as u64).to_be_bytes());
        key
    }
}

#[derive(Default)]
struct Calls {
    reads: AtomicUsize,
    bytes: AtomicUsize,
    probes: AtomicUsize,
    refusals: AtomicUsize,
    writes: AtomicUsize,
}

#[derive(Clone)]
struct Owner {
    member: usize,
    pin: MetadataValue<Ascii>,
    blob: Arc<Blob>,
    calls: Arc<Calls>,
}

impl Owner {
    fn available(&self, request: &Request<impl Sized>) -> Result<(), Status> {
        if request.metadata().get(REPLICA) != Some(&self.pin) {
            return Err(Status::failed_precondition("expected pinned owner request"));
        }
        self.online()
    }

    fn online(&self) -> Result<(), Status> {
        if self.member == 2 {
            self.calls.refusals.fetch_add(1, Relaxed);
            return Err(Status::unavailable("third fixture owner is offline"));
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl Capabilities for Owner {
    async fn get_capabilities(
        &self,
        _: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        // Discovery is allowed without a pin; every data request is pinned.
        self.calls.probes.fetch_add(1, Relaxed);
        self.online()?;
        let mut reply = Response::new(ServerCapabilities::default());
        reply.metadata_mut().insert(REPLICA, self.pin.clone());
        Ok(reply)
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Owner {
    async fn find_missing_blobs(
        &self,
        request: Request<FindMissingBlobsRequest>,
    ) -> Result<Response<FindMissingBlobsResponse>, Status> {
        self.calls.probes.fetch_add(1, Relaxed);
        self.available(&request)?;
        let digests = request.into_inner().blob_digests;
        if digests.len() != 1
            || digests[0].hash != self.blob.digest.hash
            || digests[0].size_bytes != self.blob.digest.size_bytes
        {
            return Err(Status::invalid_argument(
                "unexpected fixture presence probe",
            ));
        }
        Ok(Response::new(FindMissingBlobsResponse::default()))
    }
}

#[tonic::async_trait]
impl ByteStream for Owner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<tonic::codegen::BoxStream<ReadResponse>>, Status> {
        self.calls.reads.fetch_add(1, Relaxed);
        self.available(&request)?;
        let request = request.into_inner();
        if request.resource_name != self.blob.name
            || request.read_offset != 0
            || request.read_limit != 0
        {
            return Err(Status::invalid_argument("expected whole fixture blob"));
        }
        let owner = self.clone();
        let frames = (0..SIZE).step_by(FRAME).map(move |start| {
            let data = &owner.blob.bytes[start..start + FRAME];
            owner.calls.bytes.fetch_add(data.len(), Relaxed);
            Ok(ReadResponse {
                data: data.to_vec().into(),
            })
        });
        Ok(Response::new(Box::pin(tokio_stream::iter(frames))))
    }

    async fn query_write_status(
        &self,
        request: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        self.calls.probes.fetch_add(1, Relaxed);
        self.available(&request)?;
        let name = request.into_inner().resource_name;
        let suffix = name
            .strip_prefix("uploads/")
            .and_then(|tail| tail.split_once('/'))
            .map_or(name.as_str(), |(_, blob)| blob);
        if suffix != self.blob.name {
            return Err(Status::invalid_argument("unexpected fixture status probe"));
        }
        Ok(Response::new(QueryWriteStatusResponse {
            committed_size: SIZE as i64,
            complete: true,
        }))
    }

    async fn write(
        &self,
        _: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        self.calls.writes.fetch_add(1, Relaxed);
        Err(Status::failed_precondition(
            "no fixture owner may receive a write",
        ))
    }
}

#[derive(Clone, PartialEq, Message)]
struct Page {
    #[prost(message, optional, tag = "1")]
    range: Option<KeyRange>,
}

#[derive(Clone, PartialEq, Message)]
struct KeyRange {
    #[prost(bytes, tag = "1")]
    start: Vec<u8>,
    #[prost(bytes, tag = "2")]
    end: Vec<u8>,
    #[prost(int64, tag = "3")]
    limit: i64,
    #[prost(int32, tag = "5")]
    order: i32,
}

fn row(key: &[u8], value: Vec<u8>, created: i64, revision: i64) -> ReadReply {
    ReadReply {
        range: Some(RangeReply {
            count: 1,
            rows: vec![Row {
                key: key.to_vec(),
                created,
                revision,
                version: if created == revision { 1 } else { 2 },
                value,
            }],
        }),
        written: None,
    }
}

struct Ledger {
    fixture: MetadataFixture,
    active: AtomicBool,
    unexpected: AtomicUsize,
    fingerprint: [u8; 32],
    object: Vec<u8>,
    ticket: Vec<u8>,
    gates: mpsc::Sender<oneshot::Sender<()>>,
}

#[derive(Clone)]
struct RepairCatalog(u64, Arc<Ledger>);

#[tonic::async_trait]
impl Endpoint for RepairCatalog {
    type Input = Transaction;
    type Output = TransactionReply;
    const SERVICE: &'static str = <Catalog as Endpoint>::SERVICE;
    const PATH: &'static str = TXN;

    async fn reply(&self, request: Transaction) -> Result<TransactionReply, Status> {
        let ledger = &self.1;
        let fixture = &ledger.fixture;
        let active = ledger.active.load(Relaxed);
        let revision = if active { 2 } else { 1 };
        let count = u64::from(active);
        let debt = || row(DEBT, seal(DEBT, &count.to_be_bytes()), 1, revision);
        let mut usage = [0; 24];
        usage[7] = count as u8;
        let usage = || row(USAGE, seal(USAGE, &usage), 1, revision);
        let bad = || {
            ledger.unexpected.fetch_add(1, Relaxed);
            Status::failed_precondition("unexpected fixture repair transaction")
        };
        if !request.failure.is_empty() {
            return Err(bad());
        }
        let responses = if request.comparisons == fixture.bootstrap.comparisons
            && request.success == [get(DEBT), get(CONFIG), get(USAGE)]
        {
            vec![debt(), row(CONFIG, fixture.config.clone(), 1, 1), usage()]
        } else if request.comparisons != fixture.ready.comparisons {
            // In particular, any attempted retirement must fail the fixture
            // even if the router ignores the rejected compare/write.
            return Err(bad());
        } else if request.success == [get(DEBT), get(USAGE)] {
            vec![debt(), usage()]
        } else if active && request.success == [get(&ledger.object), get(USAGE)] {
            vec![
                row(
                    &ledger.object,
                    seal(&ledger.object, &ledger.fingerprint),
                    2,
                    2,
                ),
                usage(),
            ]
        } else if active && request.success.len() == 1 {
            let page = Page::decode(request.success[0].as_slice()).map_err(|_| bad())?;
            let range = page.range.ok_or_else(bad)?;
            if range.start != b"/forge/v1/d/"
                || range.end != b"/forge/v1/d0"
                || range.limit != 64
                || range.order != 1
            {
                return Err(bad());
            }
            let (release, wait) = oneshot::channel();
            ledger.gates.try_send(release).map_err(|_| bad())?;
            timeout(CALL, wait)
                .await
                .map_err(|_| bad())?
                .map_err(|_| Status::cancelled("fixture sweep gate closed"))?;
            vec![row(
                &ledger.ticket,
                seal(&ledger.ticket, &ledger.fingerprint),
                2,
                2,
            )]
        } else {
            return Err(bad());
        };
        Ok(TransactionReply {
            header: Some(Header {
                revision,
                ..header(self.0)
            }),
            applied: true,
            responses,
        })
    }
}

async fn bind() -> TcpListener {
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap()
}

fn port(listener: &TcpListener) -> u16 {
    listener.local_addr().unwrap().port()
}

fn pin_value(pin: [u8; 32]) -> MetadataValue<Ascii> {
    let text: String = pin.iter().map(|byte| format!("{byte:02x}")).collect();
    text.parse().unwrap()
}

async fn owners(
    blob: &Arc<Blob>,
    tasks: &mut JoinSet<()>,
) -> ([u16; 3], [[u8; 32]; 3], [Arc<Calls>; 3]) {
    let mut ports = [0; 3];
    let pins = [[1; 32], [2; 32], [3; 32]];
    let calls = std::array::from_fn(|_| Arc::new(Calls::default()));
    for (member, slot) in ports.iter_mut().enumerate() {
        let listener = bind().await;
        *slot = port(&listener);
        let owner = Owner {
            member,
            pin: pin_value(pins[member]),
            blob: blob.clone(),
            calls: calls[member].clone(),
        };
        tasks.spawn(async move {
            Server::builder()
                .add_service(CapabilitiesServer::new(owner.clone()))
                .add_service(ContentAddressableStorageServer::new(owner.clone()))
                .add_service(ByteStreamServer::new(owner))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
    }
    (ports, pins, calls)
}

async fn verify_source(port: u16, pin: [u8; 32], blob: &Blob) {
    timeout(CALL, async {
        let mut client = ByteStreamClient::connect(format!("http://127.0.0.1:{port}"))
            .await
            .expect("connect to fixture source");
        let mut request = Request::new(ReadRequest {
            resource_name: blob.name.clone(),
            read_offset: 0,
            read_limit: 0,
        });
        request.metadata_mut().insert(REPLICA, pin_value(pin));
        let mut stream = client.read(request).await.unwrap().into_inner();
        let mut expected = blob.bytes.as_slice();
        while let Some(frame) = stream.message().await.unwrap() {
            assert!(!frame.data.is_empty() && expected.starts_with(&frame.data));
            expected = &expected[frame.data.len()..];
        }
        assert!(
            expected.is_empty(),
            "fixture source returned a short payload"
        );
    })
    .await
    .expect("verify fixture source deadline");
}

async fn metadata(
    root: &TestRoot,
    blob: &Blob,
    ports: [u16; 3],
    pins: [[u8; 32]; 3],
    tasks: &mut JoinSet<()>,
) -> (PathBuf, Arc<Ledger>, mpsc::Receiver<oneshot::Sender<()>>) {
    let listeners = [bind().await, bind().await, bind().await];
    let mut bytes = configuration(listeners.each_ref().map(port), ports, pins);
    bytes.truncate(bytes.len() - 32);
    let magic = b"forge-catalog-config-2a\0";
    bytes[..magic.len()].copy_from_slice(magic);
    let checksum = Sha256::digest(&bytes);
    bytes.extend(checksum);
    let path = root.path().join("repair-meter.conf");
    fs::write(&path, &bytes).unwrap();

    let (send, gates) = mpsc::channel(2);
    let ledger = Arc::new(Ledger {
        fingerprint: Sha256::digest(&bytes).into(),
        fixture: catalog_fixture(bytes),
        active: AtomicBool::new(false),
        unexpected: AtomicUsize::new(0),
        object: blob.key(b"/forge/v1/b/"),
        ticket: blob.key(b"/forge/v1/d/"),
        gates: send,
    });
    for (member, listener) in VOTERS.into_iter().zip(listeners) {
        let catalog = RepairCatalog(member, ledger.clone());
        tasks.spawn(async move {
            Server::builder()
                .add_service(Unary(Membership(member)))
                .add_service(Unary(catalog))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
    }
    (path, ledger, gates)
}

async fn pair(gates: &mut mpsc::Receiver<oneshot::Sender<()>>) -> [oneshot::Sender<()>; 2] {
    // A worker cannot request its next page before its outstanding page
    // responds, so two live gates identify two distinct router workers.
    timeout(CALL, async {
        let first = gates.recv().await.unwrap();
        let second = gates.recv().await.unwrap();
        assert!(
            !first.is_closed() && !second.is_closed(),
            "pair contained a timed-out retry"
        );
        [first, second]
    })
    .await
    .expect("two live repair scans")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unavailable_catalog_repair_bounds_duplicate_source_downloads() {
    let root = TestRoot::new().unwrap();
    let mut tasks = JoinSet::new();
    let blob = Arc::new(Blob::new());
    let (ports, pins, calls) = owners(&blob, &mut tasks).await;
    for source in 0..2 {
        verify_source(ports[source], pins[source], &blob).await;
        assert_eq!(calls[source].reads.load(Relaxed), 1);
        assert_eq!(calls[source].bytes.load(Relaxed), SIZE);
    }
    let (path, ledger, mut gates) = metadata(&root, &blob, ports, pins, &mut tasks).await;
    let mut first = start_router_with_policy(&root, &path, 2);
    let mut second = start_router_with_policy(&root, &path, 2);
    assert_ne!(first.ready.address, second.ready.address);
    let before_reads = calls.each_ref().map(|c| c.reads.load(Relaxed));
    let before_bytes = calls.each_ref().map(|c| c.bytes.load(Relaxed));
    let before_probes = calls.each_ref().map(|c| c.probes.load(Relaxed));
    let before_refusals = calls[2].refusals.load(Relaxed);
    ledger.active.store(true, Relaxed);
    for _ in 0..SWEEPS {
        for gate in pair(&mut gates).await {
            gate.send(()).expect("repair worker still waiting");
        }
    }
    // Both preceding attempts are finished when the next pair arrives.
    // Hold these requests during measurement so no further pass can start.
    let final_gates = pair(&mut gates).await;
    let reads: [usize; 3] = std::array::from_fn(|i| calls[i].reads.load(Relaxed) - before_reads[i]);
    let bytes: [usize; 3] = std::array::from_fn(|i| calls[i].bytes.load(Relaxed) - before_bytes[i]);
    let probes: [usize; 3] =
        std::array::from_fn(|i| calls[i].probes.load(Relaxed) - before_probes[i]);
    let writes = calls.each_ref().map(|c| c.writes.load(Relaxed));
    assert_eq!(
        ledger.unexpected.load(Relaxed),
        0,
        "unexpected metadata operations"
    );
    assert_eq!(
        writes, [0; 3],
        "attempted repair while the target was unavailable"
    );
    assert!(
        calls[2].refusals.load(Relaxed) > before_refusals,
        "no real destination refusal was exercised"
    );
    assert_eq!(bytes[2], 0);
    assert!(
        reads[0] + reads[1] <= MAX_READS && bytes[0] + bytes[1] <= MAX_READS * SIZE,
        "{SWEEPS} sweeps per router exceeded the healthy-source budget: reads={reads:?}, bytes={bytes:?}, probes={probes:?}",
    );
    drop(final_gates);
    stop(&mut first);
    stop(&mut second);
}

//! Meter payloads during repeated outages and verify the exact retirement
//! transaction after a returning owner has been repaired.
#[path = "repair_meter_slots.rs"]
mod slots;

use super::*;
use std::sync::{
    OnceLock,
    atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering::Relaxed},
};
use tokio::sync::{Notify, mpsc, oneshot};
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

struct Blob {
    bytes: Vec<u8>,
    digest: Digest,
    name: String,
}

impl Blob {
    fn new() -> Self {
        Self::with_last_byte(0)
    }

    fn with_last_byte(mask: u8) -> Self {
        let mut bytes: Vec<_> = (0..SIZE).map(|i| (i ^ (i >> 9)) as u8).collect();
        bytes[SIZE - 1] ^= mask;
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
    completed_reads: AtomicUsize,
    bytes: AtomicUsize,
    probes: AtomicUsize,
    refusals: AtomicUsize,
    misses: AtomicUsize,
    writes: AtomicUsize,
    write_bytes: AtomicUsize,
    returned: AtomicBool,
    stored: AtomicBool,
    followup: OnceLock<FollowupOwner>,
}

struct FollowupOwner {
    blob: Arc<Blob>,
    unavailable: bool,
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
        let unavailable = self.calls.followup.get().map_or_else(
            || self.member == 2 && !self.calls.returned.load(Relaxed),
            |followup| followup.unavailable,
        );
        if unavailable {
            self.calls.refusals.fetch_add(1, Relaxed);
            return Err(Status::unavailable("fixture owner is offline"));
        }
        Ok(())
    }

    fn blob(&self) -> &Arc<Blob> {
        self.calls
            .followup
            .get()
            .map_or(&self.blob, |followup| &followup.blob)
    }

    fn has_blob(&self) -> bool {
        self.calls.followup.get().is_some() || self.member != 2 || self.calls.stored.load(Relaxed)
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
        let blob = self.blob();
        if digests.len() != 1
            || digests[0].hash != blob.digest.hash
            || digests[0].size_bytes != blob.digest.size_bytes
        {
            return Err(Status::invalid_argument(
                "unexpected fixture presence probe",
            ));
        }
        Ok(Response::new(FindMissingBlobsResponse {
            missing_blob_digests: if self.has_blob() { vec![] } else { digests },
        }))
    }
}

#[tonic::async_trait]
impl ByteStream for Owner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<tonic::codegen::BoxStream<ReadResponse>>, Status> {
        self.calls.reads.fetch_add(1, Relaxed);
        let read = request.get_ref();
        let blob = self.blob().clone();
        if read.resource_name != blob.name || read.read_offset != 0 || read.read_limit != 0 {
            return Err(Status::invalid_argument("expected whole fixture blob"));
        }
        self.available(&request)?;
        if !self.has_blob() {
            self.calls.misses.fetch_add(1, Relaxed);
            return Err(Status::not_found("returning fixture owner needs the blob"));
        }
        let calls = self.calls.clone();
        let frames = (0..=SIZE).step_by(FRAME).filter_map(move |start| {
            if start == SIZE {
                calls.completed_reads.fetch_add(1, Relaxed);
                return None;
            }
            let data = &blob.bytes[start..start + FRAME];
            calls.bytes.fetch_add(data.len(), Relaxed);
            Some(Ok(ReadResponse {
                data: data.to_vec().into(),
            }))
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
        if suffix != self.blob().name {
            return Err(Status::invalid_argument("unexpected fixture status probe"));
        }
        if !self.has_blob() {
            return Err(Status::not_found("returning fixture owner needs the blob"));
        }
        Ok(Response::new(QueryWriteStatusResponse {
            committed_size: SIZE as i64,
            complete: true,
        }))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        self.calls.writes.fetch_add(1, Relaxed);
        self.available(&request)?;
        if self.has_blob() {
            return Err(Status::failed_precondition(
                "fixture owner already has the blob",
            ));
        }
        let blob = self.blob();
        let name = format!("uploads/repair/{}", blob.name);
        let mut body = request.into_inner();
        let mut received = 0;
        let mut finished = false;
        while let Some(frame) = body.message().await? {
            let expected = &blob.bytes[received..];
            if finished
                || frame.write_offset != received as i64
                || (frame.resource_name != name
                    && (received == 0 || !frame.resource_name.is_empty()))
                || frame.data.is_empty()
                || !expected.starts_with(&frame.data)
            {
                return Err(Status::invalid_argument("unexpected repair upload frame"));
            }
            received += frame.data.len();
            finished = frame.finish_write;
        }
        if !finished || received != SIZE || self.calls.stored.swap(true, Relaxed) {
            return Err(Status::failed_precondition(
                "incomplete or duplicate repair upload",
            ));
        }
        self.calls.write_bytes.fetch_add(received, Relaxed);
        Ok(Response::new(WriteResponse {
            committed_size: received as i64,
        }))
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

#[derive(Clone, PartialEq, Message)]
struct RepairReply {
    #[prost(message, optional, tag = "1")]
    range: Option<RangeReply>,
    #[prost(message, optional, tag = "2")]
    written: Option<Empty>,
    #[prost(message, optional, tag = "3")]
    deleted: Option<Deleted>,
}

#[derive(Clone, PartialEq, Message)]
struct Deleted {
    #[prost(int64, tag = "2")]
    count: i64,
}

#[derive(Clone, PartialEq, Message)]
struct Mutation {
    #[prost(message, optional, tag = "2")]
    put: Option<Put>,
    #[prost(message, optional, tag = "3")]
    delete: Option<ExactKey>,
}

#[derive(Clone, PartialEq, Message)]
struct Put {
    #[prost(bytes, tag = "1")]
    key: Vec<u8>,
    #[prost(bytes, tag = "2")]
    value: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct RepairTransactionReply {
    #[prost(message, optional, tag = "1")]
    header: Option<Header>,
    #[prost(bool, tag = "2")]
    applied: bool,
    #[prost(message, repeated, tag = "3")]
    responses: Vec<RepairReply>,
}

fn row(key: &[u8], value: Vec<u8>, created: i64, revision: i64) -> RepairReply {
    RepairReply {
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
        ..RepairReply::default()
    }
}

struct RecoveryWitness {
    owners: [Arc<Calls>; 3],
    completed_before: [usize; 3],
}

impl RecoveryWitness {
    fn verified(&self) -> bool {
        let returning = &self.owners[2];
        self.owners
            .iter()
            .zip(self.completed_before)
            .all(|(owner, count)| owner.completed_reads.load(Relaxed) == count + 1)
            && returning.misses.load(Relaxed) == 1
            && returning.writes.load(Relaxed) == 1
            && returning.write_bytes.load(Relaxed) == SIZE
            && returning.stored.load(Relaxed)
    }
}

struct Ledger {
    fixture: MetadataFixture,
    // Bootstrap at revision 1, add one receipt and ticket at revision 2,
    // and retire that ticket at revision 3. The follow-up may publish a
    // distinct receipt and ticket at revision 4 after the empty scan.
    revision: AtomicI64,
    unexpected: AtomicUsize,
    fingerprint: [u8; 32],
    first: BlobKeys,
    followup: OnceLock<BlobKeys>,
    gates: mpsc::Sender<oneshot::Sender<()>>,
    recovery: OnceLock<RecoveryWitness>,
    polled_empty: Notify,
}

struct BlobKeys {
    object: Vec<u8>,
    ticket: Vec<u8>,
}

impl BlobKeys {
    fn new(blob: &Blob) -> Self {
        Self {
            object: blob.key(b"/forge/v1/b/"),
            ticket: blob.key(b"/forge/v1/d/"),
        }
    }
}

fn retirement(ledger: &Ledger) -> Transaction {
    let modified = |key: &[u8], rev| {
        Revision {
            target: 2,
            key: key.to_vec(),
            version: None,
            modified: Some(rev),
        }
        .encode_to_vec()
    };
    Transaction {
        comparisons: vec![
            ledger.fixture.bootstrap.comparisons[0].clone(),
            modified(CONFIG, 1),
            modified(DEBT, 2),
            modified(&ledger.first.ticket, 2),
        ],
        success: vec![
            Mutation {
                put: None,
                delete: Some(ExactKey {
                    key: ledger.first.ticket.clone(),
                }),
            }
            .encode_to_vec(),
            Mutation {
                put: Some(Put {
                    key: DEBT.to_vec(),
                    value: seal(DEBT, &0u64.to_be_bytes()),
                }),
                delete: None,
            }
            .encode_to_vec(),
        ],
        failure: vec![],
    }
}

#[derive(Clone)]
struct RepairCatalog(u64, Arc<Ledger>);

#[tonic::async_trait]
impl Endpoint for RepairCatalog {
    type Input = Transaction;
    type Output = RepairTransactionReply;
    const SERVICE: &'static str = <Catalog as Endpoint>::SERVICE;
    const PATH: &'static str = TXN;

    async fn reply(&self, request: Transaction) -> Result<RepairTransactionReply, Status> {
        let ledger = &self.1;
        let fixture = &ledger.fixture;
        let mut revision = ledger.revision.load(Relaxed);
        let snapshot = revision;
        let pending = matches!(snapshot, 2 | 4);
        let count = u64::from(pending);
        let (keys, published_at, usage_revision, blobs) = if snapshot == 4 {
            (
                ledger.followup.get().expect("installed follow-up ticket"),
                4,
                4,
                2,
            )
        } else {
            (&ledger.first, 2, snapshot.min(2), u8::from(snapshot >= 2))
        };
        let debt = || row(DEBT, seal(DEBT, &count.to_be_bytes()), 1, snapshot);
        let mut usage = [0; 24];
        usage[7] = blobs;
        let usage = || row(USAGE, seal(USAGE, &usage), 1, usage_revision);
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
        } else if snapshot == 2 && request.comparisons.len() == 4 && request == retirement(ledger) {
            if !ledger.recovery.get().is_some_and(RecoveryWitness::verified) {
                return Err(bad());
            }
            ledger
                .revision
                .compare_exchange(2, 3, Relaxed, Relaxed)
                .map_err(|_| bad())?;
            revision = 3;
            vec![
                RepairReply {
                    deleted: Some(Deleted { count: 1 }),
                    ..RepairReply::default()
                },
                RepairReply {
                    written: Some(Empty {}),
                    ..RepairReply::default()
                },
            ]
        } else if request.comparisons != fixture.ready.comparisons {
            return Err(bad());
        } else if request.success == [get(DEBT), get(USAGE)] {
            if snapshot == 3 {
                ledger.polled_empty.notify_one();
            }
            vec![debt(), usage()]
        } else if pending && request.success == [get(DEBT), get(&keys.ticket), get(USAGE)] {
            vec![
                debt(),
                row(
                    &keys.ticket,
                    seal(&keys.ticket, &ledger.fingerprint),
                    published_at,
                    published_at,
                ),
                usage(),
            ]
        } else if snapshot >= 2 && request.success == [get(&keys.object), get(USAGE)] {
            vec![
                row(
                    &keys.object,
                    seal(&keys.object, &ledger.fingerprint),
                    published_at,
                    published_at,
                ),
                usage(),
            ]
        } else if pending && request.success.len() == 1 {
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
                &keys.ticket,
                seal(&keys.ticket, &ledger.fingerprint),
                published_at,
                published_at,
            )]
        } else {
            return Err(bad());
        };
        Ok(RepairTransactionReply {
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
        revision: AtomicI64::new(1),
        unexpected: AtomicUsize::new(0),
        first: BlobKeys::new(blob),
        followup: OnceLock::new(),
        gates: send,
        recovery: OnceLock::new(),
        polled_empty: Notify::new(),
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
    slots::persistent_outage([0, 1, 2]).await;
}

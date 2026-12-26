use super::{
    super::{Authority, Placement, connect, rotation, wave::Waves},
    *,
};
use crate::{
    incoming::REPLICA,
    wire::google::bytestream::{
        QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
        WriteResponse,
        byte_stream_client::ByteStreamClient,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use api::{
    batch_update_blobs_request::Request as Put,
    content_addressable_storage_server::ContentAddressableStorageServer,
};
use std::{
    net::Ipv4Addr,
    sync::{Arc, Mutex},
};
use tokio::{net::TcpListener, sync::Notify, task::JoinSet, time::sleep};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Streaming,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint, Server},
};

#[path = "live_write_tests/replacement.rs"]
mod replacement;

const STAYS: &[u8] = b"bridge-d";
const MOVES: &[u8] = b"bridge-a";
const REJECTED: &[u8] = b"bridge-b";
const PERMANENT: &[u8] = b"bridge-c";

#[derive(Clone, Copy)]
enum Fault {
    None,
    RejectItem,
    WrongDigest,
    BadStatus,
    FailRpc,
    WrongSize,
    WrongMember,
    WrongItemMember,
    TransientItems(Code),
    StallUpload,
    UploadWrongMember,
    UploadResourceExhausted,
    SlowLookup,
    ReadMissing,
}

#[derive(Clone, Copy)]
enum Proof {
    Complete,
    Missing,
    Incomplete,
    WrongSize,
    Unavailable,
}

#[derive(Debug, PartialEq)]
enum Visit {
    Batch(usize, Vec<Put>),
    Upload(usize, WriteRequest),
    Lookup(usize, Vec<api::Digest>),
    Status(usize, String),
    Read(usize, String),
}

#[derive(Clone)]
struct Owner {
    member: usize,
    identity: MetadataValue<Ascii>,
    visits: Arc<Mutex<Vec<Visit>>>,
    fault: Fault,
    proof: Arc<Mutex<[Proof; 2]>>,
    upload_gate: Option<Arc<Notify>>,
}

impl Owner {
    fn record(&self, visit: Visit) -> Result<(), Status> {
        let mut visits = self.visits.lock().unwrap();
        if visits.len() == 12 {
            return Err(Status::internal("fixture visit limit"));
        }
        visits.push(visit);
        Ok(())
    }

    fn check_pin<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let mut pins = request.metadata().get_all(REPLICA).iter();
        if pins.next() != Some(&self.identity) || pins.next().is_some() {
            return Err(Status::failed_precondition("wrong fixture replica pin"));
        }
        Ok(())
    }

    fn proof(&self) -> Proof {
        if self.member % 3 == 2 {
            self.proof.lock().unwrap()[self.member / 3]
        } else {
            Proof::Complete
        }
    }

    async fn delay_lookup(&self) {
        if matches!(self.fault, Fault::SlowLookup) {
            sleep(Duration::from_millis(2700)).await;
        }
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Owner {
    async fn find_missing_blobs(
        &self,
        request: Request<api::FindMissingBlobsRequest>,
    ) -> Result<Response<api::FindMissingBlobsResponse>, Status> {
        self.check_pin(&request)?;
        let request = request.into_inner();
        assert!(request.instance_name.is_empty());
        assert_eq!(request.digest_function, 1);
        let moving = put(MOVES).digest.unwrap();
        let requested_moving = request.blob_digests.contains(&moving);
        self.record(Visit::Lookup(self.member, request.blob_digests))?;
        self.delay_lookup().await;
        let missing_blob_digests = match self.proof() {
            Proof::Missing if requested_moving => vec![moving],
            Proof::WrongSize if requested_moving => vec![api::Digest {
                size_bytes: moving.size_bytes + 1,
                ..moving
            }],
            Proof::Unavailable => return Err(Status::unavailable("fixture lookup unavailable")),
            _ => vec![],
        };
        Ok(Response::new(api::FindMissingBlobsResponse {
            missing_blob_digests,
        }))
    }

    async fn batch_update_blobs(
        &self,
        request: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        self.check_pin(&request)?;
        let request = request.into_inner();
        assert!(request.instance_name.is_empty());
        assert_eq!(request.digest_function, 1);
        let writes = request.requests;
        let mut responses: Vec<_> = writes
            .iter()
            .map(|put| {
                let code = match (self.fault, put.data.as_slice()) {
                    (Fault::RejectItem, REJECTED) => Some(Code::ResourceExhausted),
                    (Fault::TransientItems(code), REJECTED) => Some(code),
                    (Fault::TransientItems(_), PERMANENT) => Some(Code::DataLoss),
                    _ => None,
                };
                WriteItem {
                    digest: put.digest.clone(),
                    status: code.map(|code| crate::rpc::Status {
                        code: code as i32,
                        ..Default::default()
                    }),
                }
            })
            .collect();
        self.record(Visit::Batch(self.member, writes))?;
        match self.fault {
            Fault::FailRpc => return Err(Status::unavailable("destination unavailable")),
            Fault::WrongDigest => responses[0].digest.as_mut().unwrap().size_bytes += 1,
            Fault::WrongItemMember => {
                responses[0].status = Some(crate::rpc::Status {
                    code: Code::Unavailable as i32,
                    message: "wrong storage member".to_owned(),
                    ..Default::default()
                });
            }
            Fault::BadStatus => {
                responses[0].status = Some(crate::rpc::Status {
                    code: 100,
                    ..Default::default()
                });
            }
            _ => {}
        }
        Ok(Response::new(api::BatchUpdateBlobsResponse { responses }))
    }
}

#[tonic::async_trait]
impl ByteStream for Owner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<tonic::codegen::BoxStream<ReadResponse>>, Status> {
        self.check_pin(&request)?;
        let request = request.into_inner();
        let (key, size) = crate::bytestream::resource(&request.resource_name, false)?;
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        self.record(Visit::Read(self.member, request.resource_name))?;
        if matches!(self.fault, Fault::ReadMissing)
            || key != <[u8; 32]>::from(Sha256::digest(MOVES))
            || size != MOVES.len() as u64
        {
            return Err(Status::not_found("fixture missing action dependency"));
        }
        Ok(Response::new(Box::pin(tokio_stream::iter([Ok(
            ReadResponse {
                data: Bytes::from_static(MOVES),
            },
        )]))))
    }

    async fn query_write_status(
        &self,
        request: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        self.check_pin(&request)?;
        let name = request.into_inner().resource_name;
        let (key, size) = crate::bytestream::resource(&name, true)?;
        self.record(Visit::Status(self.member, name))?;
        self.delay_lookup().await;
        let mut reply = QueryWriteStatusResponse {
            complete: true,
            committed_size: size as i64,
        };
        if key == <[u8; 32]>::from(Sha256::digest(MOVES)) {
            match self.proof() {
                Proof::Complete => {}
                Proof::Missing => return Err(Status::not_found("fixture upload absent")),
                Proof::Incomplete => reply.complete = false,
                Proof::WrongSize => reply.committed_size -= 1,
                Proof::Unavailable => {
                    return Err(Status::unavailable("fixture status unavailable"));
                }
            }
        }
        Ok(Response::new(reply))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        self.check_pin(&request)?;
        let mut frames = request.into_inner();
        let frame = frames.message().await?.expect("fixture upload frame");
        assert_eq!((frame.write_offset, frame.finish_write), (0, true));
        assert!(frames.message().await?.is_none());
        let size = frame.data.len() as i64;
        self.record(Visit::Upload(self.member, frame))?;
        if let Some(gate) = &self.upload_gate {
            // Only return the hard response when the first target has entered
            // its stalled or capacity-refused upload.
            match self.member {
                3 => gate.notify_one(),
                4 => gate.notified().await,
                _ => {}
            }
        }
        match self.fault {
            Fault::FailRpc => Err(Status::unavailable("destination unavailable")),
            Fault::StallUpload => std::future::pending().await,
            Fault::UploadWrongMember => Err(Status::unavailable(crate::incoming::WRONG_MEMBER)),
            Fault::UploadResourceExhausted => {
                Err(Status::resource_exhausted("fixture target upload capacity"))
            }
            Fault::WrongSize => Ok(Response::new(WriteResponse {
                committed_size: size - 1,
            })),
            _ => Ok(Response::new(WriteResponse {
                committed_size: size,
            })),
        }
    }
}

struct Fixture {
    servers: JoinSet<()>,
    visits: Arc<Mutex<Vec<Visit>>>,
    router: Cluster,
    proof: Arc<Mutex<[Proof; 2]>>,
    _action_dir: Option<crate::cas_dir::Dir>,
}

impl Fixture {
    async fn start(fault: Fault) -> Self {
        Self::start_with(false, Fault::None, (5, fault)).await
    }

    async fn start_with(two_ack: bool, source_fault: Fault, target: (usize, Fault)) -> Self {
        let mut faults = [Fault::None; 6];
        faults[2] = source_fault;
        faults[target.0] = target.1;
        Self::start_layout(two_ack, faults, None, None).await
    }

    async fn parallel(faults: [Fault; 6], synchronize_uploads: bool) -> Self {
        Self::start_layout(
            true,
            faults,
            Some(Arc::new(Waves::default())),
            synchronize_uploads.then(|| Arc::new(Notify::new())),
        )
        .await
    }

    async fn start_layout(
        two_ack: bool,
        faults: [Fault; 6],
        waves: Option<Arc<Waves>>,
        upload_gate: Option<Arc<Notify>>,
    ) -> Self {
        let visits = Arc::new(Mutex::new(Vec::new()));
        let proof = Arc::new(Mutex::new([Proof::Complete; 2]));
        let mut servers = JoinSet::new();
        let mut ports = [[0; 3]; 2];
        for (member, port) in ports.iter_mut().flatten().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let fault = faults[member];
            let id = if matches!(fault, Fault::WrongMember) {
                77
            } else {
                member as u8 + 1
            };
            let identity = crate::incoming::member_header(&[id; 32]);
            let owner = Owner {
                member,
                identity: identity.to_str().unwrap().parse().unwrap(),
                visits: Arc::clone(&visits),
                fault,
                proof: Arc::clone(&proof),
                upload_gate: upload_gate.clone(),
            };
            servers.spawn(async move {
                Server::builder()
                    .layer(crate::incoming::AdmissionLayer::new(Some(identity)))
                    .add_service(ContentAddressableStorageServer::new(owner.clone()))
                    .add_service(ByteStreamServer::new(owner))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .expect("bridge fixture owner");
            });
        }
        let mut peers = connect(ports.into()).unwrap();
        for (member, peer) in peers.iter_mut().flatten().enumerate() {
            peer.replica = Some(crate::incoming::member_header(&[member as u8 + 1; 32]));
        }
        let initial = Placement::initial(1).unwrap();
        let expanded = initial.append(1).unwrap();
        // Fixed vectors from an independent ranking of all 65,536 buckets.
        for (payload, group) in [(STAYS, 0), (MOVES, 1), (REJECTED, 1), (PERMANENT, 1)] {
            let key = Sha256::digest(payload).into();
            assert_eq!(expanded.route(&key), group);
        }
        let action_dir = two_ack.then(crate::cas_dir::Dir::new);
        let actions = match &action_dir {
            Some(dir) => Authority::Local(crate::Cache::new(
                crate::Store::open(&dir.0, 16 << 20, 1024, 4096).unwrap(),
            )),
            None => Authority::Remote(Arc::new(peers[0][0].clone())),
        };
        let staging = Cluster {
            shards: Arc::new(peers.clone()),
            actions,
            staging: None,
            ledger_generation: None,
            debt: None,
            tolerate_one: two_ack,
            early_fallback: false,
            local_verify: false,
            spool: None,
            ram: None,
            proofs: Arc::default(),
            waves,
            rotation: Arc::new(rotation::Rotation::new(2)),
            placement: Arc::new(expanded),
            metrics: None,
        };
        let router = Cluster {
            shards: Arc::new(vec![peers.remove(0)]),
            rotation: Arc::new(rotation::Rotation::new(1)),
            placement: Arc::new(initial),
            staging: Some(super::super::live::Bridge::new(staging.clone())),
            ..staging
        };
        Self {
            servers,
            visits,
            router,
            proof,
            _action_dir: action_dir,
        }
    }

    async fn batch(&self, requests: Vec<Put>) -> Result<Vec<WriteItem>, Status> {
        let response = timeout_at(
            Instant::now() + Duration::from_secs(8),
            self.router
                .batch_update_blobs(Request::new(api::BatchUpdateBlobsRequest {
                    digest_function: 1,
                    requests,
                    ..Default::default()
                })),
        )
        .await
        .expect("bridge batch deadline")?;
        Ok(response.into_inner().responses)
    }

    async fn bytestream(&mut self) -> ByteStreamClient<Channel> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = self.router.clone();
        self.servers.spawn(async move {
            Server::builder()
                .add_service(ByteStreamServer::new(router))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .expect("bridge fixture ingress");
        });
        let channel = Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(8))
            .connect()
            .await
            .expect("bridge fixture connection");
        ByteStreamClient::new(channel)
    }

    async fn missing(&self, digests: &[api::Digest]) -> Result<Vec<api::Digest>, Status> {
        let response = timeout_at(
            Instant::now() + Duration::from_secs(8),
            self.router
                .find_missing_blobs(Request::new(api::FindMissingBlobsRequest {
                    blob_digests: digests.to_vec(),
                    digest_function: 1,
                    ..Default::default()
                })),
        )
        .await
        .expect("bridge presence deadline")?;
        Ok(response.into_inner().missing_blob_digests)
    }

    fn check_visits(&self, expected: Vec<Visit>) {
        assert_eq!(self.take_visits(), expected);
    }

    fn take_visits(&self) -> Vec<Visit> {
        std::mem::take(&mut *self.visits.lock().unwrap())
    }

    fn check_unordered_visits(&self, expected: impl Fn(usize) -> Visit) {
        let visits = self.take_visits();
        assert_eq!(visits.len(), 6, "{visits:?}");
        for member in 0..6 {
            assert!(visits.contains(&expected(member)), "{visits:?}");
        }
    }

    fn check_debt(&self, blobs: &[&[u8]]) {
        let actions = self.router.local_actions().unwrap();
        let backend = actions.store.read().unwrap();
        let crate::Backend::Standard(store) = &*backend else {
            panic!("expected a standard action store");
        };
        let mut expected: Vec<([u8; 32], u64)> = blobs
            .iter()
            .map(|bytes| (Sha256::digest(bytes).into(), bytes.len() as u64))
            .collect();
        expected.sort_unstable();
        assert_eq!(store.pending_repairs(None).unwrap(), expected);
    }

    async fn finish(mut self, expected: Vec<Visit>) {
        tokio::time::timeout(Duration::from_secs(2), self.servers.shutdown())
            .await
            .expect("stop bridge fixture servers");
        self.check_visits(expected);
    }
}

fn put(data: &[u8]) -> Put {
    Put {
        digest: Some(api::Digest {
            hash: format!("{:x}", Sha256::digest(data)),
            size_bytes: data.len() as i64,
        }),
        data: data.to_vec(),
        ..Default::default()
    }
}

fn upload_frame(data: &[u8]) -> WriteRequest {
    let digest = put(data).digest.unwrap();
    WriteRequest {
        resource_name: format!("uploads/bridge/blobs/{}/{}", digest.hash, digest.size_bytes),
        finish_write: true,
        data: data.to_vec(),
        ..Default::default()
    }
}

#[tokio::test]
async fn destination_batch_results_filter_source_positions_without_reordering() {
    let fixture = Fixture::start(Fault::RejectItem).await;
    let [stay, moves, rejected] = [STAYS, MOVES, REJECTED].map(put);
    let mut invalid = moves.clone();
    invalid.data[0] ^= 1;
    let result = fixture
        .batch(vec![
            stay.clone(),
            rejected.clone(),
            moves.clone(),
            invalid,
            moves.clone(),
        ])
        .await
        .unwrap();
    assert_eq!(result.len(), 5);
    for ((item, put), expected) in result
        .into_iter()
        .zip([&stay, &rejected, &moves, &moves, &moves])
        .zip([
            Code::Ok,
            Code::ResourceExhausted,
            Code::Ok,
            Code::InvalidArgument,
            Code::Ok,
        ])
    {
        assert_eq!(item.digest, put.digest);
        assert_eq!(code(item.status.as_ref()), expected);
    }
    let expected = (3..6)
        .map(|i| Visit::Batch(i, vec![rejected.clone(), moves.clone(), moves.clone()]))
        .chain((0..3).map(|i| Visit::Batch(i, vec![stay.clone(), moves.clone(), moves.clone()])))
        .collect();
    fixture.finish(expected).await;
}

#[tokio::test]
async fn destination_batch_fatal_or_malformed_reply_prevents_source_dispatch() {
    for (fault, expected) in [
        (Fault::FailRpc, Code::Unavailable),
        (Fault::WrongDigest, Code::DataLoss),
        (Fault::BadStatus, Code::DataLoss),
    ] {
        let fixture = Fixture::start(fault).await;
        let moves = put(MOVES);
        let error = fixture.batch(vec![moves.clone()]).await.unwrap_err();
        assert_eq!(error.code(), expected);
        let stay = put(STAYS);
        let [reply]: [WriteItem; 1] = fixture
            .batch(vec![stay.clone()])
            .await
            .unwrap()
            .try_into()
            .unwrap();
        assert_eq!(reply.digest, stay.digest);
        assert_eq!(code(reply.status.as_ref()), Code::Ok);
        fixture
            .finish(
                (3..6)
                    .map(|i| Visit::Batch(i, vec![moves.clone()]))
                    .chain((0..3).map(|i| Visit::Batch(i, vec![stay.clone()])))
                    .collect(),
            )
            .await;
    }
}

#[tokio::test]
async fn bytestream_moving_upload_reaches_all_destinations_before_source() {
    let mut fixture = Fixture::start(Fault::None).await;
    let mut client = fixture.bytestream().await;
    let moving = upload_frame(MOVES);
    let staying = upload_frame(STAYS);
    for frame in [&moving, &staying] {
        let reply = client
            .write(tokio_stream::iter([frame.clone()]))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.committed_size, frame.data.len() as i64);
    }
    let expected = (3..6)
        .chain(0..3)
        .map(|i| Visit::Upload(i, moving.clone()))
        .chain((0..3).map(|i| Visit::Upload(i, staying.clone())))
        .collect();
    fixture.finish(expected).await;
}

#[tokio::test]
async fn bytestream_invalid_destination_acknowledgement_prevents_source_dispatch() {
    let mut fixture = Fixture::start(Fault::WrongSize).await;
    let mut client = fixture.bytestream().await;
    let frame = upload_frame(MOVES);
    let error = client
        .write(tokio_stream::iter([frame.clone()]))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::DataLoss);
    let staying = upload_frame(STAYS);
    let reply = client
        .write(tokio_stream::iter([staying.clone()]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.committed_size, staying.data.len() as i64);
    fixture
        .finish(
            (3..6)
                .map(|i| Visit::Upload(i, frame.clone()))
                .chain((0..3).map(|i| Visit::Upload(i, staying.clone())))
                .collect(),
        )
        .await;
}

#[tokio::test]
async fn expired_live_deadline_rejects_dispatch_and_cancels_pending_work() {
    let expired = Instant::now();
    assert_eq!(
        check_live_write_time(Some(expired)).unwrap_err().code(),
        Code::DeadlineExceeded
    );
    let pending = std::future::pending::<Result<(), Status>>();
    assert_eq!(
        live_write(expired, pending).await.unwrap_err().code(),
        Code::DeadlineExceeded
    );
}

#[tokio::test]
async fn live_status_requires_complete_exact_destination_receipts_for_moving_uploads() {
    let mut fixture = Fixture::start(Fault::None).await;
    let mut client = fixture.bytestream().await;
    let moving = QueryWriteStatusRequest {
        resource_name: upload_frame(MOVES).resource_name,
    };
    for (proof, expected) in [
        (Proof::Missing, Code::NotFound),
        (Proof::Incomplete, Code::NotFound),
        (Proof::WrongSize, Code::DataLoss),
        (Proof::Unavailable, Code::Unavailable),
        (Proof::Complete, Code::Ok),
    ] {
        fixture.proof.lock().unwrap()[1] = proof;
        let response = client.query_write_status(moving.clone()).await;
        if expected == Code::Ok {
            let reply = response.unwrap().into_inner();
            assert!(reply.complete);
            assert_eq!(reply.committed_size, MOVES.len() as i64);
        } else {
            let error =
                response.expect_err("old-only completion must not acknowledge a moving upload");
            assert_eq!(error.code(), expected, "{error}");
        }
        fixture.check_visits(
            (0..6)
                .map(|i| Visit::Status(i, moving.resource_name.clone()))
                .collect(),
        );
    }

    fixture.proof.lock().unwrap()[1] = Proof::Unavailable;
    let staying = QueryWriteStatusRequest {
        resource_name: upload_frame(STAYS).resource_name,
    };
    let reply = client
        .query_write_status(staying.clone())
        .await
        .unwrap()
        .into_inner();
    assert!(reply.complete);
    assert_eq!(reply.committed_size, STAYS.len() as i64);
    fixture
        .finish(
            (0..3)
                .map(|i| Visit::Status(i, staying.resource_name.clone()))
                .collect(),
        )
        .await;
}

#[tokio::test]
async fn live_presence_checks_only_moving_digests_and_preserves_missing_duplicates() {
    let fixture = Fixture::start(Fault::None).await;
    let moving = put(MOVES).digest.unwrap();
    let staying = put(STAYS).digest.unwrap();
    let query = [moving.clone(), staying.clone(), moving.clone()];
    let destination_query = vec![moving.clone(), moving.clone()];
    let source_visits = || (0..3).map(|i| Visit::Lookup(i, query.to_vec()));
    let all_visits = || {
        source_visits()
            .chain((3..6).map(|i| Visit::Lookup(i, destination_query.clone())))
            .collect()
    };

    fixture.proof.lock().unwrap()[1] = Proof::Missing;
    assert_eq!(fixture.missing(&query).await.unwrap(), destination_query);
    fixture.check_visits(all_visits());

    for (proof, expected) in [
        (Proof::WrongSize, Code::DataLoss),
        (Proof::Unavailable, Code::Unavailable),
    ] {
        fixture.proof.lock().unwrap()[1] = proof;
        assert_eq!(fixture.missing(&query).await.unwrap_err().code(), expected);
        fixture.check_visits(all_visits());
    }
    fixture.proof.lock().unwrap()[1] = Proof::Complete;
    assert!(fixture.missing(&query).await.unwrap().is_empty());
    fixture.check_visits(all_visits());

    // A key already absent at the source cannot become present through a
    // successful destination lookup. A stationary key only needs the source.
    *fixture.proof.lock().unwrap() = [Proof::Missing, Proof::Unavailable];
    assert_eq!(fixture.missing(&query).await.unwrap(), destination_query);
    fixture.check_visits(source_visits().collect());
    assert!(
        fixture
            .missing(std::slice::from_ref(&staying))
            .await
            .unwrap()
            .is_empty()
    );
    fixture
        .finish(
            (0..3)
                .map(|i| Visit::Lookup(i, vec![staying.clone()]))
                .collect(),
        )
        .await;
}

#[tokio::test]
async fn quorum_batch_falls_back_for_transient_items_only_and_records_original_debt() {
    for transient in [
        Code::Unavailable,
        Code::DeadlineExceeded,
        Code::ResourceExhausted,
    ] {
        let fixture =
            Fixture::start_with(true, Fault::FailRpc, (4, Fault::TransientItems(transient))).await;
        let [stay, moves, rejected, permanent] = [STAYS, MOVES, REJECTED, PERMANENT].map(put);
        let mut invalid_duplicate = rejected.clone();
        invalid_duplicate.data[0] ^= 1;
        let input = [
            rejected.clone(),
            stay.clone(),
            invalid_duplicate,
            permanent.clone(),
            moves.clone(),
            rejected.clone(),
        ];
        let replies = fixture.batch(input.to_vec()).await.unwrap();
        assert_eq!(replies.len(), input.len());
        let outcomes = [
            Code::Ok,
            Code::Ok,
            Code::InvalidArgument,
            Code::DataLoss,
            Code::Ok,
            Code::Ok,
        ];
        for ((reply, put), expected) in replies.iter().zip(input).zip(outcomes) {
            assert_eq!(reply.digest, put.digest);
            assert_eq!(
                code(reply.status.as_ref()),
                expected,
                "{transient:?}: {reply:?}"
            );
        }
        // The failed target positions are absent from the third target
        // request. Only transient ones reappear at the original owners.
        let full_target = vec![rejected.clone(), permanent, moves.clone(), rejected.clone()];
        let valid_source = vec![rejected.clone(), stay, moves.clone(), rejected];
        let visits = [
            Visit::Batch(3, full_target.clone()),
            Visit::Batch(4, full_target),
            Visit::Batch(5, vec![moves]),
        ]
        .into_iter()
        .chain((0..3).map(|i| Visit::Batch(i, valid_source.clone())))
        .collect();
        // The original third owner also refused. Its debt must contain only
        // acknowledged keys, once per digest even for valid duplicates.
        fixture.check_debt(&[STAYS, MOVES, REJECTED]);
        fixture.finish(visits).await;
    }
}

#[tokio::test]
async fn quorum_bytestream_survives_destination_refusal_or_stall_on_the_original_quorum() {
    for fault in [Fault::FailRpc, Fault::StallUpload] {
        let mut fixture = Fixture::start_with(true, Fault::FailRpc, (5, fault)).await;
        let mut client = fixture.bytestream().await;
        let frame = upload_frame(MOVES);
        let reply = timeout_at(
            Instant::now() + Duration::from_secs(6),
            client.write(tokio_stream::iter([frame.clone()])),
        )
        .await
        .expect("a stalled destination must leave time for the source")
        .expect("the original two acknowledgements and debt suffice")
        .into_inner();
        assert_eq!(reply.committed_size, frame.data.len() as i64);
        fixture.check_debt(&[MOVES]);
        fixture
            .finish(
                (3..6)
                    .chain(0..3)
                    .map(|i| Visit::Upload(i, frame.clone()))
                    .collect(),
            )
            .await;
    }
}

#[tokio::test]
async fn quorum_batch_rejects_wrong_member_and_malformed_reply_without_touching_source() {
    for (fault, expected_code, expected_message, end) in [
        (
            Fault::WrongMember,
            Code::Unavailable,
            "wrong storage member",
            5,
        ),
        (
            Fault::WrongItemMember,
            Code::Unavailable,
            "wrong storage member",
            6,
        ),
        (
            Fault::WrongDigest,
            Code::DataLoss,
            "inconsistent replica response",
            6,
        ),
        (
            Fault::BadStatus,
            Code::DataLoss,
            "inconsistent replica response",
            6,
        ),
    ] {
        let fixture = Fixture::start_with(true, Fault::None, (5, fault)).await;
        let moves = put(MOVES);
        let error = fixture.batch(vec![moves.clone()]).await.unwrap_err();
        assert_eq!(error.code(), expected_code);
        assert_eq!(error.message(), expected_message);
        fixture.check_debt(&[]);
        fixture
            .finish(
                (3..end)
                    .map(|i| Visit::Batch(i, vec![moves.clone()]))
                    .collect(),
            )
            .await;
    }
}

#[tokio::test]
async fn quorum_bytestream_rejects_wrong_member_and_bad_ack_without_touching_source() {
    for (fault, expected_code, expected_message, end) in [
        (
            Fault::WrongMember,
            Code::Unavailable,
            "wrong storage member",
            5,
        ),
        (
            Fault::WrongSize,
            Code::DataLoss,
            "unexpected replica acknowledgement",
            6,
        ),
    ] {
        let mut fixture = Fixture::start_with(true, Fault::None, (5, fault)).await;
        let mut client = fixture.bytestream().await;
        let frame = upload_frame(MOVES);
        let error = client
            .write(tokio_stream::iter([frame.clone()]))
            .await
            .unwrap_err();
        assert_eq!(error.code(), expected_code);
        assert_eq!(error.message(), expected_message);
        fixture.check_debt(&[]);
        fixture
            .finish((3..end).map(|i| Visit::Upload(i, frame.clone())).collect())
            .await;
    }
}

async fn mixed_upload_fails_without_source_writes(first: Fault, hard: Fault, expected: Status) {
    let mut fixture = Fixture::parallel(
        [
            Fault::None,
            Fault::None,
            Fault::None,
            first,
            hard,
            Fault::None,
        ],
        true,
    )
    .await;
    let frame = upload_frame(MOVES);
    let mut client = fixture.bytestream().await;
    let reply = timeout_at(
        Instant::now() + Duration::from_secs(5),
        client.write(tokio_stream::iter([frame.clone()])),
    )
    .await
    .expect("mixed upload finishes within the foreground budget");
    let visits = fixture.take_visits();
    assert!(
        visits.contains(&Visit::Upload(3, frame.clone())),
        "{visits:?}"
    );
    assert!(visits.contains(&Visit::Upload(4, frame)), "{visits:?}");
    assert!(
        visits
            .iter()
            .all(|visit| matches!(visit, Visit::Upload(member, _) if *member >= 3)),
        "the original group received writes after a hard destination response: {visits:?}"
    );
    let error = reply.expect_err("the hard destination response must fail the upload");
    assert_eq!(error.code(), expected.code());
    assert_eq!(error.message(), expected.message());
    fixture.check_debt(&[]);
    fixture.finish(vec![]).await;
}

#[tokio::test]
async fn quorum_parallel_upload_preserves_wrong_member_while_another_peer_stalls() {
    mixed_upload_fails_without_source_writes(
        Fault::StallUpload,
        Fault::UploadWrongMember,
        Status::unavailable(crate::incoming::WRONG_MEMBER),
    )
    .await;
}

#[tokio::test]
async fn quorum_parallel_upload_preserves_bad_ack_while_another_peer_stalls() {
    mixed_upload_fails_without_source_writes(
        Fault::StallUpload,
        Fault::WrongSize,
        Status::data_loss("unexpected replica acknowledgement"),
    )
    .await;
}

#[tokio::test]
async fn quorum_parallel_upload_prioritizes_hard_response_over_capacity_refusal() {
    mixed_upload_fails_without_source_writes(
        Fault::UploadResourceExhausted,
        Fault::WrongSize,
        Status::data_loss("unexpected replica acknowledgement"),
    )
    .await;
}

#[tokio::test]
async fn quorum_parallel_upload_with_only_a_stall_can_still_fall_back() {
    let mut faults = [Fault::None; 6];
    faults[2] = Fault::FailRpc;
    faults[3] = Fault::StallUpload;
    let mut fixture = Fixture::parallel(faults, false).await;
    let mut client = fixture.bytestream().await;
    let frame = upload_frame(MOVES);
    let reply = timeout_at(
        Instant::now() + Duration::from_secs(5),
        client.write(tokio_stream::iter([frame.clone()])),
    )
    .await
    .expect("the destination stall leaves time for original quorum")
    .expect("an otherwise healthy wave permits fallback")
    .into_inner();
    assert_eq!(reply.committed_size, frame.data.len() as i64);
    fixture.check_debt(&[MOVES]);
    fixture.check_unordered_visits(|member| Visit::Upload(member, frame.clone()));
    fixture.finish(vec![]).await;
}

#[tokio::test]
async fn quorum_presence_uses_remaining_lookup_budget_after_a_slow_source() {
    let mut faults = [Fault::None; 6];
    faults[2] = Fault::SlowLookup;
    let fixture = Fixture::parallel(faults, false).await;
    let digest = put(MOVES).digest.unwrap();
    let missing = timeout_at(
        Instant::now() + Duration::from_secs(5),
        fixture.missing(std::slice::from_ref(&digest)),
    )
    .await
    .expect("both placements fit in the lookup budget")
    .unwrap();
    assert!(missing.is_empty());
    fixture.check_unordered_visits(|member| Visit::Lookup(member, vec![digest.clone()]));
    fixture.finish(vec![]).await;
}

#[tokio::test]
async fn quorum_write_status_uses_remaining_lookup_budget_after_a_slow_source() {
    let mut faults = [Fault::None; 6];
    faults[2] = Fault::SlowLookup;
    let mut fixture = Fixture::parallel(faults, false).await;
    let mut client = fixture.bytestream().await;
    let frame = upload_frame(MOVES);
    let status = QueryWriteStatusRequest {
        resource_name: frame.resource_name,
    };
    let reply = timeout_at(
        Instant::now() + Duration::from_secs(5),
        client.query_write_status(status.clone()),
    )
    .await
    .expect("both placements fit in the write status budget")
    .unwrap()
    .into_inner();
    assert!(reply.complete);
    assert_eq!(reply.committed_size, frame.data.len() as i64);
    fixture.check_unordered_visits(|member| Visit::Status(member, status.resource_name.clone()));
    fixture.finish(vec![]).await;
}

#[tokio::test]
async fn quorum_status_and_presence_do_not_confirm_old_only_bytes_during_copy() {
    let mut fixture = Fixture::start_with(true, Fault::None, (5, Fault::None)).await;
    let mut client = fixture.bytestream().await;
    let moving = put(MOVES).digest.unwrap();
    let status = QueryWriteStatusRequest {
        resource_name: upload_frame(MOVES).resource_name,
    };
    let visits = || {
        (0..6)
            .map(|i| Visit::Lookup(i, vec![moving.clone()]))
            .chain((0..6).map(|i| Visit::Status(i, status.resource_name.clone())))
            .collect()
    };

    fixture.proof.lock().unwrap()[1] = Proof::Missing;
    assert_eq!(
        fixture
            .missing(std::slice::from_ref(&moving))
            .await
            .unwrap()
            .as_slice(),
        std::slice::from_ref(&moving)
    );
    let error = client.query_write_status(status.clone()).await.unwrap_err();
    assert_eq!(error.code(), Code::NotFound);
    fixture.check_visits(visits());

    fixture.proof.lock().unwrap()[1] = Proof::Complete;
    assert!(
        fixture
            .missing(std::slice::from_ref(&moving))
            .await
            .unwrap()
            .is_empty()
    );
    let response = client
        .query_write_status(status.clone())
        .await
        .unwrap()
        .into_inner();
    assert!(response.complete);
    assert_eq!(response.committed_size, moving.size_bytes);

    fixture.check_debt(&[]);
    fixture.finish(visits()).await;
}

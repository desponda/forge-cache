#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
//! Wire oracle for the authority's opt-in local verification protocol.
//! Run with cargo test --locked --offline --test verify_protocol in native/service.

#[allow(dead_code)] // Only the shared authority lifecycle is used here.
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Generated upstream bindings.
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use forge_service::store::Store;
use http_body_util::StreamBody;
use hyper::{HeaderMap, Response as HttpResponse, body::Frame, header::HeaderValue};
use prost::{Message, bytes::Bytes};
use sha2::{Digest as _, Sha256};
use std::{
    net::Ipv4Addr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    net::TcpListener,
    task::{JoinSet, spawn_blocking},
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Request, Response, Status,
    body::Body,
    codegen::BoxStream,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint, Server},
};
use tower::util::MapResponseLayer;
use wire::{
    build::bazel::remote::execution::v2::{
        ActionResult, Digest, GetActionResultRequest, GetCapabilitiesRequest, OutputFile,
        ServerCapabilities, UpdateActionResultRequest,
        action_cache_client::ActionCacheClient,
        capabilities_server::{Capabilities, CapabilitiesServer},
    },
    forge::migration::v1::{
        Entry,
        content_verifier_server::{ContentVerifier, ContentVerifierServer},
    },
    google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_client::ByteStreamClient,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};

const PIN: &str = "x-forge-static-replica-v1";
const FIXTURE_WIRE: &str = "x-forge-fixture-wire-fault";
const DEPENDENCY: &[u8] = b"shared action output and logs";
const ACTION: &[u8] = b"stable verification fixture action key";
const CAS_CONTROL: &[u8] = b"ordinary ByteStream control object";
const RPC_LIMIT: Duration = Duration::from_secs(8);
const CLEANUP_LIMIT: Duration = Duration::from_secs(2);

fn sha(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn digest(bytes: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn resource(bytes: &[u8]) -> String {
    format!("blobs/{:x}/{}", Sha256::digest(bytes), bytes.len())
}

fn action(exit_code: i32) -> ActionResult {
    let output = digest(DEPENDENCY);
    ActionResult {
        exit_code,
        output_files: vec![OutputFile {
            path: "output".into(),
            digest: Some(output.clone()),
            ..Default::default()
        }],
        stdout_digest: Some(output.clone()),
        stderr_digest: Some(output),
        ..Default::default()
    }
}

#[derive(Clone, Copy, Debug)]
enum Reply {
    Valid,
    WrongSize,
    WrongDigest,
    MissingIdentity,
    DuplicateIdentity,
    WrongIdentity,
    NotFound,
    Unavailable,
    Unimplemented,
    Wire(WireFault),
}

#[derive(Clone, Copy, Debug)]
enum WireFault {
    LateMiss,
    ConflictingSecondEntry,
    DuplicateTrailerPin,
    CorrectedTrailerPin,
    InitialOkStatusWithData,
}

impl WireFault {
    const ALL: [Self; 5] = [
        Self::LateMiss,
        Self::ConflictingSecondEntry,
        Self::DuplicateTrailerPin,
        Self::CorrectedTrailerPin,
        Self::InitialOkStatusWithData,
    ];

    fn marker(self) -> &'static str {
        match self {
            Self::LateMiss => "late-miss",
            Self::ConflictingSecondEntry => "conflicting-entry",
            Self::DuplicateTrailerPin => "duplicate-trailer-pin",
            Self::CorrectedTrailerPin => "corrected-trailer-pin",
            Self::InitialOkStatusWithData => "initial-ok-status",
        }
    }
}

fn entry_frame(entry: &Entry) -> Frame<Bytes> {
    let mut bytes = vec![0]; // Uncompressed gRPC message flag.
    let length = u32::try_from(entry.encoded_len()).unwrap();
    bytes.extend(length.to_be_bytes());
    entry.encode(&mut bytes).unwrap();
    Frame::data(Bytes::from(bytes))
}

fn malformed_wire(mut response: HttpResponse<Body>) -> HttpResponse<Body> {
    let Some(marker) = response.headers_mut().remove(FIXTURE_WIRE) else {
        return response;
    };
    let fault = WireFault::ALL
        .into_iter()
        .find(|fault| marker == fault.marker())
        .expect("known wire fault marker");
    let mut entry = Entry {
        digest: sha(DEPENDENCY).to_vec(),
        size: DEPENDENCY.len() as u64,
    };
    let mut frames = vec![Ok::<_, Status>(entry_frame(&entry))];
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));
    match fault {
        WireFault::LateMiss => {
            trailers.insert("grpc-status", HeaderValue::from_static("5"));
        }
        WireFault::ConflictingSecondEntry => {
            entry.size += 1;
            frames.push(Ok(entry_frame(&entry)));
        }
        WireFault::DuplicateTrailerPin | WireFault::CorrectedTrailerPin => {
            let pin = response.headers().get(PIN).expect("fixture initial pin");
            trailers.insert(PIN, pin.clone());
            if matches!(fault, WireFault::CorrectedTrailerPin) {
                // This validly formatted identity belongs to none of the peers.
                let wrong_pin = HeaderValue::from_str(&format!("{:064x}", 4)).unwrap();
                response.headers_mut().insert(PIN, wrong_pin);
            }
        }
        WireFault::InitialOkStatusWithData => {
            response
                .headers_mut()
                .insert("grpc-status", HeaderValue::from_static("0"));
        }
    }
    frames.push(Ok(Frame::trailers(trailers)));
    // Keep the normal HTTP status and content type, but bypass Tonic's unary
    // response encoder so it cannot normalize these malformed wire replies.
    response.map(|_| Body::new(StreamBody::new(tokio_stream::iter(frames))))
}

#[derive(Default, Debug)]
struct Calls {
    verify: [usize; 3],
    dependency_reads: [usize; 3],
    cas_reads: [usize; 3],
    bad_requests: usize,
}

impl Calls {
    fn verify_only(&self) {
        assert_eq!(
            self.dependency_reads, [0; 3],
            "unexpected ByteStream fallback: {self:?}"
        );
        assert_eq!(self.cas_reads, [0; 3], "{self:?}");
        assert_eq!(self.bad_requests, 0, "{self:?}");
    }

    fn all_verify(&self) {
        self.verify_only();
        assert_eq!(self.verify, [1; 3], "{self:?}");
    }
}

struct Script {
    replies: [Reply; 3],
    calls: Calls,
}

#[derive(Clone)]
struct Peer {
    member: usize,
    identity: MetadataValue<Ascii>,
    script: Arc<Mutex<Script>>,
}

impl Peer {
    fn pinned<T>(&self, request: &Request<T>) -> bool {
        let headers = request.metadata().get_all(PIN);
        let mut values = headers.iter();
        values.next() == Some(&self.identity) && values.next().is_none()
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
        let pinned = self.pinned(&request);
        let mut entry = request.into_inner();
        let mode = {
            let mut script = self.script.lock().unwrap();
            script.calls.verify[self.member] += 1;
            if !pinned || entry.digest != sha(DEPENDENCY) || entry.size != DEPENDENCY.len() as u64 {
                script.calls.bad_requests += 1;
                return Err(Status::invalid_argument(
                    "incorrect fixture Verify digest, size or pin",
                ));
            }
            script.replies[self.member]
        };
        match mode {
            Reply::NotFound => return Err(Status::not_found("fixture dependency missing")),
            Reply::Unavailable => return Err(Status::unavailable("fixture member is unavailable")),
            Reply::Unimplemented => {
                return Err(Status::unimplemented("fixture verifier is disabled"));
            }
            Reply::WrongSize => entry.size += 1,
            Reply::WrongDigest => entry.digest[0] ^= 1,
            _ => {}
        }
        let mut reply = Response::new(entry);
        match mode {
            Reply::MissingIdentity => {}
            Reply::DuplicateIdentity => {
                reply.metadata_mut().append(PIN, self.identity.clone());
                reply.metadata_mut().append(PIN, self.identity.clone());
            }
            Reply::WrongIdentity => {
                let other_member = (self.member + 1) % 3;
                reply
                    .metadata_mut()
                    .insert(PIN, member_identity(other_member));
            }
            _ => {
                reply.metadata_mut().insert(PIN, self.identity.clone());
            }
        }
        if let Reply::Wire(fault) = mode {
            reply
                .metadata_mut()
                .insert(FIXTURE_WIRE, MetadataValue::from_static(fault.marker()));
        }
        Ok(reply)
    }
}

#[tonic::async_trait]
impl ByteStream for Peer {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let pinned = self.pinned(&request);
        let request = request.into_inner();
        let mut script = self.script.lock().unwrap();
        if request.resource_name == resource(CAS_CONTROL)
            && request.read_offset == 0
            && request.read_limit == 0
        {
            script.calls.cas_reads[self.member] += 1;
            if !pinned {
                script.calls.bad_requests += 1;
                return Err(Status::invalid_argument("incorrect fixture ByteStream pin"));
            }
            let chunks = tokio_stream::once(Ok(ReadResponse {
                data: Bytes::from_static(CAS_CONTROL),
            }));
            return Ok(Response::new(Box::pin(chunks)));
        }
        script.calls.dependency_reads[self.member] += 1;
        if request.resource_name != resource(DEPENDENCY) || !pinned {
            script.calls.bad_requests += 1;
        }
        // Background repair may reach this route after a degraded publication.
        // Keep the obligation pending so the stopped authority can be audited.
        Err(Status::unimplemented(
            "fixture does not serve dependency payloads",
        ))
    }
}

fn member_identity(member: usize) -> MetadataValue<Ascii> {
    format!("{:064x}", member + 1).parse().unwrap()
}

struct Fixture {
    _root: TestRoot,
    path: PathBuf,
    router: Service,
    servers: JoinSet<()>,
    channel: Channel,
    script: Arc<Mutex<Script>>,
}

impl Fixture {
    async fn start(acks: u8) -> Self {
        let script = Arc::new(Mutex::new(Script {
            replies: [Reply::Valid; 3],
            calls: Calls::default(),
        }));
        let mut servers = JoinSet::new();
        let mut ports = [0; 3];
        for (member, port) in ports.iter_mut().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
                .await
                .expect("bind verifier fixture to IPv4 loopback");
            *port = listener.local_addr().unwrap().port();
            let peer = Peer {
                member,
                identity: member_identity(member),
                script: Arc::clone(&script),
            };
            servers.spawn(async move {
                Server::builder()
                    .layer(MapResponseLayer::new(malformed_wire))
                    .add_service(CapabilitiesServer::new(peer.clone()))
                    .add_service(ContentVerifierServer::new(peer.clone()))
                    .add_service(ByteStreamServer::new(peer))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .expect("serve fixture member");
            });
        }
        // The authority discovers replica identities on this runtime.
        let (root, path, router) = spawn_blocking(move || {
            let root = TestRoot::new().expect("create fixture root");
            let path = root.store("authority").expect("create authority directory");
            let mut command = root.router(&path, 0, &[ports]);
            command
                .env("FORGE_LOCAL_VERIFY", "1")
                .env("FORGE_MIRROR_ACKS", acks.to_string())
                .env("TOKIO_WORKER_THREADS", "2");
            let router = root
                .start(command, Duration::from_secs(10))
                .expect("start verification authority");
            (root, path, router)
        })
        .await
        .expect("authority startup task");
        let channel = Endpoint::from_shared(format!("http://{}", router.ready.address))
            .unwrap()
            .connect_timeout(CLEANUP_LIMIT)
            .timeout(RPC_LIMIT)
            .connect()
            .await
            .expect("connect to verification authority");
        Self {
            _root: root,
            path,
            router,
            servers,
            channel,
            script,
        }
    }

    fn reply_as(&self, replies: [Reply; 3]) {
        self.script.lock().unwrap().replies = replies;
    }

    fn take_calls(&self) -> Calls {
        std::mem::take(&mut self.script.lock().unwrap().calls)
    }

    async fn update(&self, result: &ActionResult) -> Result<ActionResult, Status> {
        ActionCacheClient::new(self.channel.clone())
            .update_action_result(UpdateActionResultRequest {
                digest_function: 1,
                action_digest: Some(digest(ACTION)),
                action_result: Some(result.clone()),
                ..Default::default()
            })
            .await
            .map(Response::into_inner)
    }

    async fn get(&self) -> Result<ActionResult, Status> {
        ActionCacheClient::new(self.channel.clone())
            .get_action_result(GetActionResultRequest {
                digest_function: 1,
                action_digest: Some(digest(ACTION)),
                ..Default::default()
            })
            .await
            .map(Response::into_inner)
    }

    async fn read_cas_control(&self) {
        timeout(RPC_LIMIT, async {
            let mut stream = ByteStreamClient::new(self.channel.clone())
                .read(ReadRequest {
                    resource_name: resource(CAS_CONTROL),
                    read_offset: 0,
                    read_limit: 0,
                })
                .await
                .expect("unchanged ByteStream read")
                .into_inner();
            let reply = stream.message().await.unwrap().expect("control response");
            assert_eq!(reply.data, CAS_CONTROL);
            assert!(stream.message().await.unwrap().is_none());
        })
        .await
        .expect("CAS control deadline");
        let calls = self.take_calls();
        assert_eq!(calls.verify, [0; 3], "{calls:?}");
        assert_eq!(calls.dependency_reads, [0; 3], "{calls:?}");
        assert_eq!(calls.cas_reads.iter().sum::<usize>(), 1, "{calls:?}");
        assert_eq!(calls.bad_requests, 0, "{calls:?}");
    }

    async fn finish(mut self, stored: &ActionResult, expect_debt: bool) {
        let exit = self
            .router
            .terminate(CLEANUP_LIMIT)
            .expect("stop and reap authority");
        assert!(exit.status.success(), "{exit:?}");
        let store = Store::open(&self.path, 16 << 20, 1024, 4096).expect("open stopped authority");
        let action = store
            .get_action(sha(ACTION), ACTION.len() as u64)
            .unwrap()
            .unwrap();
        assert_eq!(ActionResult::decode(action.as_slice()).unwrap(), *stored);
        assert_eq!(store.inventory_summary().unwrap().actions, 1);
        let repairs = store
            .pending_repairs(None)
            .expect("read durable repair queue");
        if expect_debt {
            assert_eq!(repairs, [(sha(DEPENDENCY), DEPENDENCY.len() as u64)]);
        } else {
            assert!(repairs.is_empty(), "{repairs:?}");
            self.take_calls().verify_only();
        }
        timeout(CLEANUP_LIMIT, self.servers.shutdown())
            .await
            .expect("stop fixture members");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_authority_deduplicates_checks_and_refuses_a_degraded_update() {
    let fixture = Fixture::start(3).await;
    let original = action(0);
    assert_eq!(fixture.get().await.unwrap_err().code(), Code::NotFound);
    let calls = fixture.take_calls();
    calls.verify_only();
    assert_eq!(calls.verify, [0; 3], "{calls:?}");

    assert_eq!(fixture.update(&original).await.unwrap(), original);
    fixture.take_calls().all_verify();
    assert_eq!(fixture.get().await.unwrap(), original);
    let calls = fixture.take_calls();
    calls.verify_only();
    assert_eq!(calls.verify.iter().sum::<usize>(), 1, "{calls:?}");
    fixture.read_cas_control().await;

    fixture.reply_as([Reply::Valid, Reply::Valid, Reply::NotFound]);
    assert_eq!(
        fixture.update(&action(1)).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    fixture.take_calls().all_verify();

    fixture.reply_as([Reply::Valid, Reply::Valid, Reply::Unavailable]);
    assert_eq!(
        fixture.update(&action(1)).await.unwrap_err().code(),
        Code::Unavailable
    );
    fixture.take_calls().all_verify();

    fixture.reply_as([Reply::Unavailable, Reply::Unavailable, Reply::Valid]);
    assert_eq!(fixture.get().await.unwrap(), original);
    let calls = fixture.take_calls();
    calls.verify_only();
    assert_eq!(calls.verify[2], 1, "{calls:?}");
    assert!(
        calls.verify.into_iter().all(|count| count <= 1),
        "{calls:?}"
    );
    fixture.finish(&original, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_and_unsupported_verifiers_never_replace_an_action_or_record_debt() {
    let fixture = Fixture::start(2).await;
    let original = action(0);
    assert_eq!(fixture.update(&original).await.unwrap(), original);
    fixture.take_calls().all_verify();

    for (fault, expected) in [
        (Reply::WrongSize, Code::DataLoss),
        (Reply::WrongDigest, Code::DataLoss),
        (Reply::MissingIdentity, Code::DataLoss),
        (Reply::DuplicateIdentity, Code::DataLoss),
        (Reply::WrongIdentity, Code::DataLoss),
        (Reply::Unimplemented, Code::Unimplemented),
    ] {
        fixture.reply_as([Reply::Valid, Reply::Valid, fault]);
        assert_eq!(
            fixture.update(&action(1)).await.unwrap_err().code(),
            expected,
            "{fault:?}"
        );
        fixture.take_calls().all_verify();

        fixture.reply_as([fault; 3]);
        assert_eq!(
            fixture.get().await.unwrap_err().code(),
            expected,
            "{fault:?}"
        );
        let calls = fixture.take_calls();
        calls.verify_only();
        assert!(calls.verify.iter().sum::<usize>() > 0, "{calls:?}");
        assert!(
            calls.verify.into_iter().all(|count| count <= 1),
            "{calls:?}"
        );
    }
    fixture.reply_as([Reply::Valid, Reply::Unavailable, Reply::Unavailable]);
    assert_eq!(
        fixture.update(&action(1)).await.unwrap_err().code(),
        Code::Unavailable
    );
    fixture.take_calls().all_verify();

    fixture.reply_as([Reply::Valid; 3]);
    assert_eq!(fixture.get().await.unwrap(), original);
    let calls = fixture.take_calls();
    calls.verify_only();
    assert_eq!(calls.verify.iter().sum::<usize>(), 1, "{calls:?}");
    fixture.finish(&original, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_ack_authority_persists_one_debt_for_the_repeated_dependency() {
    let fixture = Fixture::start(2).await;
    fixture.reply_as([Reply::Valid, Reply::Valid, Reply::Unavailable]);
    let stored = action(2);
    assert_eq!(fixture.update(&stored).await.unwrap(), stored);
    let calls = fixture.take_calls();
    assert_eq!(calls.verify, [1; 3], "{calls:?}");
    assert_eq!(calls.bad_requests, 0, "{calls:?}");
    assert_eq!(calls.cas_reads, [0; 3], "{calls:?}");
    // Do not race the repair worker here. The no-debt cases assert zero
    // dependency ByteStream calls and this one audits the obligation on disk.
    fixture.finish(&stored, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_verifier_wire_is_data_loss_under_both_ack_policies() {
    let original = action(0);
    let replacement = action(1);
    for acks in [3, 2] {
        let fixture = Fixture::start(acks).await;
        assert_eq!(fixture.update(&original).await.unwrap(), original);
        fixture.take_calls().all_verify();

        for fault in WireFault::ALL {
            // The third member alone sends malformed wire data. In two-ack
            // mode the two healthy receipts cannot excuse a hard failure.
            fixture.reply_as([Reply::Valid, Reply::Valid, Reply::Wire(fault)]);
            let update = fixture.update(&replacement).await;
            assert_eq!(
                update.as_ref().err().map(Status::code),
                Some(Code::DataLoss),
                "{acks} acks, {fault:?} update: {update:?}"
            );
            fixture.take_calls().all_verify();

            fixture.reply_as([Reply::Wire(fault); 3]);
            let get = fixture.get().await;
            assert_eq!(
                get.as_ref().err().map(Status::code),
                Some(Code::DataLoss),
                "{acks} acks, {fault:?} lookup: {get:?}"
            );
            let calls = fixture.take_calls();
            calls.verify_only();
            assert!(calls.verify.iter().sum::<usize>() > 0, "{calls:?}");
            assert!(
                calls.verify.into_iter().all(|count| count <= 1),
                "{calls:?}"
            );
        }
        fixture.reply_as([Reply::Valid; 3]);
        assert_eq!(fixture.get().await.unwrap(), original);
        fixture.finish(&original, false).await;
    }
}

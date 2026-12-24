//! A complete byte count is not a verified output until clean stream EOF.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)] // Use the shared Linux process supervisor.
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Generated protobuf bindings.
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use forge_service::store::Store;
use prost::{Message, bytes::Bytes};
use sha2::{Digest, Sha256};
use std::{
    future::Future,
    net::Ipv4Addr,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    net::TcpListener,
    sync::mpsc,
    task::{JoinSet, spawn_blocking},
    time::timeout,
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
        self as api, GetCapabilitiesRequest, ServerCapabilities,
        action_cache_client::ActionCacheClient,
        capabilities_server::{Capabilities, CapabilitiesServer},
    },
    google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_client::ByteStreamClient,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};

const PIN: &str = "x-forge-static-replica-v1";
const ACTION: &[u8] = b"fixture action";
const BLOCK: usize = 64 * 1024;
const FRAGMENT: usize = 29 * 1024 + 3;
const START: Duration = Duration::from_secs(10);
const EVENT: Duration = Duration::from_secs(3);
const RPC: Duration = Duration::from_secs(10);
const QUIET: Duration = Duration::from_millis(75);

fn digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

struct Call {
    member: usize,
    request: ReadRequest,
    frames: mpsc::Sender<Result<ReadResponse, Status>>,
}

impl Call {
    async fn bytes(&self, bytes: &[u8]) {
        for fragment in bytes.chunks(FRAGMENT) {
            timeout(
                EVENT,
                self.frames.send(Ok(ReadResponse {
                    data: Bytes::copy_from_slice(fragment),
                })),
            )
            .await
            .expect("replica frame delivery timed out")
            .expect("router cancelled a scripted frame");
        }
    }

    async fn complete(self, bytes: &[u8]) {
        self.bytes(bytes).await;
        // Dropping the last sender ends the stream successfully.
    }

    async fn fail(self, status: Status) {
        timeout(EVENT, self.frames.send(Err(status)))
            .await
            .expect("replica status delivery timed out")
            .expect("router cancelled before terminal status");
    }
}

#[derive(Clone)]
struct Owner {
    member: usize,
    identity: MetadataValue<Ascii>,
    name: Arc<str>,
    calls: mpsc::Sender<Call>,
}

#[tonic::async_trait]
impl Capabilities for Owner {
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
impl ByteStream for Owner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        if request.metadata().get(PIN) != Some(&self.identity) {
            return Err(Status::permission_denied("incorrect replica pin"));
        }
        let request = request.into_inner();
        if request.resource_name != self.name.as_ref() {
            return Err(Status::invalid_argument("unexpected fixture resource"));
        }
        let (frames, stream) = mpsc::channel(2);
        self.calls
            .try_send(Call {
                member: self.member,
                request,
                frames,
            })
            .map_err(|_| Status::resource_exhausted("fixture call limit"))?;
        Ok(Response::new(Box::pin(ReceiverStream::new(stream))))
    }
}

struct Pending<T>(JoinSet<Result<T, Status>>);

impl<T: Send + std::fmt::Debug + 'static> Pending<T> {
    fn start(future: impl Future<Output = Result<T, Status>> + Send + 'static) -> Self {
        let mut tasks = JoinSet::new();
        tasks.spawn(future);
        Self(tasks)
    }

    async fn waiting_for_eof(&mut self) {
        let early = timeout(QUIET, self.0.join_next()).await;
        assert!(
            early.is_err(),
            "request completed before terminal status: {early:?}"
        );
    }

    async fn result(mut self) -> Result<T, Status> {
        timeout(RPC, self.0.join_next())
            .await
            .expect("downstream request timed out")
            .expect("missing downstream task")
            .expect("downstream task panicked")
    }

    async fn rejected(self, code: Code) {
        let error = self
            .result()
            .await
            .expect_err("fixture request unexpectedly succeeded");
        assert_eq!(error.code(), code, "{error}");
    }
}

struct Fixture {
    router: Service,
    _servers: JoinSet<()>,
    _root: TestRoot,
    actions: PathBuf,
    channel: Channel,
    calls: mpsc::Receiver<Call>,
    payload: Vec<u8>,
    output: api::Digest,
    name: Arc<str>,
}

impl Fixture {
    async fn start(acks: u8) -> Self {
        let payload: Vec<_> = (0..3 * BLOCK + 37)
            .map(|i| (i as u8).wrapping_mul(43).wrapping_add((i / 251) as u8))
            .collect();
        let output = digest(&payload);
        let name: Arc<str> = format!("blobs/{}/{}", output.hash, output.size_bytes).into();
        let (sender, calls) = mpsc::channel(12);
        let mut servers = JoinSet::new();
        let mut ports = [0; 3];
        for (member, port) in ports.iter_mut().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let owner = Owner {
                member,
                identity: format!("{:064x}", member + 1).parse().unwrap(),
                name: name.clone(),
                calls: sender.clone(),
            };
            servers.spawn(async move {
                Server::builder()
                    .add_service(CapabilitiesServer::new(owner.clone()))
                    .add_service(ByteStreamServer::new(owner))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .expect("serve scripted owner");
            });
        }
        let (router, root, actions) = spawn_blocking(move || {
            let root = TestRoot::new().expect("create fixture root");
            let actions = root.store("actions").expect("create action directory");
            let mut command = root.router(&actions, 0, &[ports]);
            command.env("FORGE_MIRROR_ACKS", acks.to_string());
            let router = root.start(command, START).expect("start router");
            (router, root, actions)
        })
        .await
        .expect("router startup task");
        let channel = Endpoint::from_shared(format!("http://{}", router.ready.address))
            .unwrap()
            .connect_timeout(EVENT)
            .connect()
            .await
            .expect("connect to router");
        Self {
            router,
            _servers: servers,
            _root: root,
            actions,
            channel,
            calls,
            payload,
            output,
            name,
        }
    }

    fn proposed(&self) -> api::ActionResult {
        api::ActionResult {
            exit_code: 17,
            stdout_digest: Some(self.output.clone()),
            ..Default::default()
        }
    }

    fn update(&self, result: &api::ActionResult) -> Pending<api::ActionResult> {
        let mut client = ActionCacheClient::new(self.channel.clone());
        let mut request = Request::new(api::UpdateActionResultRequest {
            action_digest: Some(digest(ACTION)),
            action_result: Some(result.clone()),
            digest_function: 1,
            ..Default::default()
        });
        request.set_timeout(RPC);
        Pending::start(async move { Ok(client.update_action_result(request).await?.into_inner()) })
    }

    fn get(&self) -> Pending<api::ActionResult> {
        let mut client = ActionCacheClient::new(self.channel.clone());
        let mut request = Request::new(api::GetActionResultRequest {
            action_digest: Some(digest(ACTION)),
            digest_function: 1,
            ..Default::default()
        });
        request.set_timeout(RPC);
        Pending::start(async move { Ok(client.get_action_result(request).await?.into_inner()) })
    }

    fn range(&self, offset: usize, length: usize) -> (Pending<Vec<u8>>, Arc<AtomicUsize>) {
        let mut client = ByteStreamClient::new(self.channel.clone());
        let mut request = Request::new(ReadRequest {
            resource_name: self.name.to_string(),
            read_offset: offset as i64,
            read_limit: length as i64,
        });
        request.set_timeout(RPC);
        let observed = Arc::new(AtomicUsize::new(0));
        let count = observed.clone();
        let pending = Pending::start(async move {
            let mut stream = client.read(request).await?.into_inner();
            let mut bytes = Vec::new();
            while let Some(frame) = stream.message().await? {
                count.fetch_add(frame.data.len(), Relaxed);
                assert!(
                    bytes.len() + frame.data.len() <= length,
                    "router exceeded client range"
                );
                bytes.extend_from_slice(&frame.data);
            }
            Ok(bytes)
        });
        (pending, observed)
    }

    async fn next(&mut self, offset: usize, limit: usize) -> Call {
        let call = timeout(EVENT, self.calls.recv())
            .await
            .expect("expected a replica read")
            .expect("scripted owner listeners exited");
        assert_eq!(call.request.read_offset, offset as i64);
        assert_eq!(call.request.read_limit, limit as i64);
        call
    }

    async fn publication(&mut self, member: usize) -> Call {
        let call = self.next(0, 0).await;
        assert_eq!(call.member, member);
        call
    }

    async fn seed(&self) -> api::ActionResult {
        let previous = api::ActionResult {
            exit_code: 3,
            ..Default::default()
        };
        assert_eq!(self.update(&previous).result().await.unwrap(), previous);
        previous
    }

    async fn unchanged(&mut self, previous: &api::ActionResult) {
        assert_eq!(&self.get().result().await.unwrap(), previous);
        assert!(self.calls.try_recv().is_err(), "unexpected replica call");
    }

    async fn finish(self, stored: Option<&api::ActionResult>, debt: bool) {
        let mut router = self.router;
        let exit = spawn_blocking(move || router.terminate(EVENT))
            .await
            .expect("router cleanup task")
            .expect("reap router");
        assert!(exit.status.success(), "{exit:?}");
        let store =
            Store::open(&self.actions, 16 << 20, 1024, 4096).expect("open stopped authority");
        let actual = store
            .get_action(Sha256::digest(ACTION).into(), ACTION.len() as u64)
            .expect("read action from stopped authority")
            .map(|bytes| {
                api::ActionResult::decode(bytes.as_slice()).expect("stored action protobuf")
            });
        assert_eq!(actual.as_ref(), stored);
        let pending = store
            .pending_repairs(None)
            .expect("read stopped repair queue");
        if debt {
            assert_eq!(
                pending,
                [(
                    Sha256::digest(&self.payload).into(),
                    self.payload.len() as u64
                )]
            );
        } else {
            assert!(
                pending.is_empty(),
                "unexpected persistent repair work: {pending:?}"
            );
        }
    }
}

fn unavailable() -> Status {
    Status::unavailable("scripted owner unavailable")
}

#[tokio::test]
async fn corruption_and_bad_trailers_never_replace_an_action() {
    for acks in [3, 2] {
        let mut fixture = Fixture::start(acks).await;
        let previous = fixture.seed().await;
        let proposed = fixture.proposed();

        let pending = fixture.update(&proposed);
        fixture
            .publication(0)
            .await
            .complete(&fixture.payload)
            .await;
        let mut corrupt = fixture.payload.clone();
        *corrupt.last_mut().unwrap() ^= 1;
        fixture.publication(1).await.complete(&corrupt).await;
        pending.rejected(Code::DataLoss).await;
        fixture.unchanged(&previous).await;

        let mut pending = fixture.update(&proposed);
        for member in [0, 1] {
            fixture
                .publication(member)
                .await
                .complete(&fixture.payload)
                .await;
        }
        let terminal = fixture.publication(2).await;
        terminal.bytes(&fixture.payload).await;
        pending.waiting_for_eof().await;
        fixture.unchanged(&previous).await;
        terminal
            .fail(Status::not_found("lost object after its final frame"))
            .await;
        pending.rejected(Code::DataLoss).await;
        fixture.unchanged(&previous).await;

        fixture.finish(Some(&previous), false).await;
    }
}

#[tokio::test]
async fn one_transient_needs_two_complete_verified_copies() {
    let mut strict = Fixture::start(3).await;
    let previous = strict.seed().await;
    let pending = strict.update(&strict.proposed());
    for member in [0, 1] {
        strict
            .publication(member)
            .await
            .complete(&strict.payload)
            .await;
    }
    strict.publication(2).await.fail(unavailable()).await;
    pending.rejected(Code::Unavailable).await;
    strict.unchanged(&previous).await;
    strict.finish(Some(&previous), false).await;

    let mut degraded = Fixture::start(2).await;
    let previous = degraded.seed().await;
    let proposed = degraded.proposed();
    let pending = degraded.update(&proposed);
    degraded.publication(0).await.fail(unavailable()).await;
    let terminal = degraded.publication(1).await;
    terminal.bytes(&degraded.payload).await;
    terminal.fail(unavailable()).await;
    pending.rejected(Code::Unavailable).await;
    degraded.unchanged(&previous).await;

    let pending = degraded.update(&proposed);
    degraded.publication(0).await.fail(unavailable()).await;
    let corrupt = degraded.publication(1).await;
    corrupt.bytes(&degraded.payload).await;
    corrupt
        .fail(Status::data_loss("scripted corrupt trailer"))
        .await;
    pending.rejected(Code::DataLoss).await;
    degraded.unchanged(&previous).await;

    let mut pending = degraded.update(&proposed);
    degraded.publication(0).await.fail(unavailable()).await;
    degraded
        .publication(1)
        .await
        .complete(&degraded.payload)
        .await;
    let last = degraded.publication(2).await;
    last.bytes(&degraded.payload).await;
    pending.waiting_for_eof().await;
    degraded.unchanged(&previous).await;
    drop(last);
    assert_eq!(pending.result().await.unwrap(), proposed);
    // Scripted peers can never complete a background repair by themselves.
    degraded.finish(Some(&proposed), true).await;
}

#[tokio::test]
async fn get_action_needs_one_coherent_replica_stream() {
    let mut fixture = Fixture::start(3).await;
    let proposed = fixture.proposed();
    let pending = fixture.update(&proposed);
    for member in 0..3 {
        fixture
            .publication(member)
            .await
            .complete(&fixture.payload)
            .await;
    }
    assert_eq!(pending.result().await.unwrap(), proposed);

    let pending = fixture.get();
    let cut = BLOCK + 7;
    let prefix = fixture.next(0, 0).await;
    let first = prefix.member;
    prefix.complete(&fixture.payload[..cut]).await;
    let suffix = fixture.next(0, 0).await;
    let second = suffix.member;
    assert_ne!(first, second);
    suffix.complete(&fixture.payload[cut..]).await;
    let miss = fixture.next(0, 0).await;
    assert!(![first, second].contains(&miss.member));
    miss.fail(Status::not_found("scripted miss")).await;
    pending.rejected(Code::DataLoss).await;

    let mut pending = fixture.get();
    let bad = fixture.next(0, 0).await;
    let first = bad.member;
    bad.bytes(&fixture.payload).await;
    pending.waiting_for_eof().await;
    bad.fail(unavailable()).await;
    let healthy = fixture.next(0, 0).await;
    assert_ne!(healthy.member, first);
    healthy.bytes(&fixture.payload).await;
    pending.waiting_for_eof().await;
    drop(healthy);
    assert_eq!(pending.result().await.unwrap(), proposed);
    assert!(
        fixture.calls.try_recv().is_err(),
        "unexpected fallback after verified EOF"
    );
    fixture.finish(Some(&proposed), false).await;
}

#[tokio::test]
async fn cold_range_publishes_neither_bytes_nor_proof_after_bad_trailers() {
    let mut fixture = Fixture::start(3).await;
    let offset = BLOCK + 19;
    let length = 29;

    let (mut pending, bytes) = fixture.range(offset, length);
    let bad = fixture.next(0, 0).await;
    bad.bytes(&fixture.payload).await;
    pending.waiting_for_eof().await;
    assert_eq!(bytes.load(Relaxed), 0);
    bad.fail(Status::data_loss("scripted bad trailers")).await;
    for _ in 0..2 {
        fixture
            .next(0, 0)
            .await
            .fail(Status::not_found("scripted miss"))
            .await;
    }
    pending.rejected(Code::DataLoss).await;
    assert_eq!(bytes.load(Relaxed), 0);

    // A bad trailer must not install a proof for the otherwise valid bytes.
    let (mut pending, bytes) = fixture.range(offset, length);
    let corrupt = fixture.next(0, 0).await;
    let mut wrong = fixture.payload.clone();
    *wrong.last_mut().unwrap() ^= 1;
    corrupt.complete(&wrong).await;
    let good = fixture.next(0, 0).await;
    good.bytes(&fixture.payload).await;
    pending.waiting_for_eof().await;
    assert_eq!(bytes.load(Relaxed), 0);
    drop(good);
    assert_eq!(
        pending.result().await.unwrap(),
        fixture.payload[offset..offset + length]
    );

    let (pending, _) = fixture.range(offset, length);
    fixture
        .next(BLOCK, BLOCK)
        .await
        .complete(&fixture.payload[BLOCK..2 * BLOCK])
        .await;
    assert_eq!(
        pending.result().await.unwrap(),
        fixture.payload[offset..offset + length]
    );
    fixture.finish(None, false).await;
}

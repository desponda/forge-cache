#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
//! Exercise router FindMissingBlobs waves against identity-pinned loopback peers.
//! Run with `cargo test --locked --offline --manifest-path native/service/Cargo.toml --test wave_missing`.
//! Held replies establish overlap. The two-ack cases script upstream gRPC
//! statuses to check policy and cooldown without measuring network timeouts.

#[allow(dead_code)] // This fixture uses only the shared router lifecycle.
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Upstream protobuf comments.
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use sha2::{Digest as _, Sha256};
use std::{
    net::Ipv4Addr,
    os::unix::process::ExitStatusExt,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::{JoinHandle, JoinSet, spawn_blocking},
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Request, Response, Status,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint, Server},
};
use wire::build::bazel::remote::execution::v2::{
    Digest, FindMissingBlobsRequest, FindMissingBlobsResponse, GetCapabilitiesRequest,
    ServerCapabilities,
    capabilities_server::{Capabilities, CapabilitiesServer},
    content_addressable_storage_client::ContentAddressableStorageClient,
    content_addressable_storage_server::{
        ContentAddressableStorage, ContentAddressableStorageServer,
    },
};

const PIN: &str = "x-forge-static-replica-v1";
const START: Duration = Duration::from_secs(10);
const EVENT: Duration = Duration::from_secs(2);
const QUIET: Duration = Duration::from_millis(150);
const RPC: Duration = Duration::from_secs(8);
const CLEANUP: Duration = Duration::from_secs(2);

type Client = ContentAddressableStorageClient<Channel>;
type Reply = Result<Vec<Digest>, Code>;
type Lookup = Result<Vec<Digest>, Status>;

fn digest(payload: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(payload)),
        size_bytes: payload.len() as i64,
    }
}

#[derive(Clone)]
enum Script {
    Fixed(Reply),
    Held(mpsc::Sender<Call>),
}

struct Call {
    member: usize,
    digests: Vec<Digest>,
    release: oneshot::Sender<Reply>,
}

impl Call {
    fn check(&self, expected: &[Digest]) {
        assert_eq!(self.digests, expected, "member {}", self.member);
    }

    fn finish(self, missing: Vec<Digest>) {
        self.release
            .send(Ok(missing))
            .expect("reply to live lookup");
    }
}

#[derive(Clone)]
struct Peer {
    member: usize,
    identity: MetadataValue<Ascii>,
    script: Script,
    calls: Arc<[AtomicUsize; 3]>,
}

#[tonic::async_trait]
impl Capabilities for Peer {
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
impl ContentAddressableStorage for Peer {
    async fn find_missing_blobs(
        &self,
        request: Request<FindMissingBlobsRequest>,
    ) -> Result<Response<FindMissingBlobsResponse>, Status> {
        if request.metadata().get(PIN) != Some(&self.identity) {
            return Err(Status::failed_precondition("wrong fixture replica pin"));
        }
        let query = request.into_inner();
        if !query.instance_name.is_empty() || query.digest_function != 1 {
            return Err(Status::invalid_argument("unexpected forwarded scope"));
        }
        self.calls[self.member].fetch_add(1, Relaxed);
        let result = match &self.script {
            Script::Fixed(reply) => reply.clone(),
            Script::Held(sender) => {
                let (release, response) = oneshot::channel();
                sender
                    .try_send(Call {
                        member: self.member,
                        digests: query.blob_digests,
                        release,
                    })
                    .map_err(|_| Status::resource_exhausted("fixture call bound"))?;
                timeout(RPC, response)
                    .await
                    .map_err(|_| Status::internal("fixture did not release query"))?
                    .map_err(|_| Status::cancelled("fixture dropped query"))?
            }
        };
        let missing_blob_digests =
            result.map_err(|code| Status::new(code, "scripted peer code"))?;
        Ok(Response::new(FindMissingBlobsResponse {
            missing_blob_digests,
        }))
    }
}

struct Fixture {
    router: Service,
    peers: JoinSet<()>,
    client: Client,
    calls: Arc<[AtomicUsize; 3]>,
}

impl Fixture {
    async fn start(parallel: bool, two_ack: bool, scripts: [Script; 3]) -> Self {
        let calls = Arc::<[AtomicUsize; 3]>::default();
        let mut ports = [0; 3];
        let mut peers = JoinSet::new();
        for ((member, port), script) in ports.iter_mut().enumerate().zip(scripts) {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let peer = Peer {
                member,
                identity: format!("{:064x}", member + 1).parse().unwrap(),
                script,
                calls: calls.clone(),
            };
            peers.spawn(async move {
                Server::builder()
                    .add_service(CapabilitiesServer::new(peer.clone()))
                    .add_service(ContentAddressableStorageServer::new(peer))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .expect("serve lookup fixture peer");
            });
        }
        let router = spawn_blocking(move || {
            let root = TestRoot::new().unwrap();
            let directory = root.store("router").unwrap();
            let mut command = root.router(&directory, 0, &[ports]);
            if parallel {
                command.env("FORGE_CLUSTER_PARALLEL", "1");
            }
            if two_ack {
                command.env("FORGE_MIRROR_ACKS", "2");
            }
            root.start(command, START)
                .expect("start lookup fixture router")
        })
        .await
        .unwrap();
        let channel = Endpoint::from_shared(format!("http://{}", router.ready.address))
            .unwrap()
            .connect_timeout(EVENT)
            .connect()
            .await
            .expect("connect to lookup fixture router");
        Self {
            router,
            peers,
            client: Client::new(channel).max_decoding_message_size(4096),
            calls,
        }
    }

    fn lookup(&self, digests: &[Digest]) -> JoinHandle<Lookup> {
        let mut client = self.client.clone();
        let mut request = Request::new(FindMissingBlobsRequest {
            blob_digests: digests.to_vec(),
            digest_function: 1,
            ..Default::default()
        });
        request.set_timeout(RPC);
        tokio::spawn(async move {
            timeout(RPC, client.find_missing_blobs(request))
                .await
                .expect("fixture lookup timed out")
                .map(|reply| reply.into_inner().missing_blob_digests)
        })
    }

    fn visits(&self) -> [usize; 3] {
        self.calls.each_ref().map(|calls| calls.load(Relaxed))
    }

    async fn finish(mut self) {
        let exit = self.router.crash(CLEANUP).expect("reap fixture router");
        assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
        timeout(CLEANUP, self.peers.shutdown())
            .await
            .expect("stop fixture peers");
    }
}

async fn next(calls: &mut mpsc::Receiver<Call>) -> Call {
    timeout(EVENT, calls.recv())
        .await
        .expect("owner call did not arrive")
        .expect("fixture peers exited")
}

async fn quiet(calls: &mut mpsc::Receiver<Call>) {
    assert!(
        timeout(QUIET, calls.recv()).await.is_err(),
        "more than one serial owner call in flight"
    );
}

#[tokio::test]
async fn serial_default_preserves_duplicate_order_and_replica_union() {
    let (send, mut calls) = mpsc::channel(12);
    let fixture = Fixture::start(
        false,
        false,
        std::array::from_fn(|_| Script::Held(send.clone())),
    )
    .await;
    let [a, b, c, present] = [b"a", b"b", b"c", b"p"].map(|bytes| digest(bytes));
    let query = [
        a.clone(),
        present.clone(),
        c.clone(),
        b.clone(),
        a.clone(),
        present,
        c.clone(),
    ];
    let lookup = fixture.lookup(&query);
    for (member, missing) in [vec![b.clone(), a.clone()], vec![c.clone()], vec![]]
        .into_iter()
        .enumerate()
    {
        let call = next(&mut calls).await;
        assert_eq!(call.member, member);
        call.check(&query);
        quiet(&mut calls).await;
        call.finish(missing);
    }
    assert_eq!(
        lookup.await.unwrap().unwrap(),
        [a.clone(), c.clone(), b, a, c]
    );
    assert_eq!(fixture.visits(), [1, 1, 1]);
    fixture.finish().await;
}

#[tokio::test]
async fn opt_in_overlaps_one_wave_and_falls_back_to_serial_under_contention() {
    let (send, mut calls) = mpsc::channel(12);
    let fixture = Fixture::start(
        true,
        false,
        std::array::from_fn(|_| Script::Held(send.clone())),
    )
    .await;
    let [a, b, c, present] = [b"a", b"b", b"c", b"p"].map(|bytes| digest(bytes));
    let query = [
        a.clone(),
        present.clone(),
        c.clone(),
        b.clone(),
        a.clone(),
        present.clone(),
        c.clone(),
    ];
    let lookup = fixture.lookup(&query);

    let mut wave = Vec::new();
    // Keep every reply blocked until all three owner RPCs have arrived.
    for _ in 0..3 {
        let call = next(&mut calls).await;
        call.check(&query);
        wave.push(call);
    }
    wave.sort_by_key(|call| call.member);
    assert_eq!(
        wave.iter().map(|call| call.member).collect::<Vec<_>>(),
        [0, 1, 2]
    );

    let other = [present, a.clone()];
    let serial = fixture.lookup(&other);
    for (member, missing) in [vec![], vec![], vec![a.clone()]].into_iter().enumerate() {
        let call = next(&mut calls).await;
        assert_eq!(call.member, member);
        call.check(&other);
        quiet(&mut calls).await;
        call.finish(missing);
    }
    assert_eq!(serial.await.unwrap().unwrap(), std::slice::from_ref(&a));
    assert!(
        !lookup.is_finished(),
        "held wave completed before its peer replies"
    );

    let missing = [vec![b.clone(), a.clone()], vec![c.clone()], vec![]];
    for call in wave.into_iter().rev() {
        let response = missing[call.member].clone();
        call.finish(response);
    }
    assert_eq!(
        lookup.await.unwrap().unwrap(),
        [a.clone(), c.clone(), b, a, c]
    );
    assert_eq!(fixture.visits(), [2, 2, 2]);
    fixture.finish().await;
}

#[tokio::test]
async fn strict_and_two_ack_distinguish_one_outage_from_two() {
    let a = digest(b"missing at the first survivor");
    let b = digest(b"missing at the second survivor");
    let query = [b.clone(), a.clone(), b.clone()];

    for parallel in [false, true] {
        for two_ack in [false, true] {
            for failures in [1, 2] {
                // An explicit peer deadline drives the same cooldown
                // transition without waiting for wall-clock RPC expiry.
                let second = if failures == 2 {
                    Err(Code::DeadlineExceeded)
                } else {
                    Ok(vec![a.clone()])
                };
                let fixture = Fixture::start(
                    parallel,
                    two_ack,
                    [Err(Code::DeadlineExceeded), second, Ok(vec![b.clone()])].map(Script::Fixed),
                )
                .await;
                let result = fixture.lookup(&query).await.unwrap();
                if two_ack && failures == 1 {
                    assert_eq!(result.unwrap(), query);
                    assert_eq!(fixture.visits(), [1, 1, 1]);
                    // The cooldown consumes the single omission. Both
                    // healthy members still contribute to the second result.
                    assert_eq!(fixture.lookup(&query).await.unwrap().unwrap(), query);
                    assert_eq!(fixture.visits(), [1, 2, 2]);
                } else {
                    let error = result.unwrap_err();
                    assert_eq!(
                        error.code(),
                        Code::DeadlineExceeded,
                        "parallel={parallel} two_ack={two_ack} failures={failures}: {error}"
                    );
                    if two_ack {
                        assert_eq!(fixture.visits()[..2], [1, 1]);
                    }
                }
                fixture.finish().await;
            }
        }
    }
}

#[tokio::test]
async fn malformed_replies_and_fatal_status_are_never_tolerated() {
    let requested = digest(b"requested");
    let wrong_size = Digest {
        size_bytes: requested.size_bytes + 1,
        ..requested.clone()
    };
    let bad_hash = Digest {
        hash: "bad hash".to_owned(),
        ..requested.clone()
    };
    let cases = [
        (Ok(vec![digest(b"not requested")]), Code::DataLoss),
        (Ok(vec![wrong_size]), Code::DataLoss),
        (Ok(vec![bad_hash]), Code::DataLoss),
        (Err(Code::PermissionDenied), Code::PermissionDenied),
    ];
    for parallel in [false, true] {
        for two_ack in [false, true] {
            for (reply, code) in &cases {
                // In two-ack mode the separately tolerable transient error
                // cannot mask a malformed reply or a fatal gRPC status.
                let first = if two_ack {
                    Err(Code::Unavailable)
                } else {
                    Ok(vec![])
                };
                let fixture = Fixture::start(
                    parallel,
                    two_ack,
                    [first, reply.clone(), Ok(vec![])].map(Script::Fixed),
                )
                .await;
                let error = fixture
                    .lookup(std::slice::from_ref(&requested))
                    .await
                    .unwrap()
                    .unwrap_err();
                assert_eq!(
                    error.code(),
                    *code,
                    "parallel={parallel} two_ack={two_ack} reply={reply:?}: {error}"
                );
                assert_eq!(fixture.visits()[1], 1);
                fixture.finish().await;
            }
        }
    }
}

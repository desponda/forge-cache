//! Independent quorum router checks for owner availability and transfer admission.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "support/catalog_rpc.rs"]
mod catalog_rpc;
#[path = "support/restart_ports.rs"]
mod restart_ports;
#[allow(dead_code)]
mod support;

#[path = "catalog_presence/capacity_smoke.rs"]
mod capacity_smoke;
#[path = "catalog_presence/inventory_smoke.rs"]
mod inventory_smoke;
#[path = "catalog_presence/metrics.rs"]
mod metrics;
#[path = "catalog_presence/owner_status.rs"]
mod owner_status;
#[path = "catalog_presence/repair_meter.rs"]
mod repair_meter;
#[path = "catalog_presence/repeated.rs"]
mod repeated;
#[path = "catalog_presence/rollback_fixture.rs"]
mod rollback_fixture;
#[path = "catalog_presence/unpublished.rs"]
mod unpublished;
#[path = "catalog_presence/upload_lifetime.rs"]
mod upload_lifetime;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Generated upstream bindings.
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use catalog_rpc::{CLUSTER, Endpoint, Unary, VOTERS, configuration, seal};
use prost::Message;
use sha2::{Digest as _, Sha256};
use std::{
    convert::Infallible,
    fs,
    net::{Ipv4Addr, SocketAddrV4},
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Request, Response, Status,
    body::Body,
    client::Grpc,
    codegen::http,
    transport::{Channel, Server},
};
use tonic_prost::ProstCodec;

const START: Duration = Duration::from_secs(8);
const CALL: Duration = Duration::from_secs(4);
const PROBE: &[u8] = b"forge-readiness-v1";
const CONFIG: &[u8] = b"/forge/v1/config";
const USAGE: &[u8] = b"/forge/v1/usage";
const MEMBERS: &str = "/etcdserverpb.Cluster/MemberList";
const TXN: &str = "/etcdserverpb.KV/Txn";
const FIND: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs";
const CAPS: &str = "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities";
const REPLICA: &str = "x-forge-static-replica-v1";

#[derive(Clone, PartialEq, Message)]
struct Empty {}

#[derive(Clone, PartialEq, Message)]
struct Digest {
    #[prost(string, tag = "1")]
    hash: String,
    #[prost(int64, tag = "2")]
    size_bytes: i64,
}

// The request and response both carry their repeated digest in field 2.
// The readiness request uses the default instance and digest function.
#[derive(Clone, PartialEq, Message)]
struct Digests {
    #[prost(message, repeated, tag = "2")]
    digests: Vec<Digest>,
}

#[derive(Clone, PartialEq, Message)]
struct Header {
    #[prost(uint64, tag = "1")]
    cluster: u64,
    #[prost(uint64, tag = "2")]
    voter: u64,
    #[prost(int64, tag = "3")]
    revision: i64,
    #[prost(uint64, tag = "4")]
    term: u64,
}

fn header(voter: u64) -> Header {
    Header {
        cluster: CLUSTER,
        voter,
        revision: 1,
        term: 1,
    }
}

#[derive(Clone, PartialEq, Message)]
struct ListRequest {
    #[prost(bool, tag = "1")]
    linearizable: bool,
}

#[derive(Clone, PartialEq, Message)]
struct Voter {
    #[prost(uint64, tag = "1")]
    id: u64,
}

#[derive(Clone, PartialEq, Message)]
struct ListReply {
    #[prost(message, optional, tag = "1")]
    header: Option<Header>,
    #[prost(message, repeated, tag = "2")]
    voters: Vec<Voter>,
}

// Keep submessage bytes so the fixture accepts only exact comparisons and
// operations, including the publication transactions in upload_lifetime.
#[derive(Clone, PartialEq, Message)]
struct Transaction {
    #[prost(bytes, repeated, tag = "1")]
    comparisons: Vec<Vec<u8>>,
    #[prost(bytes, repeated, tag = "2")]
    success: Vec<Vec<u8>>,
    #[prost(bytes, repeated, tag = "3")]
    failure: Vec<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
struct ConfigComparison {
    #[prost(int32, tag = "2")]
    target: i32,
    #[prost(bytes, tag = "3")]
    key: Vec<u8>,
    #[prost(bytes, tag = "7")]
    value: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct Revision {
    #[prost(int32, tag = "2")]
    target: i32,
    #[prost(bytes, tag = "3")]
    key: Vec<u8>,
    #[prost(int64, optional, tag = "4")]
    version: Option<i64>,
    #[prost(int64, optional, tag = "6")]
    modified: Option<i64>,
}

#[derive(Clone, PartialEq, Message)]
struct ExactKey {
    #[prost(bytes, tag = "1")]
    key: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct Operation {
    #[prost(message, optional, tag = "1")]
    get: Option<ExactKey>,
}

#[derive(Clone, PartialEq, Message)]
struct Row {
    #[prost(bytes, tag = "1")]
    key: Vec<u8>,
    #[prost(int64, tag = "2")]
    created: i64,
    #[prost(int64, tag = "3")]
    revision: i64,
    #[prost(int64, tag = "4")]
    version: i64,
    #[prost(bytes, tag = "5")]
    value: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct RangeReply {
    #[prost(message, repeated, tag = "2")]
    rows: Vec<Row>,
    #[prost(int64, tag = "4")]
    count: i64,
}

#[derive(Clone, PartialEq, Message)]
struct ReadReply {
    #[prost(message, optional, tag = "1")]
    range: Option<RangeReply>,
    #[prost(message, optional, tag = "2")]
    written: Option<Empty>,
}

#[derive(Clone, PartialEq, Message)]
struct TransactionReply {
    #[prost(message, optional, tag = "1")]
    header: Option<Header>,
    #[prost(bool, tag = "2")]
    applied: bool,
    #[prost(message, repeated, tag = "3")]
    responses: Vec<ReadReply>,
}

#[derive(Clone)]
struct Membership(u64);

#[tonic::async_trait]
impl Endpoint for Membership {
    type Input = ListRequest;
    type Output = ListReply;
    const SERVICE: &'static str = "etcdserverpb.Cluster";
    const PATH: &'static str = MEMBERS;

    async fn reply(&self, request: ListRequest) -> Result<ListReply, Status> {
        if !request.linearizable {
            return Err(Status::invalid_argument(
                "fixture requires linearizable membership",
            ));
        }
        Ok(ListReply {
            header: Some(header(self.0)),
            voters: VOTERS.map(|id| Voter { id }).into(),
        })
    }
}

struct MetadataFixture {
    config: Vec<u8>,
    bootstrap: Transaction,
    ready: Transaction,
    probe: Transaction,
    usage: Vec<u8>,
    published_probe: Option<Row>,
    uploads: Option<upload_lifetime::Publications>,
    repeated: Option<repeated::Repeated>,
}

#[derive(Clone)]
struct Catalog(u64, Arc<MetadataFixture>);

#[tonic::async_trait]
impl Endpoint for Catalog {
    type Input = Transaction;
    type Output = TransactionReply;
    const SERVICE: &'static str = "etcdserverpb.KV";
    const PATH: &'static str = TXN;

    async fn reply(&self, request: Transaction) -> Result<TransactionReply, Status> {
        if let Some(repeated) = &self.1.repeated {
            return repeated.transact(self.0, &request);
        }
        if let Some(uploads) = &self.1.uploads
            && let Some(error) = uploads.hold(&request).await
        {
            return Err(error);
        }
        let mut responses = Vec::new();
        let revision = self
            .1
            .published_probe
            .as_ref()
            .map_or(1, |row| row.revision);
        if request == self.1.bootstrap {
            responses.push(ReadReply {
                written: None,
                range: Some(RangeReply {
                    rows: vec![Row {
                        key: CONFIG.to_vec(),
                        created: 1,
                        revision: 1,
                        version: 1,
                        value: self.1.config.clone(),
                    }],
                    count: 1,
                }),
            });
        } else if request == self.1.probe
            || self
                .1
                .uploads
                .as_ref()
                .is_some_and(|uploads| uploads.is_unpublished_read(&request))
        {
            let receipt = self
                .1
                .published_probe
                .as_ref()
                .filter(|_| request == self.1.probe);
            responses.push(ReadReply {
                written: None,
                range: Some(RangeReply {
                    rows: receipt.cloned().into_iter().collect(),
                    count: i64::from(receipt.is_some()),
                }),
            });
        } else if request != self.1.ready {
            return Err(Status::invalid_argument(
                "unexpected fixture catalog transaction",
            ));
        }
        responses.push(ReadReply {
            written: None,
            range: Some(RangeReply {
                rows: vec![Row {
                    key: USAGE.to_vec(),
                    created: 1,
                    revision,
                    version: revision,
                    value: self.1.usage.clone(),
                }],
                count: 1,
            }),
        });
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

fn get(key: &[u8]) -> Vec<u8> {
    Operation {
        get: Some(ExactKey { key: key.to_vec() }),
    }
    .encode_to_vec()
}

fn catalog_fixture(config: Vec<u8>) -> MetadataFixture {
    let bootstrap = Transaction {
        comparisons: vec![
            ConfigComparison {
                target: 3,
                key: CONFIG.to_vec(),
                value: config.clone(),
            }
            .encode_to_vec(),
        ],
        success: vec![get(CONFIG), get(USAGE)],
        failure: vec![],
    };
    let ready = Transaction {
        comparisons: vec![
            Revision {
                target: 2,
                key: CONFIG.to_vec(),
                version: None,
                modified: Some(1),
            }
            .encode_to_vec(),
        ],
        success: vec![get(USAGE)],
        failure: vec![],
    };
    let mut key = b"/forge/v1/b/".to_vec();
    key.extend(Sha256::digest(PROBE));
    key.extend((PROBE.len() as u64).to_be_bytes());
    let mut probe = ready.clone();
    probe.success.insert(0, get(&key));

    MetadataFixture {
        config,
        bootstrap,
        ready,
        probe,
        usage: seal(USAGE, &[0; 24]),
        published_probe: None,
        uploads: None,
        repeated: None,
    }
}

async fn unary<I, O>(
    address: SocketAddrV4,
    path: &'static str,
    input: I,
) -> Result<Response<O>, Status>
where
    I: Message + Send + Sync + 'static,
    O: Message + Default + Send + Sync + 'static,
{
    timeout(CALL, async {
        let channel = Channel::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .expect("connect fixture endpoint");
        let mut client = Grpc::new(channel).max_decoding_message_size(4096);
        client.ready().await.expect("ready fixture transport");
        client
            .unary(
                Request::new(input),
                http::uri::PathAndQuery::from_static(path),
                ProstCodec::default(),
            )
            .await
    })
    .await
    .unwrap_or_else(|_| panic!("fixture deadline for {path}"))
}

async fn pin(owner: &Service) -> [u8; 32] {
    let response = unary::<_, Empty>(owner.ready.address, CAPS, Empty {})
        .await
        .expect("owner capabilities");
    let id = response
        .metadata()
        .get(REPLICA)
        .expect("standard owner pin")
        .to_str()
        .unwrap();
    assert_eq!(id.len(), 64);
    std::array::from_fn(|i| u8::from_str_radix(&id[2 * i..2 * i + 2], 16).unwrap())
}

fn probe_digest() -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(PROBE)),
        size_bytes: PROBE.len() as i64,
    }
}

async fn probe(service: &Service) -> Result<Digests, Status> {
    unary::<_, Digests>(
        service.ready.address,
        FIND,
        Digests {
            digests: vec![probe_digest()],
        },
    )
    .await
    .map(Response::into_inner)
}

fn start_router(root: &TestRoot, config: &Path) -> Service {
    start_router_with_policy(root, config, 3)
}

fn start_router_with_policy(root: &TestRoot, config: &Path, acknowledgements: u8) -> Service {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("FORGE_MIRROR_ACKS", acknowledgements.to_string())
        .arg("quorum-router")
        .arg(config)
        .arg("0");
    root.start(command, START)
        .expect("catalog router readiness")
}

// An enrolled owner must keep its endpoint across stop and reopen. A
// port-zero bind can otherwise give its stopped address to a sibling.
fn start_restartable_owners<const N: usize>(
    root: &TestRoot,
    mut command: impl FnMut(usize, u16) -> Command,
) -> [Service; N] {
    let reservations: [_; N] = restart_ports::reserve().expect("reserve enrolled owner endpoints");
    let mut reservations = reservations.into_iter();
    std::array::from_fn(|slot| {
        let port = restart_ports::release(reservations.next().unwrap());
        let owner = root.start(command(slot, port), START).expect("owner ready");
        assert_eq!(owner.ready.address.port(), port);
        owner
    })
}

fn stop(service: &mut Service) {
    let exit = service.terminate(START).expect("stop fixture process");
    assert!(exit.status.success(), "{exit:?}");
}

fn refused(phase: &str, result: Result<Digests, Status>) {
    let error = result.expect_err(phase);
    assert!(
        matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded),
        "{phase}: {error}"
    );
}

struct MetadataLab {
    config: PathBuf,
    voters: [SocketAddrV4; 3],
    fixture: Arc<MetadataFixture>,
    tasks: JoinSet<()>,
}

async fn start_metadata(
    root: &TestRoot,
    owner_ports: [u16; 3],
    pins: [[u8; 32]; 3],
    make_fixture: impl FnOnce(Vec<u8>) -> MetadataFixture,
) -> MetadataLab {
    let mut listeners = Vec::new();
    for _ in VOTERS {
        listeners.push(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
    }
    let voters = std::array::from_fn(|index| listeners[index].local_addr().unwrap().port());
    let bytes = configuration(voters, owner_ports, pins);
    let config = root.path().join("catalog.conf");
    fs::write(&config, &bytes).unwrap();
    let fixture = Arc::new(make_fixture(bytes));
    let mut tasks = JoinSet::new();
    for (voter, listener) in VOTERS.into_iter().zip(listeners) {
        let catalog = Catalog(voter, fixture.clone());
        tasks.spawn(async move {
            Server::builder()
                .add_service(Unary(Membership(voter)))
                .add_service(Unary(catalog))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
    }
    MetadataLab {
        config,
        voters: voters.map(|port| SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)),
        fixture,
        tasks,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_readiness_requires_two_available_pinned_owners() {
    let root = TestRoot::new().unwrap();
    let paths = ["first", "second", "third"].map(|name| root.store(name).unwrap());
    let mut owners: [_; 3] =
        start_restartable_owners(&root, |slot, port| root.owner(&paths[slot], port));
    let owner_ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let (first_pin, second_pin, third_pin) =
        tokio::join!(pin(&owners[0]), pin(&owners[1]), pin(&owners[2]));
    let mut metadata = start_metadata(
        &root,
        owner_ports,
        [first_pin, second_pin, third_pin],
        catalog_fixture,
    )
    .await;
    let mut router = start_router(&root, &metadata.config);
    let mut cold_router = start_router(&root, &metadata.config);
    assert_eq!(
        probe(&router)
            .await
            .expect("all three owners healthy")
            .digests,
        [probe_digest()]
    );
    stop(&mut owners[2]);
    assert_eq!(
        probe(&router).await.expect("one stopped owner").digests,
        [probe_digest()]
    );

    let replacement = root.store("wrong-owner").unwrap();
    let mut wrong = root
        .start(root.owner(&replacement, owner_ports[2]), START)
        .unwrap();
    assert_ne!(pin(&wrong).await, third_pin);
    assert_eq!(
        probe(&wrong)
            .await
            .expect("replacement owner is responsive")
            .digests,
        [probe_digest()]
    );
    // Both correctly pinned owners remain responsive. An ordinary missing
    // third owner is tolerable, but a third owner with the wrong pin is fatal.
    let (live_first, live_second) = tokio::join!(pin(&owners[0]), pin(&owners[1]));
    assert_eq!([live_first, live_second], [first_pin, second_pin]);
    // The cold router has no cached connections or cooldown on that port.
    let wrong_identity = probe(&cold_router)
        .await
        .expect_err("two healthy owners must not mask a wrong storage member");
    assert_eq!(wrong_identity.code(), Code::Unavailable);
    assert_eq!(wrong_identity.message(), "wrong storage member");
    stop(&mut wrong);
    stop(&mut owners[1]);
    let two_down = probe(&router).await;
    stop(&mut owners[0]);
    let three_down = probe(&router).await;

    let reply =
        unary::<_, TransactionReply>(metadata.voters[0], TXN, metadata.fixture.probe.clone())
            .await
            .expect("metadata remained healthy")
            .into_inner();
    assert!(reply.applied);
    assert_eq!(reply.responses[0].range.as_ref().unwrap().count, 0);
    for service in [&router, &cold_router] {
        unary::<_, Empty>(service.ready.address, CAPS, Empty {})
            .await
            .expect("router transport remained live while presence was refused");
    }
    stop(&mut router);
    stop(&mut cold_router);
    metadata.tasks.shutdown().await;

    refused("two stopped pinned owners", two_down);
    refused("all pinned owners stopped", three_down);
}

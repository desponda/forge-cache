#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
//! Exercise FindMissingBlobs group scheduling through identity-pinned loopback peers.
//! Run with cargo test --locked --offline --manifest-path native/service/Cargo.toml --test group_parallel.

#[allow(dead_code)] // Only the shared router supervisor is needed.
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use sha2::{Digest as _, Sha256};
use std::{
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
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
const GROUPS: usize = 4;
const MEMBERS: usize = 3;
const START: Duration = Duration::from_secs(10);
const EVENT: Duration = Duration::from_secs(3);
// The arrival deadline must fire before the router's five-second peer timeout.
const RPC: Duration = Duration::from_secs(8);
const CLEANUP: Duration = Duration::from_secs(2);

type Reply = Result<Vec<Digest>, Code>;
type Lookup = Result<Vec<Digest>, Status>;

fn digest(group: usize, name: u8) -> Digest {
    // A four-group initial layout uses the low two bits of the first byte.
    for nonce in 0..=u8::MAX {
        let hash = Sha256::digest([name, nonce]);
        if usize::from(hash[0] & 3) == group {
            return Digest {
                hash: format!("{hash:x}"),
                size_bytes: 2,
            };
        }
    }
    panic!("no fixture digest for group {group} and label {name}");
}

struct Group {
    query: Vec<Digest>,
    replies: [Reply; MEMBERS],
    allowed: AtomicBool,
    released: [watch::Sender<bool>; MEMBERS],
}

impl Group {
    fn new(query: Vec<Digest>, missing: [Vec<Digest>; MEMBERS]) -> Self {
        Self {
            query,
            replies: missing.map(Ok),
            allowed: AtomicBool::new(false),
            released: std::array::from_fn(|_| watch::channel(false).0),
        }
    }

    fn allow(&self) {
        self.allowed.store(true, Ordering::Release);
    }

    fn release(&self) {
        for member in 0..MEMBERS {
            self.release_member(member);
        }
    }

    fn release_member(&self, member: usize) {
        assert!(self.allowed.load(Ordering::Acquire));
        assert!(!self.released[member].send_replace(true));
    }
}

struct Query {
    input: Vec<Digest>,
    expected: Vec<Digest>,
    groups: [Group; GROUPS],
}

impl Query {
    fn primary() -> Self {
        let [a, b, c, d, present] = [
            digest(0, b'a'),
            digest(2, b'b'),
            digest(3, b'c'),
            digest(0, b'd'),
            digest(0, b'p'),
        ];
        let other_size = Digest {
            size_bytes: 3,
            ..b.clone()
        };
        Self {
            input: vec![
                b.clone(),
                a.clone(),
                present.clone(),
                c.clone(),
                other_size.clone(),
                b.clone(),
                d.clone(),
                a.clone(),
            ],
            expected: vec![
                b.clone(),
                a.clone(),
                c.clone(),
                b.clone(),
                d.clone(),
                a.clone(),
            ],
            groups: [
                Group::new(
                    vec![a.clone(), present, d.clone(), a.clone()],
                    [vec![d.clone(), a], vec![], vec![d]],
                ),
                Group::new(Vec::new(), [vec![], vec![], vec![]]),
                Group::new(
                    vec![b.clone(), other_size, b.clone()],
                    [vec![], vec![b.clone(), b], vec![]],
                ),
                Group::new(vec![c.clone()], [vec![], vec![], vec![c]]),
            ],
        }
    }

    fn probe() -> Self {
        let a = digest(1, b'w');
        let b = digest(3, b'x');
        Self {
            input: vec![b.clone(), a.clone()],
            expected: vec![b.clone(), a.clone()],
            groups: [
                Group::new(Vec::new(), [vec![], vec![], vec![]]),
                Group::new(vec![a.clone()], [vec![a], vec![], vec![]]),
                Group::new(Vec::new(), [vec![], vec![], vec![]]),
                Group::new(vec![b.clone()], [vec![b], vec![], vec![]]),
            ],
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Visit {
    query: usize,
    group: usize,
    member: usize,
    allowed: bool,
    replied: bool,
}

#[derive(Clone)]
struct Peer {
    group: usize,
    member: usize,
    identity: MetadataValue<Ascii>,
    queries: Arc<[Query]>,
    events: mpsc::Sender<Visit>,
}

#[tonic::async_trait]
impl Capabilities for Peer {
    async fn get_capabilities(
        &self,
        _: Request<GetCapabilitiesRequest>,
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
            return Err(Status::failed_precondition("wrong fixture peer pin"));
        }
        let request = request.into_inner();
        if !request.instance_name.is_empty() || request.digest_function != 1 {
            return Err(Status::invalid_argument("wrong fixture lookup scope"));
        }
        let Some((query, plan)) = self.queries.iter().enumerate().find_map(|(i, query)| {
            let plan = &query.groups[self.group];
            (!plan.query.is_empty() && plan.query == request.blob_digests).then_some((i, plan))
        }) else {
            return Err(Status::invalid_argument("wrong group lookup contents"));
        };
        let arrival = Visit {
            query,
            group: self.group,
            member: self.member,
            allowed: plan.allowed.load(Ordering::Acquire),
            replied: false,
        };
        let record = |event| {
            self.events
                .try_send(event)
                .map_err(|_| Status::internal("fixture event ledger full"))
        };
        record(arrival)?;
        if !arrival.allowed {
            return Err(Status::internal(
                "group dispatched before its predecessor was released",
            ));
        }
        timeout(
            RPC,
            plan.released[self.member]
                .subscribe()
                .wait_for(|released| *released),
        )
        .await
        .map_err(|_| Status::internal("fixture gate timed out"))?
        .map_err(|_| Status::internal("fixture gate closed"))?;
        record(Visit {
            replied: true,
            ..arrival
        })?;
        match &plan.replies[self.member] {
            Ok(missing) => Ok(Response::new(FindMissingBlobsResponse {
                missing_blob_digests: missing.clone(),
            })),
            Err(code) => Err(Status::new(*code, "scripted owner outage")),
        }
    }
}

#[derive(Clone, Copy, Default)]
struct GroupVisits {
    arrivals: [bool; MEMBERS],
    replies: [bool; MEMBERS],
}

struct Fixture {
    router: Service,
    peers: JoinSet<()>,
    client: ContentAddressableStorageClient<Channel>,
    queries: Arc<[Query]>,
    visits: Vec<[GroupVisits; GROUPS]>,
    events: mpsc::Receiver<Visit>,
}

impl Fixture {
    async fn start(parallel: bool, queries: Vec<Query>) -> Self {
        let queries: Arc<[Query]> = queries.into();
        let visits = vec![[GroupVisits::default(); GROUPS]; queries.len()];
        let (events, receiver) = mpsc::channel(2 * GROUPS * MEMBERS * queries.len());
        let mut peers = JoinSet::new();
        let mut ports = [[0; MEMBERS]; GROUPS];
        for (group, ports) in ports.iter_mut().enumerate() {
            for (member, port) in ports.iter_mut().enumerate() {
                let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
                *port = listener.local_addr().unwrap().port();
                let peer = Peer {
                    group,
                    member,
                    identity: format!("{:064x}", group * MEMBERS + member + 1)
                        .parse()
                        .unwrap(),
                    queries: queries.clone(),
                    events: events.clone(),
                };
                peers.spawn(async move {
                    Server::builder()
                        .add_service(CapabilitiesServer::new(peer.clone()))
                        .add_service(ContentAddressableStorageServer::new(peer))
                        .serve_with_incoming(TcpListenerStream::new(listener))
                        .await
                        .expect("serve loopback lookup fixture");
                });
            }
        }
        drop(events);
        let router = spawn_blocking(move || {
            let root = TestRoot::new().unwrap();
            let directory = root.store("actions").unwrap();
            let mut command = root.router(&directory, 0, &ports);
            if parallel {
                command.env("FORGE_CLUSTER_PARALLEL", "1");
            }
            root.start(command, START)
                .expect("start group lookup router")
        })
        .await
        .unwrap();
        let channel = Endpoint::from_shared(format!("http://{}", router.ready.address))
            .unwrap()
            .connect_timeout(EVENT)
            .connect()
            .await
            .expect("connect to group lookup router");
        Self {
            router,
            peers,
            client: ContentAddressableStorageClient::new(channel).max_decoding_message_size(4096),
            queries,
            visits,
            events: receiver,
        }
    }

    fn lookup(&self, query: usize) -> JoinHandle<Lookup> {
        let mut client = self.client.clone();
        let mut request = Request::new(FindMissingBlobsRequest {
            blob_digests: self.queries[query].input.clone(),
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

    fn group(&self, query: usize, group: usize) -> &Group {
        &self.queries[query].groups[group]
    }

    fn record(&mut self, event: Visit) {
        assert!(event.allowed, "unexpected early group dispatch: {event:?}");
        let group = &mut self.visits[event.query][event.group];
        let visits = if event.replied {
            assert!(
                group.arrivals[event.member],
                "reply before arrival: {event:?}"
            );
            &mut group.replies
        } else {
            &mut group.arrivals
        };
        assert!(
            !std::mem::replace(&mut visits[event.member], true),
            "duplicate peer event: {event:?}"
        );
    }

    async fn wait_for(&mut self, query: usize, group: usize, replied: bool, count: usize) {
        timeout(EVENT, async {
            loop {
                let visits = &self.visits[query][group];
                let flags = if replied {
                    visits.replies
                } else {
                    visits.arrivals
                };
                if flags.into_iter().filter(|value| *value).count() >= count {
                    return;
                }
                let event = self.events.recv().await.expect("fixture peers exited");
                self.record(event);
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "query {query} group {group} did not reach {count} {} events; observed {:?}",
                if replied { "reply" } else { "arrival" },
                if replied {
                    self.visits[query][group].replies
                } else {
                    self.visits[query][group].arrivals
                }
            )
        });
    }

    async fn check_success(&mut self, query: usize, lookup: JoinHandle<Lookup>) {
        assert_eq!(lookup.await.unwrap().unwrap(), self.queries[query].expected);
        self.drain();
        for (group, visits) in self.visits[query].iter().enumerate() {
            let expected = !self.group(query, group).query.is_empty();
            assert_eq!(visits.arrivals, [expected; MEMBERS], "group {group}");
            assert_eq!(visits.replies, [expected; MEMBERS], "group {group}");
        }
    }

    fn drain(&mut self) {
        while let Ok(event) = self.events.try_recv() {
            self.record(event);
        }
    }

    async fn finish(mut self) {
        let exit = spawn_blocking(move || self.router.terminate(CLEANUP))
            .await
            .unwrap()
            .unwrap();
        assert!(exit.status.success(), "{exit:?}");
        timeout(CLEANUP, self.peers.shutdown()).await.unwrap();
    }
}

#[tokio::test]
async fn default_lookup_keeps_groups_serial_and_preserves_request_order() {
    let mut fixture = Fixture::start(false, vec![Query::primary(), Query::probe()]).await;
    fixture.group(0, 0).allow();
    let primary = fixture.lookup(0);
    fixture.wait_for(0, 0, false, 1).await;

    // Use an independent two-group lookup as a progress witness while the
    // primary group is gated. No clock interval determines dispatch order.
    fixture.group(1, 1).allow();
    let probe = fixture.lookup(1);
    fixture.wait_for(1, 1, false, 1).await;
    fixture.group(1, 3).allow();
    fixture.group(1, 1).release();
    fixture.wait_for(1, 3, false, 1).await;
    fixture.group(1, 3).release();
    fixture.check_success(1, probe).await;
    assert!(!primary.is_finished());

    for (previous, next) in [(0, 2), (2, 3)] {
        fixture.group(0, previous).release_member(0);
        fixture.group(0, previous).release_member(1);
        fixture.wait_for(0, previous, true, 2).await;
        fixture.group(0, next).allow();
        fixture.group(0, previous).release_member(2);
        fixture.wait_for(0, next, false, 1).await;
    }
    fixture.group(0, 3).release();
    fixture.check_success(0, primary).await;
    fixture.finish().await;
}

#[tokio::test]
async fn opt_in_overlaps_two_nonempty_groups_and_reserves_one_extra_group_router_wide() {
    let mut fixture = Fixture::start(true, vec![Query::primary(), Query::probe()]).await;
    fixture.group(0, 0).allow();
    fixture.group(0, 2).allow();
    let primary = fixture.lookup(0);
    // Neither group obtains any reply until both have actually dispatched.
    fixture.wait_for(0, 0, false, 1).await;
    fixture.wait_for(0, 2, false, 1).await;

    // Both primary groups are still gated. A competing lookup must use
    // serial group scheduling while the router-wide spare group is held.
    fixture.group(1, 1).allow();
    let probe = fixture.lookup(1);
    fixture.wait_for(1, 1, false, 1).await;
    fixture.group(0, 2).release();
    fixture.wait_for(0, 2, true, MEMBERS).await;
    fixture.group(0, 0).release_member(0);
    fixture.group(0, 0).release_member(1);
    fixture.wait_for(0, 0, true, 2).await;
    fixture.group(1, 3).allow();
    fixture.group(1, 1).release();
    fixture.wait_for(1, 3, false, 1).await;
    fixture.group(1, 3).release();
    fixture.check_success(1, probe).await;
    assert!(
        !primary.is_finished(),
        "the other half of the pair is still held"
    );

    fixture.group(0, 3).allow();
    fixture.group(0, 0).release_member(2);
    fixture.wait_for(0, 3, false, 1).await;
    fixture.group(0, 3).release();
    fixture.check_success(0, primary).await;
    fixture.finish().await;
}

#[tokio::test]
async fn paired_failures_use_group_order_and_do_not_start_the_next_group() {
    for (earlier, later) in [
        (Code::DataLoss, Code::Unavailable),
        (Code::Unavailable, Code::DataLoss),
    ] {
        let mut input = Query::primary();
        for (group, error) in [(0, earlier), (2, later)] {
            input.groups[group].replies = std::array::from_fn(|_| {
                if error == Code::DataLoss {
                    let mut malformed = input.groups[group].query[0].clone();
                    malformed.size_bytes += 100;
                    Ok(vec![malformed])
                } else {
                    Err(error)
                }
            });
        }
        let mut fixture = Fixture::start(true, vec![input]).await;
        fixture.group(0, 0).allow();
        fixture.group(0, 2).allow();
        let primary = fixture.lookup(0);
        fixture.wait_for(0, 0, false, 1).await;
        fixture.wait_for(0, 2, false, 1).await;
        fixture.group(0, 2).release();
        fixture.wait_for(0, 2, true, 1).await;
        assert!(
            !primary.is_finished(),
            "later group error masked the held earlier group"
        );
        fixture.group(0, 0).release();
        assert_eq!(primary.await.unwrap().unwrap_err().code(), earlier);
        fixture.drain();
        assert_eq!(fixture.visits[0][3].arrivals, [false; MEMBERS]);
        fixture.finish().await;
    }
}

use super::*;
use crate::{
    frontend::owner::Owner,
    incoming::{AdmissionLayer, REPLICA, WRONG_MEMBER, member_header},
    wire::forge::migration::v1::{
        Entry,
        migration_server::{Migration, MigrationServer},
    },
};
use std::{
    net::Ipv4Addr,
    sync::{Arc, Mutex},
};
use tokio::{
    net::TcpListener,
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};
use tonic::{
    Code, Request, Response, Status,
    transport::{Channel, Server, server::TcpIncoming},
};
use tower::{ServiceBuilder, util::MapRequestLayer};

const CURSOR: Key = [10; 32];
const WAIT: Duration = Duration::from_millis(6500);

#[derive(Clone)]
enum Behavior {
    Ready,
    RefuseOnce(Code, &'static str),
    Busy,
}

fn store_busy() -> Behavior {
    Behavior::RefuseOnce(Code::Unavailable, "store busy")
}

#[derive(Default)]
struct Trace {
    attempts: usize,
    handled: usize,
    wrong_cursor: bool,
    wrong_pin: bool,
}

#[derive(Clone)]
struct Script {
    behavior: Behavior,
    entries: ListResponse,
    trace: Arc<Mutex<Trace>>,
}

#[tonic::async_trait]
impl Migration for Script {
    async fn list_cas(
        &self,
        request: Request<ListRequest>,
    ) -> std::result::Result<Response<ListResponse>, Status> {
        let first = {
            let mut trace = self.trace.lock().unwrap();
            let first = trace.handled == 0;
            trace.handled += 1;
            trace.wrong_cursor |= request.into_inner().after.as_slice() != CURSOR;
            first
        };
        match self.behavior {
            Behavior::RefuseOnce(code, message) if first => Err(Status::new(code, message)),
            Behavior::Busy => {
                // The first busy reply leaves just one second. The second
                // request must expire before it can return another busy reply.
                sleep(Duration::from_secs(4)).await;
                Err(Status::unavailable("store busy"))
            }
            _ => Ok(Response::new(self.entries.clone())),
        }
    }
}

struct Peer {
    frontend: Frontend,
    trace: Arc<Mutex<Trace>>,
    server: JoinHandle<()>,
}

impl Peer {
    async fn start(slot: u8, rows: &[u8], behavior: Behavior, wrong_identity: bool) -> Self {
        let expected = member_header(&[slot; 32]);
        let actual = if wrong_identity {
            member_header(&[99; 32])
        } else {
            expected.clone()
        };
        let observed = expected.clone();
        let trace = Arc::new(Mutex::new(Trace::default()));
        let wire_trace = trace.clone();
        let map_request =
            MapRequestLayer::new(move |request: hyper::Request<tonic::body::Body>| {
                // Observe attempts before owner admission so wrong-pin requests
                // count even though they never reach the migration handler.
                let mut wire = wire_trace.lock().unwrap();
                wire.attempts += 1;
                let mut pins = request.headers().get_all(REPLICA).iter();
                wire.wrong_pin |= pins.next() != Some(&observed) || pins.next().is_some();
                request
            });
        let script = Script {
            behavior,
            entries: ListResponse {
                entries: rows
                    .iter()
                    .map(|&n| Entry {
                        digest: vec![n; 32],
                        size: u64::from(n) + 100,
                    })
                    .collect(),
                more: false,
            },
            trace: trace.clone(),
        };
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            Server::builder()
                .layer(
                    ServiceBuilder::new()
                        .layer(map_request)
                        .layer(AdmissionLayer::new(Some(actual))),
                )
                .add_service(MigrationServer::new(script))
                .serve_with_incoming(TcpIncoming::from(listener))
                .await
                .unwrap();
        });
        let endpoint = Channel::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_timeout(Duration::from_secs(2));
        let mut frontend = Frontend::new(Owner::new(endpoint, addr.port()), false);
        frontend.replica = Some(expected);
        Self {
            frontend,
            trace,
            server,
        }
    }

    fn attempts(&self) -> (usize, usize) {
        let trace = self.trace.lock().unwrap();
        assert!(!trace.wrong_cursor, "inventory request changed its cursor");
        assert!(!trace.wrong_pin, "inventory request changed its owner pin");
        (trace.attempts, trace.handled)
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn owners(behavior: Behavior, wrong_identity: bool) -> [Peer; 3] {
    [
        Peer::start(1, &[11, 16], Behavior::Ready, false).await,
        Peer::start(2, &[12, 16], behavior, wrong_identity).await,
        Peer::start(3, &[14, 19], Behavior::Ready, false).await,
    ]
}

fn frontends(peers: &[Peer; 3]) -> [Frontend; 3] {
    peers.each_ref().map(|peer| peer.frontend.clone())
}

fn assert_status(result: Result<Page>, code: Code, message: &str) {
    let error = result.expect_err("one inventory peer refused");
    let status = error
        .downcast_ref::<Status>()
        .unwrap_or_else(|| panic!("unexpected inventory error: {error}"));
    assert_eq!(status.code(), code);
    assert_eq!(status.message(), message);
}

#[tokio::test]
async fn live_inventory_retries_only_the_busy_peer_at_the_same_cursor() {
    let peers = owners(store_busy(), false).await;
    let merged = timeout(WAIT, live_page(&frontends(&peers), Some(CURSOR), 4))
        .await
        .expect("live inventory deadline")
        .expect("retry the busy peer");
    assert_eq!(
        merged,
        (
            vec![
                ([11; 32], 111),
                ([12; 32], 112),
                ([14; 32], 114),
                ([16; 32], 116)
            ],
            true
        )
    );
    assert_eq!(
        peers.each_ref().map(Peer::attempts),
        [(1, 1), (2, 2), (1, 1)]
    );
}

#[tokio::test]
async fn live_inventory_does_not_retry_other_statuses_or_a_wrong_owner() {
    for (code, message, wrong) in [
        (Code::Unavailable, "store busy upstream", false),
        (Code::ResourceExhausted, "store busy", false),
        (Code::Unavailable, WRONG_MEMBER, true),
    ] {
        let peers = owners(Behavior::RefuseOnce(code, message), wrong).await;
        let result = timeout(WAIT, live_page(&frontends(&peers), Some(CURSOR), ROWS))
            .await
            .expect("nonretryable inventory deadline");
        assert_status(result, code, message);
        assert_eq!(peers[1].attempts(), (1, usize::from(!wrong)));
    }
}

#[tokio::test]
async fn busy_retries_share_the_original_five_second_deadline() {
    let peers = owners(Behavior::Busy, false).await;
    let start = Instant::now();
    let result = timeout(WAIT, live_page(&frontends(&peers), Some(CURSOR), ROWS))
        .await
        .expect("live inventory exceeded its original deadline and scheduling slack");
    assert!(
        result.is_err(),
        "persistent store contention returned a page"
    );
    assert!(
        start.elapsed() >= Duration::from_millis(4750),
        "abandoned retries before the shared budget expired"
    );
    assert_eq!(peers[0].attempts(), (1, 1));
    assert_eq!(peers[2].attempts(), (1, 1));
    let (attempts, handled) = peers[1].attempts();
    assert!(
        attempts >= 2 && handled >= 2,
        "no retry followed the late busy response"
    );
}

#[tokio::test]
async fn scrub_inventory_tolerates_only_transient_writer_contention() {
    use crate::frontend::cluster::reconcile::ReplicaWalk;
    for (walk, status, retries) in [
        (ReplicaWalk::Scrub, "store busy", true),
        (ReplicaWalk::Scrub, "store busy upstream", false),
        (ReplicaWalk::Reconcile, "store busy", false),
    ] {
        let peers = owners(Behavior::RefuseOnce(Code::Unavailable, status), false).await;
        let result = timeout(WAIT, walk.inventory(&frontends(&peers), Some(CURSOR), 4))
            .await
            .expect("bounded walk deadline");
        if retries {
            assert_eq!(
                result.unwrap(),
                (
                    vec![
                        ([11; 32], 111),
                        ([12; 32], 112),
                        ([14; 32], 114),
                        ([16; 32], 116)
                    ],
                    true
                )
            );
            assert_eq!(
                peers.each_ref().map(Peer::attempts),
                [(1, 1), (2, 2), (1, 1)]
            );
        } else {
            assert_status(result, Code::Unavailable, status);
            assert_eq!(
                peers.each_ref().map(Peer::attempts),
                [(1, 1), (1, 1), (1, 1)]
            );
        }
    }
}

#[tokio::test]
async fn ordinary_inventory_does_not_retry_store_busy() {
    let peers = owners(store_busy(), false).await;
    let result = timeout(WAIT, page(&frontends(&peers), Some(CURSOR), ROWS))
        .await
        .expect("ordinary inventory deadline");
    assert_status(result, Code::Unavailable, "store busy");
    assert_eq!(
        peers.each_ref().map(Peer::attempts),
        [(1, 1), (1, 1), (1, 1)]
    );
}

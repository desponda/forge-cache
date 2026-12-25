use super::*;
use crate::{
    Cache, Store,
    cas_dir::Dir,
    frontend::cluster::{Authority, Placement, connect_masked},
    incoming::AdmissionLayer,
    wire::forge::migration::v1::{
        Entry,
        content_verifier_server::{ContentVerifier, ContentVerifierServer},
        migration_server::{Migration, MigrationServer},
    },
};
use api::capabilities_server::{Capabilities, CapabilitiesServer};
use forge_service::store::ReplacementPlan;
use http_body_util::{BodyExt as _, StreamBody};
use hyper::{
    body::{Bytes, Frame, Incoming},
    server::conn::http2,
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{
    convert::Infallible,
    net::Ipv4Addr,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tokio_stream::{StreamExt as _, wrappers::TcpListenerStream};
use tonic::{Code, Response, transport::Server};

const WAIT: Duration = Duration::from_secs(4);
const SLOT: usize = 1;
const IDS: [[u8; 32]; 3] = [[1; 32], [2; 32], [3; 32]];
const INCOMING: [u8; 32] = [4; 32];
const CURRENT: [u8; 32] = [11; 32];

fn masked(dir: &Dir, port: u16) -> (Route, ReplacementIntent) {
    // Only the candidate endpoint is ever contacted. The two survivor
    // handles exist to prove exact clone and budget ownership.
    let mut peers = connect_masked(vec![[1, port, 2]], Some((0, SLOT))).unwrap();
    for (peer, id) in peers[0].iter_mut().zip(IDS) {
        peer.replica = Some(member_header(&id));
    }
    let route = Route {
        cluster: Cluster {
            spool: None,
            shards: Arc::new(peers),
            staging: None,
            ledger_generation: None,
            actions: Authority::Local(Cache::new(Store::open(&dir.0, 4096, 16, 16).unwrap())),
            debt: None,
            tolerate_one: true,
            early_fallback: false,
            local_verify: false,
            ram: None,
            proofs: Arc::default(),
            waves: None,
            rotation: Arc::new(rotation::Rotation::new(1)),
            placement: Arc::new(Placement::initial(1).unwrap()),
            metrics: None,
        },
        generation: 1,
        fingerprint: "0b".repeat(32),
        action_pin: "fixture-action-pin".into(),
        follower_pin: None,
        follower: None,
    };
    let intent = ReplacementIntent {
        id: 1,
        plan: ReplacementPlan {
            current: (1, CURRENT),
            next: (2, [12; 32]),
            group: 0,
            slot: SLOT as u8,
            port,
            members: IDS,
            candidate: INCOMING,
        },
    };
    (route, intent)
}

#[derive(Clone)]
struct Probe {
    list_ready: Arc<AtomicBool>,
    verifier_ready: Arc<AtomicBool>,
    capabilities: Arc<AtomicUsize>,
    inventory: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl ContentVerifier for Probe {
    async fn verify(
        &self,
        request: Request<Entry>,
    ) -> std::result::Result<Response<Entry>, Status> {
        self.check_pin(&request);
        if !self.verifier_ready.load(Relaxed) {
            return Err(Status::unimplemented("fixture verifier disabled"));
        }
        let pin = request.metadata().get(REPLICA).unwrap().clone();
        let entry = request.into_inner();
        let empty: [u8; 32] = Sha256::digest([]).into();
        assert_eq!(entry.digest, empty);
        assert_eq!(entry.size, 0);
        let mut response = Response::new(entry);
        response.metadata_mut().insert(REPLICA, pin);
        Ok(response)
    }
}

impl Probe {
    fn check_pin<T>(&self, request: &Request<T>) {
        let pins = request.metadata().get_all(REPLICA);
        let mut pins = pins.iter();
        let expected = member_header(&INCOMING);
        assert_eq!(pins.next().unwrap().as_encoded_bytes(), expected.as_bytes());
        assert!(pins.next().is_none());
    }
}

#[tonic::async_trait]
impl Capabilities for Probe {
    async fn get_capabilities(
        &self,
        request: Request<api::GetCapabilitiesRequest>,
    ) -> std::result::Result<Response<api::ServerCapabilities>, Status> {
        self.check_pin(&request);
        self.capabilities.fetch_add(1, Relaxed);
        Ok(Response::new(crate::capabilities()))
    }
}

#[tonic::async_trait]
impl Migration for Probe {
    async fn list_cas(
        &self,
        request: Request<ListRequest>,
    ) -> std::result::Result<Response<ListResponse>, Status> {
        self.check_pin(&request);
        assert!(request.into_inner().after.is_empty());
        self.inventory.fetch_add(1, Relaxed);
        if !self.list_ready.load(Relaxed) {
            return Err(Status::unimplemented("fixture inventory disabled"));
        }
        Ok(Response::new(ListResponse {
            entries: vec![entry(2), entry(3)],
            more: false,
        }))
    }
}

fn entry(at: u8) -> Entry {
    Entry {
        digest: [at; 32].into(),
        size: 41,
    }
}

fn status(error: Box<dyn std::error::Error>) -> Code {
    error.downcast_ref::<Status>().unwrap().code()
}

#[tokio::test]
async fn retries_preserve_the_candidate_socket_and_share_the_authority_budgets() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let dir = Dir::new();
    let (mut route, intent) = masked(&dir, port);
    route.cluster.local_verify = true;
    let candidate = Candidate::new(&route, intent).unwrap();
    let ready = Arc::new(AtomicBool::new(false));
    let verify = Arc::new(AtomicBool::new(false));
    let inventory = Arc::<AtomicUsize>::default();
    let capabilities = Arc::<AtomicUsize>::default();
    let accepts = Arc::<AtomicUsize>::default();
    let probe = Probe {
        list_ready: ready.clone(),
        verifier_ready: verify.clone(),
        inventory: inventory.clone(),
        capabilities: capabilities.clone(),
    };
    let trace = accepts.clone();
    let mut server = JoinSet::new();
    server.spawn(async move {
        let incoming = TcpListenerStream::new(listener).map(move |socket| {
            if socket.is_ok() {
                trace.fetch_add(1, Relaxed);
            }
            socket
        });
        Server::builder()
            .layer(AdmissionLayer::new(Some(member_header(&INCOMING))))
            .add_service(CapabilitiesServer::new(probe.clone()))
            .add_service(MigrationServer::new(probe.clone()))
            .add_service(ContentVerifierServer::new(probe))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    let first = candidate.successor(&route, intent).unwrap();
    let error = candidate.confirm(Instant::now() + WAIT).await.unwrap_err();
    assert_eq!(status(error), Code::Unimplemented);
    ready.store(true, Relaxed);
    let error = candidate.confirm(Instant::now() + WAIT).await.unwrap_err();
    let error = error.downcast::<Status>().unwrap();
    assert_eq!(error.code(), Code::Unimplemented);
    assert_eq!(error.message(), "fixture verifier disabled");
    verify.store(true, Relaxed);
    candidate.confirm(Instant::now() + WAIT).await.unwrap();
    let retry = candidate.successor(&route, intent).unwrap();
    assert_eq!(capabilities.load(Relaxed), 3);
    assert_eq!(inventory.load(Relaxed), 3);
    assert_eq!(accepts.load(Relaxed), 1);

    let [left, peer, right] = &retry.shards[0];
    assert!(Arc::ptr_eq(&peer.owner, &first.shards[0][SLOT].owner));
    assert!(Arc::ptr_eq(&left.owner, &route.cluster.shards[0][0].owner));
    assert!(Arc::ptr_eq(&right.owner, &route.cluster.shards[0][2].owner));
    assert_eq!(peer.replica, Some(member_header(&INCOMING)));
    assert!(route.cluster.shards[0][SLOT].owner.is_masked());
    assert!(!peer.owner.is_masked());
    assert!(!retry.tolerate_one && retry.staging.is_none());
    assert!(!Arc::ptr_eq(&route.cluster.proofs, &retry.proofs));
    assert!(!Arc::ptr_eq(&route.cluster.rotation, &retry.rotation));
    assert!(Arc::ptr_eq(&route.cluster.placement, &retry.placement));

    let uploads = &route.cluster.transport().upload_bodies;
    let all = uploads.try_acquire_many(4).unwrap();
    assert!(peer.upload_bodies.try_acquire().is_none());
    drop(all);
    assert_eq!(peer.upload_bodies.available_permits(), 4);

    let mut different = intent;
    different.id += 1;
    assert!(candidate.successor(&route, different).is_err());
    different = intent;
    different.plan.port = 1;
    assert!(candidate.successor(&route, different).is_err());
    let another = Dir::new();
    let (another, _) = masked(&another, port);
    assert!(candidate.successor(&another, intent).is_err());

    candidate.retire(Instant::now() + WAIT).await.unwrap();
    timeout(WAIT, server.shutdown()).await.unwrap();
}

#[tokio::test]
async fn a_different_listener_never_confirms_or_reaches_inventory() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let dir = Dir::new();
    let (route, intent) = masked(&dir, listener.local_addr().unwrap().port());
    let candidate = Candidate::new(&route, intent).unwrap();
    let calls = Arc::<AtomicUsize>::default();
    let probe = Probe {
        list_ready: Arc::new(AtomicBool::new(true)),
        verifier_ready: Arc::new(AtomicBool::new(true)),
        inventory: calls.clone(),
        capabilities: calls.clone(),
    };
    let mut server = JoinSet::new();
    server.spawn(async move {
        Server::builder()
            .layer(AdmissionLayer::new(Some(member_header(&[9; 32]))))
            .add_service(CapabilitiesServer::new(probe.clone()))
            .add_service(MigrationServer::new(probe))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let error = candidate.confirm(Instant::now() + WAIT).await.unwrap_err();
    let error = error.downcast::<Status>().unwrap();
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), crate::incoming::WRONG_MEMBER);
    assert_eq!(calls.load(Relaxed), 0);
    candidate.retire(Instant::now() + WAIT).await.unwrap();
    timeout(WAIT, server.shutdown()).await.unwrap();
}

#[tokio::test]
async fn fresh_admission_stays_closed_after_drain_timeout_with_an_old_response() {
    let listener = Arc::new(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
    let dir = Dir::new();
    let (route, intent) = masked(&dir, listener.local_addr().unwrap().port());
    let candidate = Candidate::new(&route, intent).unwrap();
    let old = candidate.successor(&route, intent).unwrap();
    let peer = &old.shards[0][SLOT];
    let dispatch = peer.unary_channel().unwrap();
    let request = || {
        hyper::Request::builder()
            .uri("/held")
            .body(Body::empty())
            .unwrap()
    };
    let accepting = listener.clone();
    let mut server = JoinSet::new();
    server.spawn(async move {
        let (socket, _) = accepting.accept().await.unwrap();
        let _ = http2::Builder::new(TokioExecutor::new())
            .serve_connection(
                TokioIo::new(socket),
                service_fn(|_: hyper::Request<Incoming>| async {
                    let prefix = Ok::<_, Infallible>(Frame::data(Bytes::from_static(b"pending")));
                    let stream = tokio_stream::iter([prefix]).chain(tokio_stream::pending());
                    Ok::<_, Infallible>(hyper::Response::new(Body::new(StreamBody::new(stream))))
                }),
            )
            .await;
    });
    let mut body = timeout(WAIT, peer.unary_channel().unwrap().oneshot(request()))
        .await
        .unwrap()
        .unwrap()
        .into_body();
    assert_eq!(
        timeout(WAIT, body.frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap(),
        "pending"
    );
    assert_eq!(
        status(candidate.retire(Instant::now()).await.unwrap_err()),
        Code::DeadlineExceeded
    );
    assert!(candidate.successor(&route, intent).is_err());
    assert_eq!(
        status(candidate.confirm(Instant::now() + WAIT).await.unwrap_err()),
        Code::FailedPrecondition
    );
    let reply = timeout(WAIT, dispatch.oneshot(request()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply.headers()["grpc-status"], "14");
    drop(body);
    candidate.retire(Instant::now() + WAIT).await.unwrap();
    timeout(WAIT, server.join_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
}

#[test]
fn inventory_refuses_bad_shape_and_an_impossible_cursor() {
    assert!(check_inventory(ListResponse::default()).is_ok());
    for page in [
        ListResponse {
            entries: vec![],
            more: true,
        },
        ListResponse {
            entries: vec![entry(2), entry(2)],
            more: false,
        },
        ListResponse {
            entries: vec![Entry {
                digest: vec![0; 31],
                size: 1,
            }],
            more: false,
        },
        ListResponse {
            entries: vec![Entry {
                digest: vec![0; 32],
                size: 0,
            }],
            more: false,
        },
        ListResponse {
            entries: (0..127).map(entry).chain([entry(255)]).collect(),
            more: true,
        },
    ] {
        assert_eq!(check_inventory(page).unwrap_err().code(), Code::DataLoss);
    }
}

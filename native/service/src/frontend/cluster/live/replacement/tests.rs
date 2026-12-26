use super::*;
use crate::{
    ContentAddressableStorage, ContentAddressableStorageServer, Store, api,
    cas_dir::Dir,
    frontend::cluster::{Authority, Cluster, Placement, bind_layout, members, rotation},
    incoming::AdmissionLayer,
    wire::forge::migration::v1::{
        ListRequest, ListResponse,
        migration_server::{Migration, MigrationServer},
    },
};
use sha2::{Digest, Sha256};
use std::{
    fs,
    sync::{
        Weak,
        atomic::{AtomicUsize, Ordering},
    },
    task::Poll,
};
use tokio::{net::TcpSocket, task::JoinSet};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status, transport::Server};

#[derive(Clone)]
struct Inventory(Arc<AtomicUsize>);

#[tonic::async_trait]
impl Migration for Inventory {
    async fn list_cas(
        &self,
        request: Request<ListRequest>,
    ) -> std::result::Result<Response<ListResponse>, Status> {
        assert!(request.into_inner().after.is_empty());
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(Response::new(ListResponse::default()))
    }
}

fn reserve() -> TcpSocket {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
    socket
}

struct Fixture {
    state: State,
    intent: ReplacementIntent,
    cache: Cache,
    retired: Option<TcpSocket>,
    reads: [Arc<AtomicUsize>; 3],
    servers: JoinSet<()>,
    root: Dir,
    _owner_roots: [Dir; 2],
    _authority: TcpSocket,
}

impl Fixture {
    fn new(slot: usize, wrong_pin: Option<usize>) -> Self {
        let root = Dir::new();
        let owner_roots = [Dir::new(), Dir::new()];
        let authority = reserve();
        let port = authority.local_addr().unwrap().port();
        let sockets = [reserve(), reserve(), reserve()];
        let base = [sockets
            .each_ref()
            .map(|socket| socket.local_addr().unwrap().port())];
        let ids = [[1; 32], [2; 32], [3; 32]];
        let membership = members::Members {
            large: false,
            generation: 1,
            ids: ids.to_vec(),
            added: vec![],
        };
        bind_layout(&root.0, &base).unwrap();
        let guard = PlacementLease::acquire(&root.0).unwrap();
        membership.publish(&root.0, &base).unwrap();
        let mut store = Store::open(&root.0, 4096, 32, 32).unwrap();
        membership.accept(&base, &mut store).unwrap();
        drop(guard);
        let cache = Cache::new(store);
        let action_pin = action_pin(&root.0, &base, &membership, port).unwrap();
        let peers = membership.connect(&base).unwrap();
        let router = super::super::Router::new(Route {
            generation: 1,
            fingerprint: membership
                .fingerprint(&base)
                .map(|hash| hex(&hash))
                .unwrap(),
            action_pin: action_pin.clone(),
            follower_pin: Some("stale-follower".into()),
            follower: None,
            cluster: Cluster {
                spool: None,
                staging: None,
                ledger_generation: None,
                shards: Arc::new(peers),
                actions: Authority::Local(cache.clone()),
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
        });
        let state = State {
            root: root.0.clone(),
            base: base.to_vec(),
            port,
            metrics_port: None,
            router,
            admission: AdmissionLayer::default().with_action_pin(Some(action_pin.parse().unwrap())),
            copy_budget: super::super::copy::CopyBudget::new(),
            retired: Weak::new(),
            replacement_lease: None,
            pending_start: None,
            candidate: None,
            retired_bridge: None,
        };
        let intent = ReplacementIntent {
            id: 1,
            plan: membership
                .replacement_plan(&base, 0, slot as u8, [55; 32])
                .unwrap(),
        };
        let reads: [Arc<AtomicUsize>; 3] = std::array::from_fn(|_| Arc::default());
        let mut servers = JoinSet::new();
        let mut retired = None;
        let mut roots = owner_roots.iter();
        for (member, socket) in sockets.into_iter().enumerate() {
            if member == slot {
                retired = Some(socket);
                continue;
            }
            let listener = socket.listen(4).unwrap();
            let id = if wrong_pin == Some(member) {
                [99; 32]
            } else {
                ids[member]
            };
            let inventory = Inventory(reads[member].clone());
            let owner = Cache::new(Store::open(&roots.next().unwrap().0, 4096, 32, 32).unwrap());
            servers.spawn(async move {
                Server::builder()
                    .layer(AdmissionLayer::new(Some(member_header(&id))))
                    .add_service(MigrationServer::new(inventory))
                    .add_service(ContentAddressableStorageServer::new(owner))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
        }
        Self {
            state,
            intent,
            cache,
            retired,
            reads,
            servers,
            root,
            _owner_roots: owner_roots,
            _authority: authority,
        }
    }

    fn namespace(&self) -> Vec<u8> {
        fs::read(self.root.0.join("members.v1")).unwrap()
    }

    fn inspect<T>(&self, f: impl FnOnce(&Store) -> T) -> T {
        let store = self.cache.store.read().unwrap();
        let Backend::Standard(db) = &*store else {
            unreachable!()
        };
        f(db)
    }
}

#[tokio::test]
async fn begin_waits_for_old_routes_and_local_jobs_without_blocking_survivor_writes() {
    let mut fixture = Fixture::new(1, None);
    assert_eq!(fixture.cache.slots.available_permits(), ACTION_JOBS);
    let old = fixture.state.router.snapshot();
    let pending = fixture.cache.slots.clone().try_acquire_owned().unwrap();
    let intent = fixture.intent;
    let Begin::Started(mut started) = fixture
        .state
        .begin_replacement(intent)
        .await
        .unwrap()
        .unwrap()
    else {
        panic!("a fresh operation must install a mask");
    };
    assert_eq!(
        fixture
            .reads
            .each_ref()
            .map(|counter| counter.load(Ordering::Relaxed)),
        [1, 0, 1]
    );
    assert_eq!(
        started.lease.load(&fixture.state.base).unwrap().intent(),
        Some(intent)
    );
    assert!(members::lock(&fixture.root.0, true).is_err());
    let masked = fixture.state.router.snapshot();
    assert_eq!(masked.generation, old.generation);
    assert_eq!(masked.action_pin, old.action_pin);
    assert_eq!(masked.cluster.masked_member(0), Some(1));
    assert!(old.cluster.shards[0][1].owner.is_retiring());
    assert!(old.cluster.shards[0][1].unary_channel().is_err());
    for i in [0, 2] {
        assert!(Arc::ptr_eq(
            &old.cluster.shards[0][i].owner,
            &masked.cluster.shards[0][i].owner
        ));
    }
    assert!(
        fixture
            .state
            .begin_replacement(intent)
            .await
            .unwrap()
            .is_err()
    );

    let payload = b"live survivor write";
    let key = <[u8; 32]>::from(Sha256::digest(payload));
    let result = fixture
        .state
        .router
        .batch_update_blobs(Request::new(api::BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: vec![api::batch_update_blobs_request::Request {
                digest: Some(api::Digest {
                    hash: hex(&key),
                    size_bytes: payload.len() as i64,
                }),
                data: payload.to_vec(),
                compressor: 0,
            }],
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(result.responses.len(), 1);
    assert!(
        result.responses[0]
            .status
            .as_ref()
            .is_none_or(|status| status.code == 0)
    );
    assert_eq!(
        fixture.inspect(|db| db.pending_repairs(None).unwrap()),
        [(key, payload.len() as u64)]
    );
    {
        let mut db = fixture.cache.store.write().unwrap();
        let Backend::Standard(db) = &mut *db else {
            unreachable!()
        };
        assert!(db.complete_repairs(&[(key, payload.len() as u64)]).is_err());
    }

    assert!(!started.drain.as_ref().unwrap().foreground_drained());
    drop(old);
    assert_eq!(Arc::strong_count(&started.drain.as_ref().unwrap().route), 1);
    assert!(!started.drain.as_ref().unwrap().foreground_drained());
    let ready = {
        let mut wait = std::pin::pin!(started.drain(intent));
        std::future::poll_fn(|cx| {
            assert!(wait.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(pending);
        timeout(Duration::from_secs(2), wait)
            .await
            .unwrap()
            .unwrap()
    };
    assert_eq!(ready.intent, intent);
    assert_eq!(started.drain(intent).await.unwrap(), ready);
    drop(started);
    assert!(
        fixture
            .state
            .begin_replacement(intent)
            .await
            .unwrap()
            .is_err()
    );
    assert_eq!(
        fixture.inspect(|db| db.replacement_state().unwrap().active),
        Some(ready)
    );
    fixture.servers.shutdown().await;
}

#[tokio::test]
async fn begin_refuses_wrong_survivor_or_listening_retired_endpoint_without_publication() {
    for wrong_pin in [None, Some(1)] {
        let mut fixture = Fixture::new(0, wrong_pin);
        let _old_listener = if wrong_pin.is_none() {
            Some(fixture.retired.take().unwrap().listen(1).unwrap())
        } else {
            None
        };
        let bytes = fixture.namespace();
        let previous = fixture.state.router.snapshot();
        assert!(
            fixture
                .state
                .begin_replacement(fixture.intent)
                .await
                .unwrap()
                .is_err()
        );
        assert!(fixture.inspect(|db| db.replacement_state().unwrap().active.is_none()));
        assert_eq!(fixture.namespace(), bytes);
        assert!(Arc::ptr_eq(&fixture.state.router.snapshot(), &previous));
        assert!(!previous.cluster.shards[0][0].owner.is_retiring());
        fixture.servers.shutdown().await;
    }
}

#[tokio::test]
async fn begin_refuses_a_prepared_append_before_probing_or_rewriting_membership() {
    let mut fixture = Fixture::new(2, None);
    let bytes = fixture.namespace();
    let current = fixture.intent.plan.current;
    {
        let mut db = fixture.cache.store.write().unwrap();
        let Backend::Standard(db) = &mut *db else {
            unreachable!()
        };
        db.prepare_placement(current, (current.0 + 1, [91; 32]))
            .unwrap();
    }
    assert!(
        fixture
            .state
            .begin_replacement(fixture.intent)
            .await
            .unwrap()
            .is_err()
    );
    assert!(fixture.inspect(|db| db.replacement_state().unwrap().active.is_none()));
    assert_eq!(fixture.namespace(), bytes);
    assert_eq!(
        fixture
            .reads
            .each_ref()
            .map(|counter| counter.load(Ordering::Relaxed)),
        [0; 3]
    );
    fixture.servers.shutdown().await;
}

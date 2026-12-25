use super::{Cluster, Receipt, rotation};
use crate::{
    Backend, Cache, Store,
    cas_dir::Dir,
    frontend::{
        cluster::{Authority, Placement},
        spool_lease::SpoolLease,
    },
};
use forge_service::store::LARGE_OBJECT_LIMIT;
use std::{
    future::Future,
    io::ErrorKind,
    pin::pin,
    sync::Arc,
    task::{Context, Waker},
    time::Duration,
};
use tokio::time::timeout;

type Ticket = ([u8; 32], u64);
const OLD: Receipt = (1, [11; 32]);
const NEXT: Receipt = (2, [12; 32]);
const OLD_TICKET: Ticket = ([21; 32], LARGE_OBJECT_LIMIT as u64);
const CURRENT_TICKET: Ticket = ([22; 32], LARGE_OBJECT_LIMIT as u64 - 1);
const DEADLINE: Duration = Duration::from_secs(5);

struct Fixture {
    old: Cluster,
    cache: Cache,
    _dir: Dir,
}

impl Fixture {
    fn new(receipt: Receipt) -> Self {
        let dir = Dir::new();
        let scratch = dir.0.join("scratch");
        std::fs::create_dir(&scratch).unwrap();
        let spool = SpoolLease::open(&scratch, 2, 2 * LARGE_OBJECT_LIMIT as u64).unwrap();
        let mut store = Store::open_large_authority(&dir.0, 1024, 4, 8, false).unwrap();
        store.accept_placement(receipt.0, receipt.1).unwrap();
        let cache = Cache::new(store);
        let old = Cluster {
            staging: None,
            shards: Arc::default(),
            actions: Authority::Local(cache.clone()),
            debt: None,
            ledger_generation: Some(receipt.0),
            tolerate_one: true,
            early_fallback: false,
            local_verify: false,
            spool: Some(spool),
            ram: None,
            proofs: Arc::default(),
            waves: None,
            rotation: Arc::new(rotation::Rotation::new(1)),
            placement: Arc::new(Placement::initial(1).unwrap()),
            metrics: None,
        };
        Self {
            old,
            cache,
            _dir: dir,
        }
    }

    fn with_store<T>(&self, f: impl FnOnce(&mut Store) -> T) -> T {
        let mut lock = self.cache.store.write().unwrap();
        let Backend::Standard(store) = &mut *lock else {
            panic!("the large authority uses the standard action index");
        };
        f(store)
    }

    fn ledger(&self) -> (Option<Receipt>, Vec<Ticket>) {
        self.with_store(|store| {
            (
                store.placement_receipt().unwrap(),
                store.pending_repairs(None).unwrap(),
            )
        })
    }
}

#[tokio::test]
async fn submitted_old_writer_cannot_queue_after_committed_cutover() {
    let f = Fixture::new(OLD);
    let mut stale = pin!(f.old.record(vec![OLD_TICKET]));
    f.with_store(|store| {
        let permits = f.cache.slots.available_permits();
        // Start the real Cache::run job while publication owns the store
        // lock. It can take a worker slot but cannot read the receipt yet.
        let mut cx = Context::from_waker(Waker::noop());
        assert!(stale.as_mut().poll(&mut cx).is_pending());
        assert_eq!(f.cache.slots.available_permits(), permits - 1);

        let freeze = store.freeze_empty_repairs().unwrap();
        store.prepare_placement(OLD, NEXT).unwrap();
        store.resume_placement(NEXT.0, NEXT.1).unwrap();
        drop(freeze);
        // Seed a current obligation before letting the queued task acquire
        // the lock. A stale insertion must leave this exact row alone.
        store.queue_repairs(&[CURRENT_TICKET]).unwrap();
    });
    timeout(DEADLINE, stale).await.unwrap().unwrap_err();
    assert_eq!(f.ledger(), (Some(NEXT), vec![CURRENT_TICKET]));

    let active = Cluster {
        ledger_generation: Some(NEXT.0),
        placement: Arc::new(Placement::initial(1).unwrap().append(2).unwrap()),
        rotation: Arc::new(rotation::Rotation::new(2)),
        ..f.old.clone()
    };
    timeout(DEADLINE, active.record(vec![OLD_TICKET]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f.ledger(), (Some(NEXT), vec![OLD_TICKET, CURRENT_TICKET]));
}

#[tokio::test]
async fn first_ticket_excludes_freeze_and_freeze_excludes_current_writers() {
    let f = Fixture::new(OLD);
    timeout(DEADLINE, f.old.record(vec![OLD_TICKET]))
        .await
        .unwrap()
        .unwrap();
    f.with_store(|store| {
        assert_eq!(
            store.freeze_empty_repairs().unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
    });
    assert_eq!(f.ledger(), (Some(OLD), vec![OLD_TICKET]));

    let freeze = f.with_store(|store| {
        store.complete_repair(OLD_TICKET.0, OLD_TICKET.1).unwrap();
        store.freeze_empty_repairs().unwrap()
    });
    timeout(DEADLINE, f.old.record(vec![CURRENT_TICKET]))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(f.ledger(), (Some(OLD), vec![]));

    // Rollback reopens admission for the original exact generation.
    drop(freeze);
    timeout(DEADLINE, f.old.record(vec![CURRENT_TICKET]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f.ledger(), (Some(OLD), vec![CURRENT_TICKET]));
}

#[cfg(not(feature = "guest-lab"))]
mod cancellation {
    use super::super::{
        CONTROL_END, Coordinator, Members, Route, Router, action_pin, control, members,
        repair_status,
    };
    use super::*;
    use crate::{
        Capabilities, CapabilitiesServer, api,
        incoming::{AdmissionLayer, large_member_pin, member_header},
        migration::{LARGE_INVENTORY, LARGE_INVENTORY_VERSION, Profile},
        wire::forge::migration::v1::{
            CapacityRequest, CapacityResponse, ListRequest, ListResponse,
            migration_server::{Migration, MigrationServer},
        },
    };
    use std::{
        fs,
        future::poll_fn,
        net::Ipv4Addr,
        sync::{Weak, mpsc},
        task::Poll,
    };
    use tokio::{
        net::{TcpListener, UnixStream},
        sync::oneshot,
        task::JoinSet,
    };
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::{Request, Response, Status, metadata::MetadataValue, transport::Server};

    #[derive(Clone)]
    struct Candidate {
        inventory: bool,
    }

    #[tonic::async_trait]
    impl Capabilities for Candidate {
        async fn get_capabilities(
            &self,
            request: Request<api::GetCapabilitiesRequest>,
        ) -> Result<Response<api::ServerCapabilities>, Status> {
            assert!(request.into_inner().instance_name.is_empty());
            Ok(Response::new(api::ServerCapabilities {
                cache_capabilities: Some(api::CacheCapabilities {
                    max_cas_blob_size_bytes: LARGE_OBJECT_LIMIT as i64,
                    ..Default::default()
                }),
                ..Default::default()
            }))
        }
    }

    #[tonic::async_trait]
    impl Migration for Candidate {
        async fn list_cas(
            &self,
            request: Request<ListRequest>,
        ) -> Result<Response<ListResponse>, Status> {
            if !self.inventory {
                return Err(Status::unavailable("original inventory offline"));
            }
            assert!(request.metadata().contains_key(crate::incoming::REPLICA));
            assert!(Profile::Large.accepts(request.metadata()));
            assert!(request.into_inner().after.is_empty());
            let mut reply = Response::new(ListResponse::default());
            reply.metadata_mut().insert(
                LARGE_INVENTORY,
                MetadataValue::from_static(LARGE_INVENTORY_VERSION),
            );
            Ok(reply)
        }

        async fn get_capacity(
            &self,
            _: Request<CapacityRequest>,
        ) -> Result<Response<CapacityResponse>, Status> {
            Err(Status::unimplemented(
                "candidate serves only growth preflight",
            ))
        }
    }

    async fn listener() -> TcpListener {
        TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap()
    }

    #[tokio::test]
    async fn control_close_while_freezing_never_installs_the_candidate_bridge() {
        before_bridge(true).await;
    }

    #[tokio::test]
    async fn unavailable_source_cannot_suspend_degraded_writes_with_an_empty_ledger() {
        before_bridge(false).await;
    }

    async fn before_bridge(available: bool) {
        let original = [listener().await, listener().await, listener().await];
        let authority = listener().await;
        let authority_port = authority.local_addr().unwrap().port();
        let base = [original
            .each_ref()
            .map(|owner| owner.local_addr().unwrap().port())];
        let mut proposed = [0; 3];
        let mut servers = JoinSet::new();
        let incoming = [listener().await, listener().await, listener().await];
        for (slot, socket) in original.into_iter().chain(incoming).enumerate() {
            if slot >= 3 {
                proposed[slot - 3] = socket.local_addr().unwrap().port();
            }
            let owner = Candidate {
                inventory: available || slot != 1,
            };
            let admission =
                AdmissionLayer::new(Some(member_header(&[slot as u8 + 1; 32]))).for_large_owner();
            servers.spawn(async move {
                Server::builder()
                    .layer(admission)
                    .add_service(CapabilitiesServer::new(owner.clone()))
                    .add_service(MigrationServer::new(owner))
                    .serve_with_incoming(TcpListenerStream::new(socket))
                    .await
                    .unwrap();
            });
        }
        let members = Members {
            large: true,
            ids: vec![[1; 32], [2; 32], [3; 32]],
            generation: OLD.0,
            added: vec![],
        };
        let receipt = (members.generation, members.fingerprint(&base).unwrap());
        let f = Fixture::new(receipt);
        let root = &f._dir.0;
        fs::write(
            root.join("placement.v1"),
            crate::frontend::cluster::large::manifest(&base).unwrap(),
        )
        .unwrap();
        members.publish(root, &base).unwrap();
        let membership = members.encode(&base).unwrap();
        let pin = action_pin(root, &base, &members, authority_port).unwrap();
        let admission = AdmissionLayer::default().with_action_pin(Some(pin.parse().unwrap()));
        let mut peers = members.connect(&base).unwrap();
        for peer in peers[0].iter_mut() {
            peer.replica = Some(large_member_pin(peer.replica.as_ref().unwrap()));
        }
        let router = Router::new(Route {
            cluster: Cluster {
                shards: Arc::new(peers),
                ..f.old.clone()
            },
            generation: members.generation,
            fingerprint: repair_status::fingerprint(&members, &base).unwrap(),
            action_pin: pin,
            follower_pin: None,
            follower: None,
        });
        let predecessor = Arc::downgrade(&router.snapshot());
        let mut coordinator =
            Coordinator::bind(root, &base, authority_port, None, &router, &admission, None)
                .unwrap();
        let request = control::Request {
            generation: receipt.0,
            weight: 2,
            ports: proposed,
        };
        let (server, caller) = UnixStream::pair().unwrap();
        let server = server.into_std().unwrap();
        let eof = UnixStream::from_std(server.try_clone().unwrap()).unwrap();
        let mut server = UnixStream::from_std(server).unwrap();

        if !available {
            let error = timeout(DEADLINE, coordinator.state.execute(request, &mut server))
                .await
                .expect("original inventory deadline")
                .unwrap()
                .unwrap_err();
            assert!(
                error.to_string().contains("original inventory offline"),
                "{error}"
            );
        } else {
            let plan = timeout(DEADLINE, coordinator.state.plan(request, &mut server))
                .await
                .expect("planning deadline")
                .unwrap();
            // Gate freeze acquisition with the real store lock. A consumed authority
            // worker slot proves the RPC reached the freeze after planning completed.
            let db = f.cache.store.clone();
            let (locked, entered) = oneshot::channel();
            let (release, blocked) = mpsc::channel();
            let gate = tokio::task::spawn_blocking(move || {
                let _guard = db.write().unwrap();
                locked.send(()).unwrap();
                blocked.recv_timeout(DEADLINE * 2).unwrap();
            });
            timeout(DEADLINE, async {
                entered.await.unwrap();
                let available = f.cache.slots.available_permits();
                let mut growth = pin!(coordinator.state.execute_plan(plan, &mut server));
                poll_fn(|cx| {
                    assert!(
                        growth.as_mut().poll(cx).is_pending(),
                        "growth stopped before freezing"
                    );
                    if f.cache.slots.available_permits() == available - 1 {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                })
                .await;
                assert!(Weak::ptr_eq(
                    &Arc::downgrade(&router.snapshot()),
                    &predecessor
                ));

                drop(caller);
                eof.readable().await.unwrap();
                assert_eq!(eof.try_read(&mut [0]).unwrap(), 0);
                release.send(()).unwrap();
                gate.await.unwrap();
                assert_eq!(growth.await.unwrap().unwrap_err().to_string(), CONTROL_END);
            })
            .await
            .expect("freeze cancellation deadline");
        }

        assert!(Weak::ptr_eq(
            &Arc::downgrade(&router.snapshot()),
            &predecessor
        ));
        // A swap followed by an immediate rollback restores the same Arc but
        // leaves a weak pointer to the retired bridge, even after it is dropped.
        assert!(
            Weak::ptr_eq(&coordinator.state.retired, &Weak::new()),
            "failed growth briefly installed a candidate bridge"
        );
        assert_eq!(fs::read(root.join("members.v1")).unwrap(), membership);
        assert!(!root.join("members.pending").exists());
        assert_eq!(f.ledger(), (Some(receipt), vec![]));
        assert!(members::lock(root, false).is_ok());
        // A cancelled freeze must also release the admission marker.
        timeout(DEADLINE, f.old.record(vec![CURRENT_TICKET]))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(f.ledger(), (Some(receipt), vec![CURRENT_TICKET]));
    }
}

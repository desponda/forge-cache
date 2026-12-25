use super::*;
use crate::frontend::{
    Frontend,
    cluster::{action_pin, connect_owner, repair_status},
};
use tokio::net::TcpSocket;

fn reserve() -> TcpSocket {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
    socket
}

struct Fixture {
    edge: live::Router,
    candidate: TcpListener,
    root: Dir,
}

#[derive(Clone, Copy)]
enum Staged {
    IntentOnly,
    EnvelopeOnly,
    Both,
}

impl Fixture {
    fn stage(staged: Staged) -> Self {
        let root = Dir::new();
        let owners = [reserve(), reserve(), reserve()];
        let base = [owners
            .each_ref()
            .map(|socket| socket.local_addr().unwrap().port())];
        let authority = reserve();
        let authority_port = authority.local_addr().unwrap().port();
        let members = membership();
        bind_layout(&root.0, &base).unwrap();
        members.publish(&root.0, &base).unwrap();
        let mut store = Store::open(&root.0, 4096, 32, 32).unwrap();
        members.accept(&base, &mut store).unwrap();
        let layout = members.connect(&base).unwrap();
        let follower_pin = live::follower_pin(&root.0, authority_port, true, &members).unwrap();
        let owner = Frontend {
            owner: connect_owner(authority_port).unwrap(),
            replica: Some(follower_pin.parse().unwrap()),
            ..layout[0][0].clone()
        };
        let (lease, ready) = live::Follower::open(&root.0).unwrap();
        assert!(ready.is_some());
        let follower = live::Follower::new(
            lease,
            base.to_vec(),
            members.clone(),
            authority_port,
            0,
            None,
        );
        // Match the edge's previously confirmed local route. A fresh edge
        // would need a live handshake. This one already has its snapshot.
        let edge = live::Router::new(live::Route {
            generation: members.generation,
            fingerprint: repair_status::fingerprint(&members, &base).unwrap(),
            action_pin: action_pin(&root.0, &base, &members, authority_port).unwrap(),
            follower_pin: Some(follower_pin),
            follower: Some(Arc::new(follower)),
            cluster: Cluster {
                spool: None,
                staging: None,
                ledger_generation: None,
                shards: Arc::new(layout),
                actions: Authority::Remote(Arc::new(owner)),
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
        drop(ready);

        let guard = PlacementLease::acquire(&root.0).expect("an idle edge holds no lease");
        assert!(live::Follower::open(&root.0).unwrap().1.is_none());
        let intent = ReplacementIntent {
            id: 1,
            plan: members.replacement_plan(&base, 0, 0, CANDIDATE).unwrap(),
        };
        let enveloped = !matches!(staged, Staged::IntentOnly);
        if enveloped {
            guard.publish(&base, intent).unwrap();
            assert!(Members::snapshot(&root.0, &base).is_err());
        }
        let persisted = !matches!(staged, Staged::EnvelopeOnly);
        if persisted {
            store.begin_replacement(intent).unwrap();
        }
        let [retired, _, _] = owners;
        let candidate = retired.listen(1).unwrap();
        // Model a lost authority before or after the index commit.
        // Inspect durable state without restarting its RPC listener.
        drop((store, guard));
        let recovered = Store::open_existing(&root.0, 4096, 32, 32).unwrap();
        let guard = PlacementLease::acquire(&root.0).unwrap();
        assert_eq!(
            guard.load(&base).unwrap().intent(),
            enveloped.then_some(intent)
        );
        assert_eq!(
            recovered
                .replacement_state()
                .unwrap()
                .active
                .map(|record| record.intent),
            persisted.then_some(intent)
        );
        drop((recovered, guard));
        Self {
            edge,
            candidate,
            root,
        }
    }
}

fn request() -> Request<ReadRequest> {
    Request::new(ReadRequest {
        resource_name: Blob::new(b"probe for stale owner traffic").resource(),
        read_offset: 0,
        read_limit: 0,
    })
}

#[tokio::test]
async fn persisted_intent_and_released_flock_leave_the_idle_edge_routable() {
    let Fixture {
        edge,
        candidate,
        root,
    } = Fixture::stage(Staged::IntentOnly);
    let result = timeout(Duration::from_secs(3), async {
        tokio::select! {
            reply = edge.read(request()) => {
                panic!("the stale route did not dial the candidate: {:?}", reply.err());
            }
            connection = candidate.accept() => connection.unwrap(),
        }
    })
    .await
    .expect("the cached edge should reach the original port");
    assert!(result.1.ip().is_loopback());
    drop((result, edge, candidate, root));
}

#[tokio::test]
async fn authority_only_membership_blocks_the_same_cached_edge_before_dispatch() {
    for staged in [Staged::EnvelopeOnly, Staged::Both] {
        let Fixture {
            edge,
            candidate,
            root,
        } = Fixture::stage(staged);
        let error = timeout(Duration::from_secs(3), async {
            tokio::select! {
                reply = edge.read(request()) => reply.err().expect("staged membership must reject the read"),
                _ = candidate.accept() => panic!("stale edge reached the candidate port"),
            }
        }).await.expect("the cached edge must reject without waiting for an owner");
        assert_eq!(error.code(), Code::Unavailable);
        assert_eq!(error.message(), "edge membership changed unexpectedly");
        std::future::poll_fn(|cx| {
            assert!(candidate.poll_accept(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop((edge, candidate, root));
    }
}

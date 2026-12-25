use super::*;
use crate::frontend::{
    Frontend,
    cluster::{action_pin, connect_owner, repair_status},
};
use std::fs;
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

impl Fixture {
    fn stage(fence_membership: bool) -> Self {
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
                staging: None,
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

        let guard = live::exclusive(&root.0).expect("an idle edge holds no lease");
        assert!(live::Follower::open(&root.0).unwrap().1.is_none());
        let intent = ReplacementIntent {
            id: 1,
            plan: members.replacement_plan(&base, 0, 0, CANDIDATE).unwrap(),
        };
        if fence_membership {
            // A test-only stand-in for an authority-only membership format.
            // The covered edge must refuse it even before attempting a pin
            // handshake. This is not an encoding for authority recovery.
            let path = root.0.join("members.v1");
            let stage = root.0.join("test-envelope");
            let mut framed = b"forge-test-authority-only\0".to_vec();
            framed.extend_from_slice(&fs::read(&path).unwrap());
            fs::write(&stage, framed).unwrap();
            fs::rename(stage, path).unwrap();
        }
        store.begin_replacement(intent).unwrap();
        let [retired, _, _] = owners;
        let candidate = retired.listen(1).unwrap();
        // Model authority process loss after intent persistence. Reopen only
        // the database to prove the record survived, without reopening RPCs.
        drop((store, guard));
        let recovered = Store::open_existing(&root.0, 4096, 32, 32).unwrap();
        assert_eq!(
            recovered
                .replacement_state()
                .unwrap()
                .active
                .unwrap()
                .intent,
            intent
        );
        drop(recovered);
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
    } = Fixture::stage(false);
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
    let Fixture {
        edge,
        candidate,
        root,
    } = Fixture::stage(true);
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

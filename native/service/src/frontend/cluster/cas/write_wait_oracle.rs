//! Exercise actual owner dispatch with gated, pinned BatchUpdateBlobs replies.
use super::*;
use crate::{
    frontend::cluster::{Authority, Placement, catalog, connect, rotation},
    incoming::{REPLICA, member_header},
};
use api::{
    batch_update_blobs_request::Request as Put,
    content_addressable_storage_server::ContentAddressableStorageServer,
};
use std::{
    net::Ipv4Addr,
    pin::{Pin, pin},
    task::{Context, Poll, Waker},
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::{JoinSet, unconstrained},
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    metadata::{Ascii, MetadataValue},
    transport::Server,
};

const TEST_LIMIT: Duration = Duration::from_secs(5);
const PAYLOAD: usize = 16 * 1024;

struct Visit {
    tag: u8,
    member: usize,
    ack: oneshot::Sender<()>,
}

struct Owner {
    member: usize,
    pin: MetadataValue<Ascii>,
    visits: mpsc::Sender<Visit>,
}

#[tonic::async_trait]
impl ContentAddressableStorage for Owner {
    async fn batch_update_blobs(
        &self,
        request: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        let mut pins = request.metadata().get_all(REPLICA).iter();
        assert_eq!(pins.next(), Some(&self.pin));
        assert!(pins.next().is_none());
        let request = request.into_inner();
        assert!(request.instance_name.is_empty());
        assert_eq!(request.digest_function, 1);
        let [item] = request.requests.as_slice() else {
            panic!("expected a singleton batch");
        };
        assert_eq!(item.compressor, 0);
        assert_eq!(item.data.len(), PAYLOAD);
        let tag = item.data[0];
        assert!(item.data.iter().all(|&byte| byte == tag));
        assert_eq!(item.digest, Some(digest(&item.data)));

        let (ack, wait) = oneshot::channel();
        self.visits
            .try_send(Visit {
                tag,
                member: self.member,
                ack,
            })
            .map_err(|_| Status::internal("fixture visit queue overflow or closed"))?;
        timeout(TEST_LIMIT, wait)
            .await
            .map_err(|_| Status::deadline_exceeded("fixture owner gate timed out"))?
            .map_err(|_| Status::cancelled("fixture owner gate dropped"))?;
        Ok(Response::new(api::BatchUpdateBlobsResponse {
            responses: vec![WriteItem {
                digest: item.digest.clone(),
                status: None,
            }],
        }))
    }
}

struct Fixture {
    route: Cluster,
    visits: mpsc::Receiver<Visit>,
    _servers: JoinSet<()>,
}

impl Fixture {
    async fn new() -> Self {
        let (send, visits) = mpsc::channel(24);
        let mut servers = JoinSet::new();
        let mut ports = [0; 3];
        for (member, port) in ports.iter_mut().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let identity = member_header(&[member as u8 + 1; 32]);
            let owner = Owner {
                member,
                pin: identity.to_str().unwrap().parse().unwrap(),
                visits: send.clone(),
            };
            servers.spawn(async move {
                Server::builder()
                    .add_service(ContentAddressableStorageServer::new(owner))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
        }
        let mut peers = connect(vec![ports]).unwrap();
        for (member, peer) in peers[0].iter_mut().enumerate() {
            peer.replica = Some(member_header(&[member as u8 + 1; 32]));
        }
        let route = Cluster {
            staging: None,
            ledger_generation: None,
            shards: Arc::new(peers),
            actions: Authority::Quorum(catalog::batch_wait_catalog(vec![ports], false), 0),
            debt: None,
            tolerate_one: false,
            early_fallback: false,
            local_verify: false,
            spool: None,
            ram: None,
            proofs: Arc::default(),
            waves: None,
            rotation: Arc::new(rotation::Rotation::new(1)),
            placement: Arc::new(Placement::initial(1).unwrap()),
            metrics: None,
        };
        Self {
            route,
            visits,
            _servers: servers,
        }
    }
}

fn digest(data: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

async fn put(route: Cluster, tag: u8, kind: WaveKind) -> Result<(), Status> {
    let data = vec![tag; PAYLOAD];
    let digest = digest(&data);
    let request = api::BatchUpdateBlobsRequest {
        requests: vec![Put {
            digest: Some(digest.clone()),
            data,
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut replies = [WriteItem {
        digest: Some(digest),
        status: None,
    }];
    route
        .update_groups(&request, vec![vec![0]], &mut replies, kind, None, None, 0)
        .await?;
    assert!(replies[0].status.is_none(), "unexpected item refusal");
    Ok(())
}

fn poll<T>(future: Pin<&mut impl Future<Output = T>>) -> Poll<T> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

#[tokio::test]
async fn fifth_through_eighth_writes_wait_and_cancellation_releases_the_queue() {
    timeout(TEST_LIMIT, async {
        let mut fixture = Fixture::new().await;
        let pool = fixture.route.shards[0][0].unary.clone();
        assert_eq!(pool.available_permits(), 4);
        let mut updates = JoinSet::new();
        for tag in 0..4 {
            let kind = WaveKind::AdmittedUnary(Instant::now() + TEST_LIMIT);
            updates.spawn(put(fixture.route.clone(), tag, kind));
        }
        let mut gates = Vec::new();
        let mut next_member = [0; 9];
        for _ in 0..4 {
            let visit = fixture.visits.recv().await.unwrap();
            assert!(visit.tag < 4);
            assert_eq!((visit.member, next_member[usize::from(visit.tag)]), (0, 0));
            next_member[usize::from(visit.tag)] = 1;
            gates.push(visit.ack);
        }
        assert_eq!(pool.available_permits(), 0);

        // Use the selector called by BatchUpdateBlobs. Age the common deadline
        // by 60ms while the real owner replies are held. A 25ms waiter has
        // already expired. A one-second waiter can queue without any timed sleep.
        let WaveKind::AdmittedUnary(until) = fixture.route.batch_write_kind() else {
            panic!("quorum batch write has no admission deadline");
        };
        let kind = WaveKind::AdmittedUnary(until - Duration::from_millis(60));
        let mut queued = Vec::new();
        for tag in 4..8 {
            let mut update = Box::pin(unconstrained(put(fixture.route.clone(), tag, kind)));
            let state = poll(update.as_mut());
            assert!(
                state.is_pending(),
                "write {tag} refused before release: {state:?}"
            );
            queued.push(update);
        }
        // Cancel the queued head before returning any capacity. Its replacement
        // must reach every owner, and the cancelled item must reach none.
        drop(queued.remove(0));
        let mut replacement = Box::pin(unconstrained(put(fixture.route.clone(), 8, kind)));
        assert!(poll(replacement.as_mut()).is_pending());
        for update in queued.into_iter().chain([replacement]) {
            updates.spawn(update);
        }
        for gate in gates {
            gate.send(()).unwrap();
        }

        for _ in 0..8 * 3 - 4 {
            let visit = fixture.visits.recv().await.unwrap();
            assert_ne!(visit.tag, 4, "cancelled request reached an owner");
            let next = &mut next_member[usize::from(visit.tag)];
            assert_eq!(visit.member, *next);
            *next += 1;
            visit.ack.send(()).unwrap();
        }
        assert_eq!(next_member, [3, 3, 3, 3, 0, 3, 3, 3, 3]);
        while let Some(result) = updates.join_next().await {
            result.unwrap().unwrap();
        }
        let _all_slots = pool.acquire_many(4).await.unwrap();
        assert!(fixture.visits.try_recv().is_err());
    })
    .await
    .expect("gated owner writes did not complete");
}

#[tokio::test]
async fn later_replica_cannot_restart_the_batch_write_wait() {
    timeout(TEST_LIMIT, async {
        let mut fixture = Fixture::new().await;
        let pool = fixture.route.shards[0][0].unary.clone();
        let held = pool.clone().try_acquire_many_owned(3).unwrap();
        // An elapsed deadline allows an immediately free slot, but it cannot
        // be extended when a later owner has to wait for a slot.
        let elapsed = WaveKind::AdmittedUnary(Instant::now() - Duration::from_secs(1));
        let mut update = pin!(unconstrained(put(fixture.route.clone(), 0, elapsed)));
        let first = tokio::select! {
            visit = fixture.visits.recv() => visit.unwrap(),
            result = &mut update => panic!("first owner never reached: {result:?}"),
        };
        assert_eq!((first.tag, first.member), (0, 0));
        assert_eq!(pool.available_permits(), 0);

        // FIFO assigns the first owner's released slot to this waiter before
        // the same update tries to dispatch to the second owner.
        let mut waiter = pin!(pool.clone().acquire_owned());
        assert!(poll(waiter.as_mut()).is_pending());
        first.ack.send(()).unwrap();
        let (result, last) = tokio::select! {
            biased;
            permit = &mut waiter => {
                let permit = permit.unwrap();
                let Poll::Ready(result) = poll(update.as_mut()) else {
                    panic!("later replica renewed the elapsed write wait");
                };
                (result, permit)
            }
            result = &mut update => (result, waiter.await.unwrap()),
        };
        let error = result.unwrap_err();
        assert_eq!(error.code(), Code::ResourceExhausted);
        assert_eq!(error.message(), "owner unary queue full");
        assert!(fixture.visits.try_recv().is_err());
        drop((held, last));
        assert_eq!(pool.available_permits(), 4);
    })
    .await
    .expect("later-replica gate did not complete");
}

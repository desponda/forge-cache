use super::super::{Authority, Cluster, Placement, Ports, bind_layout, live, rotation};
use super::{Members, PlacementLease, reopen_authority};
use crate::{
    Cache, ContentAddressableStorage, ContentAddressableStorageServer, Store, api,
    cas_dir::Dir,
    incoming,
    wire::google::bytestream::{
        QueryWriteStatusRequest, ReadRequest, WriteRequest,
        byte_stream_client::ByteStreamClient,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use forge_service::store::ReplacementIntent;
use sha2::{Digest, Sha256};
use std::{net::Ipv4Addr, sync::Arc, task::Poll, time::Duration};
use tokio::{net::TcpListener, sync::oneshot, task::JoinSet, time::timeout};
use tokio_stream::{StreamExt, wrappers::TcpListenerStream};
use tonic::{Code, Request, Status, transport::Server};

mod stale_edge;

const DEADLINE: Duration = Duration::from_secs(8);
const CANDIDATE: [u8; 32] = [17; 32];
const MEMBERS: [[u8; 32]; 3] = [[1; 32], [2; 32], [3; 32]];

fn membership() -> Members {
    Members {
        large: false,
        generation: 1,
        ids: MEMBERS.to_vec(),
        added: vec![],
    }
}

async fn listen() -> TcpListener {
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap()
}

struct Blob {
    key: [u8; 32],
    data: &'static [u8],
}

impl Blob {
    fn new(data: &'static [u8]) -> Self {
        Self {
            key: Sha256::digest(data).into(),
            data,
        }
    }

    fn digest(&self) -> api::Digest {
        api::Digest {
            hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(self.key)),
            size_bytes: self.data.len() as i64,
        }
    }

    fn resource(&self) -> String {
        let digest = self.digest();
        format!("blobs/{}/{}", digest.hash, digest.size_bytes)
    }

    async fn update(&self, route: &Cluster) -> Result<(), Status> {
        let reply = route
            .batch_update_blobs(Request::new(api::BatchUpdateBlobsRequest {
                digest_function: 1,
                requests: vec![api::batch_update_blobs_request::Request {
                    digest: Some(self.digest()),
                    data: self.data.to_vec(),
                    compressor: 0,
                }],
                ..Default::default()
            }))
            .await?
            .into_inner();
        assert_eq!(reply.responses.len(), 1);
        let item = &reply.responses[0];
        assert_eq!(item.digest, Some(self.digest()));
        assert!(item.status.as_ref().is_none_or(|s| s.code == 0));
        Ok(())
    }

    async fn presence(&self, route: &Cluster) -> Result<(), Status> {
        let reply = route
            .find_missing_blobs(Request::new(api::FindMissingBlobsRequest {
                digest_function: 1,
                blob_digests: vec![self.digest()],
                ..Default::default()
            }))
            .await?
            .into_inner();
        assert!(reply.missing_blob_digests.is_empty(), "{reply:?}");
        Ok(())
    }

    async fn status(&self, route: &Cluster) -> Result<(), Status> {
        let reply = route
            .query_write_status(Request::new(QueryWriteStatusRequest {
                resource_name: format!("uploads/check/{}", self.resource()),
            }))
            .await?
            .into_inner();
        assert!(reply.complete);
        assert_eq!(reply.committed_size, self.data.len() as i64);
        Ok(())
    }

    async fn read(&self, route: &Cluster) {
        let reply = route
            .batch_read_blobs(Request::new(api::BatchReadBlobsRequest {
                digest_function: 1,
                digests: vec![self.digest()],
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.responses.len(), 1);
        let item = &reply.responses[0];
        assert_eq!(item.digest, Some(self.digest()));
        assert!(item.status.as_ref().is_none_or(|s| s.code == 0));
        assert_eq!(&item.data[..], self.data);

        let mut stream = route
            .read(Request::new(ReadRequest {
                resource_name: self.resource(),
                read_offset: 1,
                read_limit: 2,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            &stream.next().await.unwrap().unwrap().data[..],
            &self.data[1..3]
        );
        assert!(stream.next().await.is_none());
    }
}

#[tokio::test]
async fn replacement_mask_spends_only_the_retired_slot_for_every_slot() {
    for masked in 0..3 {
        for parallel in [false, true] {
            timeout(DEADLINE, exercise(masked, parallel)).await.unwrap();
        }
    }
}

async fn exercise(masked: usize, parallel: bool) {
    let dir = Dir::new();
    let [a, b, c] = [listen().await, listen().await, listen().await];
    let listeners = [a, b, c];
    let base = [listeners.each_ref().map(|l| l.local_addr().unwrap().port())];
    let members = membership();
    bind_layout(&dir.0, &base).unwrap();
    members.publish(&dir.0, &base).unwrap();
    let mut store = Store::open(&dir.0, 4096, 32, 32).unwrap();
    members.accept(&base, &mut store).unwrap();
    let intent = ReplacementIntent {
        id: 1,
        plan: members
            .replacement_plan(&base, 0, masked as u8, CANDIDATE)
            .unwrap(),
    };
    let lease = PlacementLease::acquire(&dir.0).unwrap();
    lease.publish(&base, intent).unwrap();
    store.begin_replacement(intent).unwrap();
    drop((store, lease));
    let lease = PlacementLease::acquire(&dir.0).unwrap();
    let mut store = Store::open_existing(&dir.0, 4096, 32, 32).unwrap();
    let record = reopen_authority(&mut store, &lease.load(&base).unwrap(), &base, true, true)
        .unwrap()
        .unwrap();
    assert_eq!(record.intent, intent);
    let slot = (
        usize::from(record.intent.plan.group),
        usize::from(record.intent.plan.slot),
    );
    let route = Cluster {
        spool: None,
        staging: None,
        ledger_generation: None,
        shards: Arc::new(members.connect_masked(&base, Some(slot)).unwrap()),
        actions: Authority::Local(Cache::new(store)),
        debt: None,
        tolerate_one: true,
        early_fallback: true,
        local_verify: false,
        ram: None,
        proofs: Arc::default(),
        waves: parallel.then(Arc::default),
        rotation: Arc::new(rotation::Rotation::new(1)),
        placement: Arc::new(Placement::initial(1).unwrap()),
        metrics: None,
    };
    let mut servers = JoinSet::new();
    let mut masked_listener = None;
    let mut stops = Vec::with_capacity(2);
    // Keep each real owner directory alive until its server is reaped.
    let stores = std::array::from_fn::<_, 3, _>(|_| Dir::new());
    for (member, listener) in listeners.into_iter().enumerate() {
        if member == masked {
            // A listening endpoint at the candidate port detects even a
            // connection that would have been rejected by the replica pin.
            masked_listener = Some(listener);
            continue;
        }
        let owner = Cache::new(Store::open(&stores[member].0, 4096, 32, 32).unwrap());
        let pin = incoming::member_header(&MEMBERS[member]);
        let (stop, stopped) = oneshot::channel();
        stops.push((member, stop));
        servers.spawn(async move {
            Server::builder()
                .layer(incoming::AdmissionLayer::new(Some(pin)))
                .add_service(ContentAddressableStorageServer::new(owner.clone()))
                .add_service(ByteStreamServer::new(owner))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
        });
    }
    let (lost, lost_stop) = stops.remove(0);
    // This hint must not turn the still-healthy survivor into a second omission.
    route.rotation.cool_down(0, lost);
    let batch = Blob::new(b"surviving batch payload");
    batch.update(&route).await.unwrap();
    batch.presence(&route).await.unwrap();
    batch.status(&route).await.unwrap();
    assert!(
        route
            .repair_pending(batch.key, batch.data.len() as u64)
            .await
            .unwrap()
    );

    let streamed = Blob::new(b"surviving ByteStream payload");
    let router = listen().await;
    let port = router.local_addr().unwrap().port();
    let rpc_route = route.clone();
    let (router_stop, router_stopped) = oneshot::channel();
    servers.spawn(async move {
        Server::builder()
            .add_service(ByteStreamServer::new(rpc_route))
            .serve_with_incoming_shutdown(TcpListenerStream::new(router), async {
                let _ = router_stopped.await;
            })
            .await
            .unwrap();
    });
    let mut client = ByteStreamClient::connect(format!("http://127.0.0.1:{port}"))
        .await
        .unwrap();
    let reply = client
        .write(tokio_stream::iter([WriteRequest {
            resource_name: format!("uploads/test/{}", streamed.resource()),
            write_offset: 0,
            finish_write: true,
            data: streamed.data.to_vec(),
        }]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.committed_size, streamed.data.len() as i64);
    streamed.status(&route).await.unwrap();
    assert!(
        route
            .repair_pending(streamed.key, streamed.data.len() as u64)
            .await
            .unwrap()
    );

    lost_stop.send(()).unwrap();
    servers.join_next().await.unwrap().unwrap();
    batch.read(&route).await;
    streamed.read(&route).await;
    let absent = Blob::new(b"second survivor required before acknowledging");
    for error in [
        absent.update(&route).await.unwrap_err(),
        batch.presence(&route).await.unwrap_err(),
        streamed.status(&route).await.unwrap_err(),
    ] {
        assert!(
            matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded),
            "{error}"
        );
    }
    assert!(
        !route
            .repair_pending(absent.key, absent.data.len() as u64)
            .await
            .unwrap()
    );

    let listener = masked_listener.unwrap();
    std::future::poll_fn(|cx| {
        assert!(
            listener.poll_accept(cx).is_pending(),
            "masked endpoint accepted traffic"
        );
        Poll::Ready(())
    })
    .await;
    drop(client);
    router_stop.send(()).unwrap();
    stops.pop().unwrap().1.send(()).unwrap();
    while let Some(task) = servers.join_next().await {
        task.unwrap();
    }
    drop(route);
    let store = Store::open_existing(&dir.0, 4096, 32, 32).unwrap();
    let tickets = store.pending_repairs(None).unwrap();
    let mut expected = [batch, streamed].map(|blob| (blob.key, blob.data.len() as u64));
    expected.sort_unstable();
    assert_eq!(tickets, expected);
    assert_eq!(
        store.placement_receipt().unwrap(),
        Some(intent.plan.current)
    );
}

#[test]
fn exclusive_replacement_drain_refuses_stale_direct_edge_leases() {
    let dir = Dir::new();
    let base: [Ports; 1] = [[9101, 9102, 9103]];
    bind_layout(&dir.0, &base).unwrap();
    membership().publish(&dir.0, &base).unwrap();
    let (_, old) = live::Follower::open(&dir.0).unwrap();
    let old = old.unwrap();
    // A live edge must keep its direct lease until all of its owner calls
    // return. An indefinitely held lease cannot be ignored as a timeout.
    assert!(live::exclusive(&dir.0).is_err());
    drop(old);
    let fence = live::exclusive(&dir.0).unwrap();
    assert!(live::Follower::open(&dir.0).unwrap().1.is_none());
    assert!(super::lock(&dir.0, true).is_err());
    drop(fence);
    assert!(live::Follower::open(&dir.0).unwrap().1.is_some());
}

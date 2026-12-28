//! One default instance with two fixed test-only receipt homes.
use super::*;
use crate::{
    Cache, ContentAddressableStorage, ContentAddressableStorageServer, Store, api,
    frontend::cluster::{Cluster, catalog::base_router},
    incoming::{REPLICA, member_header},
};
use api::{
    BatchReadBlobsRequest, BatchReadBlobsResponse, BatchUpdateBlobsRequest,
    BatchUpdateBlobsResponse, batch_update_blobs_request::Request as Item,
    content_addressable_storage_client::ContentAddressableStorageClient,
};
use std::{path::Path, time::Duration};
use tokio::time::timeout;

// Deliberately dispatch only singleton reads and writes. No production service
// or maintenance entrypoint can select this route.
#[derive(Clone)]
struct ReceiptRouter(Arc<[Cluster; 2]>);

fn receipt_home(key: Key) -> usize {
    usize::from(key[0] >> 7)
}

impl ReceiptRouter {
    fn route(&self, digest: Option<&api::Digest>) -> Result<&Cluster, Status> {
        let digest = digest.ok_or_else(|| Status::invalid_argument("expected one digest"))?;
        let (key, _) = crate::parse(digest)?;
        Ok(&self.0[receipt_home(key)])
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for ReceiptRouter {
    async fn batch_update_blobs(
        &self,
        request: Request<BatchUpdateBlobsRequest>,
    ) -> Result<Response<BatchUpdateBlobsResponse>, Status> {
        let [item] = request.get_ref().requests.as_slice() else {
            return Err(Status::invalid_argument("expected one upload"));
        };
        self.route(item.digest.as_ref())?
            .batch_update_blobs(request)
            .await
    }

    async fn batch_read_blobs(
        &self,
        request: Request<BatchReadBlobsRequest>,
    ) -> Result<Response<BatchReadBlobsResponse>, Status> {
        let [digest] = request.get_ref().digests.as_slice() else {
            return Err(Status::invalid_argument("expected one read"));
        };
        self.route(Some(digest))?.batch_read_blobs(request).await
    }
}

struct Cell {
    router: Cluster,
    ledger: Arc<Mutex<Ledger>>,
    stores: Vec<Cache>,
    _voters: JoinSet<Result<(), tonic::transport::Error>>,
}

impl Cell {
    async fn start(
        parent: &Path,
        name: &str,
        cluster_id: u64,
        seed: u64,
        owners: &mut JoinSet<Result<(), tonic::transport::Error>>,
    ) -> Self {
        let mut stores = Vec::new();
        let mut ids = Vec::new();
        let mut ports = [0; 3];
        for (slot, port) in ports.iter_mut().enumerate() {
            let path = parent.join(format!("{name}-{slot}"));
            std::fs::create_dir(&path).unwrap();
            let mut store = Store::open(&path, 1 << 20, 16, 64).unwrap();
            let id = store.ensure_member_id().unwrap();
            ids.push(id);
            let pin = member_header(&id);
            let cache = Cache::new(store);
            stores.push(cache.clone());
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let service = ContentAddressableStorageServer::with_interceptor(
                cache,
                move |request: Request<()>| {
                    let mut actual = request.metadata().get_all(REPLICA).iter();
                    if actual
                        .next()
                        .is_none_or(|value| value.as_encoded_bytes() != pin.as_bytes())
                        || actual.next().is_some()
                    {
                        return Err(Status::unavailable(crate::incoming::WRONG_MEMBER));
                    }
                    Ok(request)
                },
            );
            owners.spawn(async move {
                Server::builder()
                    .add_service(service)
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
            });
        }
        let Fixture {
            catalog,
            ledger,
            _peers,
        } = Fixture::start_identified_roster(
            [seed, 0, 0],
            false,
            false,
            vec![ports],
            ids,
            cluster_id,
        )
        .await;
        Self {
            router: base_router(Arc::new(catalog)).unwrap(),
            ledger,
            stores,
            _voters: _peers,
        }
    }

    fn check(&self, used: u64, expected: &[Blob]) {
        let ledger = self.ledger.lock().unwrap();
        ledger.assert_accounting([used, 0, 0]);
        // The seed exists only in accounting. Every receipt row present is
        // an actual mutation published through the Cluster under test.
        assert_eq!(ledger.rows.len(), 2 + expected.len());
        for &blob in expected {
            assert!(ledger.rows.contains_key(&object(blob)));
        }
    }

    fn check_bytes(&self, (key, size): Blob, expected: Option<&[u8]>) {
        for cache in &self.stores {
            let store = cache.store.read().unwrap();
            assert_eq!(store.get(key, size).unwrap().as_deref(), expected);
        }
    }
}

fn upload(data: &'static [u8]) -> (Blob, BatchUpdateBlobsRequest) {
    let hash = Sha256::digest(data);
    let digest = api::Digest {
        hash: format!("{hash:x}"),
        size_bytes: data.len() as i64,
    };
    let batch = BatchUpdateBlobsRequest {
        digest_function: 1,
        requests: vec![Item {
            digest: Some(digest),
            data: data.into(),
            compressor: 0,
        }],
        ..Default::default()
    };
    ((hash.into(), data.len() as u64), batch)
}

fn read(batch: &BatchUpdateBlobsRequest) -> BatchReadBlobsRequest {
    BatchReadBlobsRequest {
        digest_function: 1,
        digests: vec![batch.requests[0].digest.clone().unwrap()],
        ..Default::default()
    }
}

fn check_write(reply: BatchUpdateBlobsResponse, batch: &BatchUpdateBlobsRequest) {
    let [row] = reply.responses.as_slice() else {
        panic!("expected one successful write response");
    };
    assert_eq!(row.digest, batch.requests[0].digest);
    assert!(row.status.is_none());
}

fn check_read(reply: BatchReadBlobsResponse, batch: &BatchUpdateBlobsRequest) {
    let [row] = reply.responses.as_slice() else {
        panic!("expected one successful read response");
    };
    assert_eq!(row.digest, batch.requests[0].digest);
    assert!(row.status.is_none());
    assert_eq!(row.data, batch.requests[0].data);
}

#[tokio::test]
async fn partition_receipts_cross_seeded_cap_and_refuse_without_same_home() {
    timeout(Duration::from_secs(20), exercise()).await.unwrap();
}

async fn exercise() {
    let root = crate::cas_dir::Dir::new();
    let mut owners = JoinSet::new();
    let left = Cell::start(&root.0, "left", CLUSTER, OBJECT_LIMIT - 1, &mut owners).await;
    let right = Cell::start(&root.0, "right", CLUSTER + 1, 0, &mut owners).await;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let partitioned = ReceiptRouter(Arc::new([left.router.clone(), right.router.clone()]));
    owners.spawn(async move {
        Server::builder()
            .add_service(ContentAddressableStorageServer::new(partitioned))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
    });
    let mut client = ContentAddressableStorageClient::connect(uri).await.unwrap();
    let (first, left_write) = upload(b"second");
    let (second, right_write) = upload(b"first");
    let (excess, left_excess) = upload(b"right progress");
    let (healthy, healthy_write) = upload(b"third");

    check_write(
        client
            .batch_update_blobs(left_write.clone())
            .await
            .unwrap()
            .into_inner(),
        &left_write,
    );
    // The same second upload against the unpartitioned catalog hits its
    // existing global limit before touching any owner or receipt row.
    let single = left
        .router
        .batch_update_blobs(Request::new(right_write.clone()))
        .await;
    assert_eq!(single.unwrap_err().code(), Code::ResourceExhausted);
    left.check_bytes(second, None);
    check_write(
        client
            .batch_update_blobs(right_write.clone())
            .await
            .unwrap()
            .into_inner(),
        &right_write,
    );
    // A duplicate is still admitted at the local cap without another charge.
    check_write(
        client
            .batch_update_blobs(left_write.clone())
            .await
            .unwrap()
            .into_inner(),
        &left_write,
    );
    assert_eq!(left.ledger.lock().unwrap().calls.committed, 1);
    left.check(OBJECT_LIMIT, &[first]);
    right.check(1, &[second]);

    for batch in [&left_write, &right_write] {
        check_read(
            client
                .batch_read_blobs(read(batch))
                .await
                .unwrap()
                .into_inner(),
            batch,
        );
    }
    left.check_bytes(first, Some(b"second"));
    right.check_bytes(second, Some(b"first"));
    left.check_bytes(second, None);
    right.check_bytes(first, None);
    assert_eq!(
        client
            .batch_update_blobs(left_excess.clone())
            .await
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );

    let other_traffic = || {
        let ledger = right.ledger.lock().unwrap();
        (
            ledger.calls.reads,
            ledger.calls.writes,
            ledger.calls.committed,
        )
    };
    let before = other_traffic();
    left.ledger.lock().unwrap().fault = Fault::LoseReads;
    assert_eq!(
        client
            .batch_read_blobs(read(&left_write))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    assert_eq!(
        client
            .batch_update_blobs(left_excess)
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    assert_eq!(
        other_traffic(),
        before,
        "failed requests tried the other authority"
    );
    left.check_bytes(excess, None);
    right.check_bytes(excess, None);

    check_write(
        client
            .batch_update_blobs(healthy_write.clone())
            .await
            .unwrap()
            .into_inner(),
        &healthy_write,
    );
    check_read(
        client
            .batch_read_blobs(read(&healthy_write))
            .await
            .unwrap()
            .into_inner(),
        &healthy_write,
    );
    right.check_bytes(healthy, Some(b"third"));
    left.check(OBJECT_LIMIT, &[first]);
    right.check(2, &[second, healthy]);
}

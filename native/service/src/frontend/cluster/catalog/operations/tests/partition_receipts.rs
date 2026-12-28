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
use std::{
    path::Path,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    time::Duration,
};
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
    owner_calls: Arc<[AtomicUsize; 3]>,
    third_closed: Arc<AtomicBool>,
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
        let owner_calls = Arc::new(std::array::from_fn(|_| AtomicUsize::new(0)));
        let third_closed = Arc::new(AtomicBool::new(false));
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
            let calls = owner_calls.clone();
            let gate = third_closed.clone();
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
                    calls[slot].fetch_add(1, SeqCst);
                    if slot == 2 && gate.load(SeqCst) {
                        return Err(Status::unavailable("fixture third owner unavailable"));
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
            owner_calls,
            third_closed,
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

    fn owner_calls(&self) -> [usize; 3] {
        self.owner_calls.each_ref().map(|count| count.load(SeqCst))
    }

    fn traffic(&self) -> (usize, [usize; 3], usize, [usize; 3]) {
        let ledger = self.ledger.lock().unwrap();
        (
            ledger.calls.reads,
            ledger.calls.writes,
            ledger.calls.committed,
            self.owner_calls(),
        )
    }

    fn incarnation(&self, blob: Blob) -> (i64, i64, i64, Vec<u8>) {
        let ledger = self.ledger.lock().unwrap();
        let row = &ledger.rows[&object(blob)];
        (row.created, row.revision, row.version, row.value.clone())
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

    // The third attempt reaches the enrolled owner with its expected pin,
    // but the owner refuses before accepting bytes. Two successful owner
    // writes must not produce a catalog receipt or consume its last credit.
    let right_before = right.traffic();
    left.third_closed.store(true, SeqCst);
    assert_eq!(
        client
            .batch_update_blobs(left_write.clone())
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    assert_eq!(left.owner_calls(), [1; 3]);
    left.ledger.lock().unwrap().assert_read_only();
    left.check(OBJECT_LIMIT - 1, &[]);
    for (slot, owner) in left.stores.iter().enumerate() {
        assert_eq!(
            owner
                .store
                .read()
                .unwrap()
                .get(first.0, first.1)
                .unwrap()
                .as_deref(),
            (slot < 2).then_some(b"second".as_slice())
        );
    }
    assert_eq!(right.traffic(), right_before);

    // The next attempt completes all three owners. Drop the catalog
    // response after the fixture commits the real receipt transaction.
    left.third_closed.store(false, SeqCst);
    left.ledger.lock().unwrap().fault = Fault::LoseReply;
    assert_eq!(
        client
            .batch_update_blobs(left_write.clone())
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    assert_eq!(left.owner_calls(), [2; 3]);
    left.check_bytes(first, Some(b"second"));
    left.check(OBJECT_LIMIT, &[first]);
    let committed = left.traffic();
    assert_eq!((committed.1, committed.2), ([1, 0, 0], 1));
    let incarnation = left.incarnation(first);
    assert_eq!(incarnation.0, incarnation.1);
    assert_eq!(incarnation.2, 1);
    assert_eq!(right.traffic(), right_before);

    // Retry explicitly through the same public route. The normal owner
    // write path still runs, but there is no new receipt transaction.
    check_write(
        client
            .batch_update_blobs(left_write.clone())
            .await
            .unwrap()
            .into_inner(),
        &left_write,
    );
    let retried = left.traffic();
    assert_eq!(
        (retried.0, retried.1, retried.2, retried.3),
        (committed.0 + 1, committed.1, committed.2, [3; 3])
    );
    assert_eq!(left.incarnation(first), incarnation);
    left.check(OBJECT_LIMIT, &[first]);
    assert_eq!(right.traffic(), right_before);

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

    let before = right.traffic();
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
        right.traffic(),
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

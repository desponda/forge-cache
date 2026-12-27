//! Exercise the public write-status RPC across catalog placement changes.

use super::*;
use crate::{
    Cache, Store,
    frontend::cluster::{
        Cluster,
        catalog::{base_router, routes::Routes},
    },
    incoming::{AdmissionLayer, member_header},
    wire::google::bytestream::{
        QueryWriteStatusRequest, QueryWriteStatusResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use tokio::time::timeout;

struct Owner {
    cache: Cache,
    port: u16,
    pin: [u8; 32],
}

impl Owner {
    async fn start(
        path: &std::path::Path,
        jobs: &mut JoinSet<Result<(), tonic::transport::Error>>,
    ) -> Self {
        let mut store = Store::open(path, 1 << 20, 16, 64).unwrap();
        let pin = store.ensure_member_id().unwrap();
        let cache = Cache::new(store);
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let service = ByteStreamServer::new(cache.clone());
        jobs.spawn(async move {
            Server::builder()
                .layer(AdmissionLayer::new(Some(member_header(&pin))))
                .add_service(service)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
        });
        Self { cache, port, pin }
    }

    fn put(&self, data: &[u8]) {
        self.cache
            .store
            .write()
            .unwrap()
            .put(Sha256::digest(data).into(), data)
            .unwrap();
    }
}

fn receipt(catalog: &Catalog, data: &[u8]) -> Put {
    let blob = (Sha256::digest(data).into(), data.len() as u64);
    let key = object(blob);
    put(&key, record::seal(&key, &catalog.fingerprint))
}

async fn query(router: &Cluster, data: &[u8]) -> Result<QueryWriteStatusResponse, Status> {
    let resource_name = format!(
        "uploads/receipt-test/blobs/{:x}/{}",
        Sha256::digest(data),
        data.len()
    );
    timeout(
        std::time::Duration::from_secs(4),
        router.query_write_status(Request::new(QueryWriteStatusRequest { resource_name })),
    )
    .await
    .expect("write-status test deadline")
    .map(Response::into_inner)
}

async fn expect_complete(router: &Cluster, data: &[u8]) {
    let reply = query(router, data).await.expect("upload must be complete");
    assert!(reply.complete);
    assert_eq!(reply.committed_size, data.len() as i64);
}

fn router_fixture(fixture: &Fixture, old: [&Owner; 3]) -> (Arc<Catalog>, Cluster) {
    let catalog = Arc::new(
        Catalog::new(&Config {
            cluster_id: CLUSTER,
            member_ids: VOTERS,
            endpoints: fixture.catalog.base.endpoints,
            groups: vec![old.map(|owner| owner.port)],
            two_copy: false,
            striped: false,
            members: Members {
                large: false,
                ids: old.map(|owner| owner.pin).into(),
                generation: 1,
                added: Vec::new(),
            },
        })
        .unwrap(),
    );
    *fixture.ledger() = Ledger::new(&catalog.config, [0; 3]);
    let router = base_router(catalog.clone()).unwrap();
    (catalog, router)
}

#[tokio::test]
async fn pending_write_status_distinguishes_receipts_before_and_after_prepare() {
    // In the equal-weight first append the original group retains ranks
    // through 0x7fd2c2974b93e396. The three fixture ranks are
    // 0x8c7c6dcb0b9f4e66, 0xeda21246a81a9d71, and 0xc0f4bd9c3e3f1203.
    const OLD: &[u8] = b"before-prepare-1";
    const NEW: &[u8] = b"after-prepare-0";
    const INCOMPLETE: &[u8] = b"missing-current-1";

    let root = crate::cas_dir::Dir::new();
    let mut jobs = JoinSet::new();
    let mut owners = Vec::with_capacity(6);
    for index in 0..6 {
        let path = root.0.join(format!("owner-{index}"));
        std::fs::create_dir(&path).unwrap();
        owners.push(Owner::start(&path, &mut jobs).await);
    }
    let [a, b, c, x, y, z] = owners.as_slice() else {
        panic!("expected six owners");
    };

    let fixture = Fixture::start([0; 3]).await;
    let (catalog, router) = router_fixture(&fixture, [a, b, c]);

    for owner in [a, b, c] {
        owner.put(OLD);
        owner.put(NEW);
    }
    a.put(INCOMPLETE);
    b.put(INCOMPLETE);
    fixture.ledger().write([
        receipt(&catalog, OLD),
        receipt(&catalog, INCOMPLETE),
        put(USAGE_KEY, usage([2, 0, 0])),
    ]);
    expect_complete(&router, OLD).await;

    let pending = Routes::decode(&catalog.base, &catalog.config, 0)
        .unwrap()
        .begin(
            &catalog.base,
            [x.port, y.port, z.port],
            [x.pin, y.pin, z.pin],
            1,
        )
        .unwrap();
    fixture
        .ledger()
        .write([put(CONFIG, pending.encode(&catalog.base).unwrap())]);
    fixture
        .ledger()
        .write([receipt(&catalog, NEW), put(USAGE_KEY, usage([3, 0, 0]))]);

    // No target has OLD. Its revision-2 receipt predates the revision-3
    // prepare and the current copies still suffice.
    expect_complete(&router, OLD).await;
    let epoch = catalog.installed().unwrap().unwrap();
    assert_eq!(epoch.revision, 3);
    assert!(epoch.routes.next.is_some());
    assert_eq!(
        query(&router, INCOMPLETE).await.unwrap_err().code(),
        Code::NotFound,
        "a receipt predating prepare still needs every current owner",
    );

    // The later receipt needs both placements. Model a lost target copy
    // after publication by making the target stores visible one at a time.
    assert_eq!(
        query(&router, NEW).await.unwrap_err().code(),
        Code::NotFound
    );
    x.put(NEW);
    y.put(NEW);
    assert_eq!(
        query(&router, NEW).await.unwrap_err().code(),
        Code::NotFound
    );
    z.put(NEW);
    expect_complete(&router, NEW).await;
    expect_complete(&router, OLD).await;

    {
        let ledger = fixture.ledger();
        assert_eq!(
            ledger.rows[&object((Sha256::digest(OLD).into(), OLD.len() as u64))].created,
            2
        );
        assert_eq!(
            ledger.rows[&object((Sha256::digest(NEW).into(), NEW.len() as u64))].created,
            4
        );
        assert_eq!(ledger.revision, 4);
        ledger.assert_read_only();
        ledger.assert_accounting([3, 0, 0]);
    }
    jobs.shutdown().await;
}

#[tokio::test]
async fn empty_write_status_refreshes_an_idle_router_after_activation() {
    let root = crate::cas_dir::Dir::new();
    let mut original = JoinSet::new();
    let mut replacement = JoinSet::new();
    let mut owners = Vec::with_capacity(6);
    for (label, jobs) in [
        ("original", &mut original),
        ("replacement", &mut replacement),
    ] {
        for index in 0..3 {
            let path = root.0.join(format!("{label}-{index}"));
            std::fs::create_dir(&path).unwrap();
            owners.push(Owner::start(&path, jobs).await);
        }
    }
    let [a, b, c, x, y, z] = owners.as_slice() else {
        panic!("expected six owners");
    };
    let fixture = Fixture::start([0; 3]).await;
    let (catalog, router) = router_fixture(&fixture, [a, b, c]);
    let empty: Key = Sha256::digest([]).into();
    assert_eq!(u16::from_le_bytes([empty[0], empty[1]]), 45283);
    // Start with the original route installed. Keep the router idle while
    // both subsequent CONFIG revisions are committed by another actor.
    catalog.ready().await.unwrap();
    let (initial, revision) = router.routed().unwrap();
    assert_eq!((initial.shard(&empty), revision), (0, 1));
    let pending = Routes::decode(&catalog.base, &catalog.config, 0)
        .unwrap()
        .begin(
            &catalog.base,
            [x.port, y.port, z.port],
            [x.pin, y.pin, z.pin],
            1,
        )
        .unwrap();
    let active = pending.finish().unwrap();
    {
        let mut ledger = fixture.ledger();
        for routes in [pending, active] {
            ledger.write([put(CONFIG, routes.encode(&catalog.base).unwrap())]);
        }
        assert_eq!(ledger.revision, 3);
    }
    assert_eq!(catalog.installed().unwrap().unwrap().revision, 1);
    // The old listeners have never received an RPC from this router, so
    // stopping the servers leaves no established streams on the old triple.
    original.shutdown().await;

    // Standard owners can answer for canonical empty content without a put.
    // Only a fresh route can reach the new triple for bucket 45283.
    expect_complete(&router, &[]).await;
    let (current, revision) = router.routed().unwrap();
    assert_eq!((current.shard(&empty), revision), (1, 3));
    let epoch = catalog.installed().unwrap().unwrap();
    assert_eq!(epoch.routes.current.generation, 2);
    assert!(epoch.routes.next.is_none());
    {
        let ledger = fixture.ledger();
        assert_eq!(ledger.revision, 3);
        assert!(!ledger.rows.contains_key(&object((empty, 0))));
        ledger.assert_read_only();
        ledger.assert_accounting([0; 3]);
    }
    replacement.shutdown().await;
}

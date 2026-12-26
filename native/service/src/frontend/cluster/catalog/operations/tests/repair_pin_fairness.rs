//! Drive the actual catalog repair loop through two pages with real owner
//! storage and admission. The existing voter ledger witnesses retirement.
use super::*;
use crate::{
    Cache, Store,
    api::capabilities_server::CapabilitiesServer,
    bytestream::Budget,
    cas_dir::Dir,
    frontend::{cluster::catalog::base_router, spool_lease::SpoolLease},
    incoming::{AdmissionLayer, REPLICA, large_member_pin, member_header},
    wire::google::bytestream::byte_stream_server::ByteStreamServer,
};
use forge_service::store::LARGE_OBJECT_LIMIT;
use std::{
    sync::{
        OnceLock,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{
    sync::oneshot,
    time::{Instant, timeout},
};

fn ticket((digest, size): Blob) -> Vec<u8> {
    [FIXTURE_DEBT_PREFIX, &digest, &size.to_be_bytes()].concat()
}

#[tokio::test]
async fn wrong_pin_skips_next_page_before_pacing_and_healthy_group_retires() {
    let dir = Dir::new();
    let mut servers = JoinSet::new();
    // All initial placement buckets with an odd first digest byte belong
    // to group 1. These receipts sort after the group-0 page and sentinel.
    let (healthy, data) = (0..=255u8)
        .find_map(|i| {
            let bytes = [i; 97];
            let digest: Key = Sha256::digest(bytes).into();
            (digest[0] % 2 == 1).then_some(((digest, 97), bytes))
        })
        .expect("small group-1 payload");
    let probe = Arc::new(OnceLock::new());
    let stale_reads = Arc::new(AtomicUsize::new(0));
    let expected_id = [99; 32];
    let stale_writes = Arc::new(AtomicUsize::new(0));
    let mut owners = Vec::with_capacity(6);
    let mut pins = Vec::with_capacity(6);
    let mut ports = Vec::with_capacity(6);
    for slot in 0..6 {
        let path = dir.0.join(format!("owner-{slot}"));
        std::fs::create_dir(&path).unwrap();
        let mut store = Store::open_large(&path, 128 << 20, 128, 512, false).unwrap();
        let pin = store.ensure_member_id().unwrap();
        if matches!(slot, 3 | 4) {
            store.put(healthy.0, &data).unwrap();
        }
        let mut cache = Cache::new(store);
        cache.staging = Some(Budget::open_with_floor(&path, 0).unwrap());
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        ports.push(listener.local_addr().unwrap().port());
        pins.push(pin);
        owners.push(cache.clone());
        let probe = probe.clone();
        let reads = stale_reads.clone();
        let expected_pin = large_member_pin(&member_header(&expected_id));
        let writes = stale_writes.clone();
        servers.spawn(async move {
            Server::builder()
                .layer(tower::util::MapRequestLayer::new(
                    move |req: http::Request<Body>| {
                        if slot == 0 {
                            match req.uri().path() {
                                "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities"
                                    if !req.headers().contains_key(REPLICA) =>
                                {
                                    assert!(
                                        probe.set(Instant::now()).is_ok(),
                                        "repeated discovery within the same scan"
                                    );
                                }
                                "/google.bytestream.ByteStream/Read" => {
                                    assert_eq!(req.headers().get(REPLICA), Some(&expected_pin));
                                    reads.fetch_add(1, Relaxed);
                                }
                                "/google.bytestream.ByteStream/Write" => {
                                    writes.fetch_add(1, Relaxed);
                                }
                                _ => {}
                            }
                        }
                        req
                    },
                ))
                .layer(AdmissionLayer::new(Some(member_header(&pin))).for_large_owner())
                .add_service(CapabilitiesServer::new(cache.clone()))
                .add_service(ByteStreamServer::new(cache))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
        });
    }

    assert!(!pins.contains(&expected_id));
    pins[0] = expected_id; // The endpoint serves the previous disk, not the installed pin.
    let (groups, tail) = ports.as_chunks::<3>();
    assert!(tail.is_empty());
    let groups = groups.to_vec();
    let fixture = Fixture::start_roster([0; 3], true, true, groups, pins).await;
    let mut blocked = (1..=64)
        .map(|i| {
            let mut digest = [0; 32];
            digest[1] = i;
            (digest, 97)
        })
        .collect::<Vec<_>>();
    let mut last = [0; 32];
    last[1] = 65;
    // Paying pace for this ticket after the first discovery would take
    // 4.106 seconds even if an owner RPC immediately refused.
    blocked.push((last, LARGE_OBJECT_LIMIT as u64));
    let healthy_ticket = ticket(healthy);
    let (retired, retirement) = oneshot::channel();
    let before = {
        let mut ledger = fixture.ledger();
        let fingerprint = ledger.fingerprint;
        let items = blocked.iter().copied().chain([healthy]);
        let rows = items.flat_map(|item| {
            [object(item), ticket(item)].map(|key| put(&key, record::seal(&key, &fingerprint)))
        });
        ledger.write(rows.chain([
            put(USAGE_KEY, usage([66, 0, 0])),
            put(FIXTURE_DEBT_KEY, record::count_bytes(66)),
        ]));
        ledger.assert_accounting([66, 0, 0]);
        ledger.repair_watch = Some(RepairWatch {
            page_starts: Vec::new(),
            ticket: healthy_ticket.clone(),
            retired: Some(retired),
        });
        ledger.rows.clone()
    };

    let catalog = Arc::new(Catalog::new(&fixture.catalog.base).unwrap());
    catalog.ready().await.unwrap();
    let mut router = base_router(catalog).unwrap();
    let scratch = Dir::new();
    router.spool = Some(SpoolLease::open(&scratch.0, 2, 256 << 20).unwrap());
    for item in &blocked {
        assert_eq!(router.shard(&item.0), 0);
    }
    assert_eq!(router.shard(&healthy.0), 1);
    let retired_at = timeout(Duration::from_secs(12), async {
        tokio::select! {
            _ = router.recover_catalog() => panic!("repair loop exited"),
            event = retirement => event.expect("commit witness"),
        }
    })
    .await
    .expect("healthy debt did not retire");
    let discovered_at = *probe.get().expect("stale identity discovery");
    assert!(
        retired_at - discovered_at < Duration::from_millis(4106),
        "healthy debt did not retire before pacing the 128 MiB stale ticket"
    );
    assert_eq!(stale_reads.load(Relaxed), 1);

    let ledger = fixture.ledger();
    let mut second_start = ticket(blocked[63]);
    second_start.push(0);
    assert_eq!(
        ledger.repair_watch.as_ref().unwrap().page_starts,
        [FIXTURE_DEBT_PREFIX.to_vec(), second_start],
    );
    assert_eq!(ledger.calls.committed, 1);
    assert_eq!(ledger.rows.len(), before.len() - 1);
    for (key, row) in &before {
        if *key != healthy_ticket && key != FIXTURE_DEBT_KEY {
            assert_eq!(ledger.rows[key].encode_to_vec(), row.encode_to_vec());
        }
    }
    assert_eq!(ledger.rows[FIXTURE_DEBT_KEY].value, record::count_bytes(65));
    ledger.assert_accounting([66, 0, 0]);
    drop(ledger);
    assert_eq!(stale_writes.load(Relaxed), 0);
    for owner in &owners[3..] {
        assert_eq!(
            owner
                .store
                .read()
                .unwrap()
                .get(healthy.0, healthy.1)
                .unwrap()
                .unwrap(),
            data
        );
    }
}

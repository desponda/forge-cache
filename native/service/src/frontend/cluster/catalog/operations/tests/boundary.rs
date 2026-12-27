use super::*;
use crate::{
    Cache, api,
    frontend::cluster::{Authority, Cluster, Placement, connect, rotation},
};
use api::{
    batch_update_blobs_request,
    content_addressable_storage_server::{
        ContentAddressableStorage, ContentAddressableStorageServer,
    },
};
use forge_service::store::Store;

fn key(item: &batch_update_blobs_request::Request) -> Blob {
    (Sha256::digest(&item.data).into(), item.data.len() as u64)
}

fn batch_with_duplicates() -> api::BatchUpdateBlobsRequest {
    let mut requests: Vec<_> = (0..61)
        .map(|id| {
            let data = format!("boundary publication {id}").into_bytes();
            batch_update_blobs_request::Request {
                digest: Some(api::Digest {
                    hash: format!("{:x}", Sha256::digest(&data)),
                    size_bytes: data.len() as i64,
                }),
                data,
                ..Default::default()
            }
        })
        .collect();
    requests.extend([requests[0].clone(), requests[60].clone()]);
    requests.push(batch_update_blobs_request::Request {
        compressor: 1,
        ..requests[0].clone()
    });
    api::BatchUpdateBlobsRequest {
        digest_function: 1,
        requests,
        ..Default::default()
    }
}

async fn router(dir: &std::path::Path, catalog: Catalog) -> (Cluster, JoinSet<()>) {
    let mut ports = [0; 3];
    let mut owners = JoinSet::new();
    for (index, port) in ports.iter_mut().enumerate() {
        let path = dir.join(index.to_string());
        std::fs::create_dir(&path).unwrap();
        let store = Store::open(&path, 4 << 20, 256, 1024).unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        *port = listener.local_addr().unwrap().port();
        owners.spawn(async move {
            Server::builder()
                .add_service(ContentAddressableStorageServer::new(Cache::new(store)))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
    }
    let cluster = Cluster {
        staging: None,
        ledger_generation: None,
        debt: None,
        tolerate_one: false,
        early_fallback: false,
        local_verify: false,
        spool: None,
        ram: None,
        proofs: Arc::default(),
        waves: None,
        rotation: Arc::new(rotation::Rotation::new(1)),
        metrics: None,
        placement: Arc::new(Placement::initial(1).unwrap()),
        shards: Arc::new(connect(vec![ports]).unwrap()),
        actions: Authority::Quorum(Arc::new(catalog), 0),
    };
    (cluster, owners)
}

async fn assert_batch_result(router: &Cluster, request: &api::BatchUpdateBlobsRequest, tail: Code) {
    let reply = router
        .batch_update_blobs(Request::new(request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.responses.len(), request.requests.len());
    for (index, (expected, actual)) in request.requests.iter().zip(reply.responses).enumerate() {
        assert_eq!(
            actual.digest, expected.digest,
            "response {index} changed digest"
        );
        let expected_code = match index {
            60 | 62 => tail,
            63 => Code::InvalidArgument,
            _ => Code::Ok,
        };
        let actual_code = actual
            .status
            .map_or(Code::Ok, |status| Code::from_i32(status.code));
        assert_eq!(actual_code, expected_code, "response {index}");
    }
}

#[tokio::test]
async fn quota_race_preserves_the_committed_page_and_marks_only_the_unpublished_items() {
    let fixture = Fixture::start([OBJECT_LIMIT - 61, 0, 0]).await;
    let winner = object(FIRST);
    fixture.fault(Fault::Concurrent(vec![
        put(&winner, record::seal(&winner, &fixture.catalog.fingerprint)),
        put(USAGE_KEY, usage([OBJECT_LIMIT - 60, 0, 0])),
    ]));
    let Fixture {
        catalog,
        ledger,
        _peers,
    } = fixture;
    let dir = crate::cas_dir::Dir::new();
    let (router, _owners) = router(&dir.0, catalog).await;
    let request = batch_with_duplicates();
    assert_batch_result(&router, &request, Code::ResourceExhausted).await;

    let ledger = ledger.lock().unwrap();
    // Preflight, first-page conflict and replan, last-page quota check,
    // then the visibility read used to construct the per-item reply.
    assert_eq!(
        ledger.calls,
        Calls {
            reads: 5,
            writes: [2, 0, 0],
            committed: 1
        }
    );
    ledger.assert_accounting([OBJECT_LIMIT, 0, 0]);
    assert!(ledger.rows.contains_key(&winner));
    for item in &request.requests[..60] {
        assert!(ledger.rows.contains_key(&object(key(item))));
    }
    assert!(
        !ledger
            .rows
            .contains_key(&object(key(&request.requests[60])))
    );
}

#[tokio::test]
async fn last_page_conflicts_stop_at_the_retry_limit_and_retry_charges_only_the_tail() {
    let request = batch_with_duplicates();
    let fixture = Fixture::start([OBJECT_LIMIT - 61, 0, 0]).await;
    let prefix: Vec<_> = request.requests[..60].iter().map(key).collect();
    fixture.catalog.publish(&prefix).await.unwrap();
    let prefix_revision = {
        let mut ledger = fixture.ledger();
        assert_eq!(
            ledger.calls,
            Calls {
                reads: 1,
                writes: [1, 0, 0],
                committed: 1,
            }
        );
        ledger.fault = Fault::BumpUsage;
        ledger.rows[&object(prefix[0])].revision
    };

    let Fixture {
        catalog,
        ledger,
        _peers,
    } = fixture;
    let dir = crate::cas_dir::Dir::new();
    let (router, _owners) = router(&dir.0, catalog).await;
    assert_batch_result(&router, &request, Code::Aborted).await;
    let tail = object(key(&request.requests[60]));
    {
        let mut ledger = ledger.lock().unwrap();
        assert_eq!(
            ledger.calls,
            Calls {
                // Seed, preflight, two standalone tail snapshots and recovery.
                // Six more snapshots ride on failed tail mutations.
                reads: 5,
                writes: [9, 0, 0],
                committed: 1
            }
        );
        ledger.assert_accounting([OBJECT_LIMIT - 1, 0, 0]);
        assert!(!ledger.rows.contains_key(&tail));
        ledger.fault = Fault::None;
    }

    assert_batch_result(&router, &request, Code::Ok).await;
    let ledger = ledger.lock().unwrap();
    assert_eq!(
        ledger.calls,
        Calls {
            // One retry preflight and one tail publication lookup.
            reads: 7,
            writes: [10, 0, 0],
            committed: 2
        }
    );
    ledger.assert_accounting([OBJECT_LIMIT, 0, 0]);
    for blob in prefix {
        assert_eq!(ledger.rows[&object(blob)].revision, prefix_revision);
    }
    assert!(ledger.rows[&tail].revision > prefix_revision);
}

#[tokio::test]
async fn sixty_fifth_lookup_checks_a_wrong_size_independently_of_repeated_hits() {
    let fixture = Fixture::start([OBJECT_LIMIT - 64, 0, 0]).await;
    let mut items = distinct_fixtures(64);
    fixture.catalog.publish(&items).await.unwrap();
    {
        let ledger = fixture.ledger();
        assert_eq!(
            ledger.calls,
            Calls {
                reads: 2,
                writes: [2, 0, 0],
                committed: 2
            }
        );
        ledger.assert_accounting([OBJECT_LIMIT, 0, 0]);
    }
    let existing = items[0];
    let wrong_size = (existing.0, existing.1 + 1);
    items.extend([existing, existing]);
    assert!(
        fixture
            .catalog
            .missing(&items)
            .await
            .unwrap()
            .missing
            .is_empty()
    );
    assert_eq!(fixture.ledger().calls.reads, 3);

    items.extend([wrong_size, existing, wrong_size]);
    assert_eq!(
        fixture.catalog.missing(&items).await.unwrap().missing,
        HashSet::from([wrong_size])
    );
    let ledger = fixture.ledger();
    assert_eq!(
        ledger.calls,
        Calls {
            reads: 5,
            writes: [2, 0, 0],
            committed: 2
        }
    );
    ledger.assert_accounting([OBJECT_LIMIT, 0, 0]);
}

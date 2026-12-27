//! Keep action accounting separate from receipt publication and retirement.
use super::*;
use crate::frontend::cluster::catalog::pressure::tick;

const SIZE: u64 = 19;
const SLOTS: u64 = 8192;
const BASE_ACTIONS: u64 = ACTION_LIMIT - 1;
// Charge two bytes for each unrelated action represented by the fixture.
const BASE_BYTES: u64 = 2 * BASE_ACTIONS;
const THIRD: Blob = ([4; 32], 600);
const FOURTH: Blob = ([5; 32], 700);

fn slot(lane: usize) -> Vec<u8> {
    format!("/forge/v1/slots/{lane}").into_bytes()
}

fn seal_pair(key: &[u8], first: u64, second: u64) -> Vec<u8> {
    record::seal(key, &[first.to_be_bytes(), second.to_be_bytes()].concat())
}

async fn striped_fixture() -> Fixture {
    let mut listeners = Vec::new();
    for _ in VOTERS {
        listeners.push(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
    }
    let catalog = Catalog::new(&Config {
        cluster_id: CLUSTER,
        member_ids: VOTERS,
        endpoints: std::array::from_fn(|i| listeners[i].local_addr().unwrap().port()),
        groups: vec![[1, 2, 3]],
        two_copy: false,
        striped: true,
        members: Members {
            large: false,
            ids: vec![[1; 32], [2; 32], [3; 32]],
            generation: 1,
            added: vec![],
        },
    })
    .unwrap();
    let mut ledger = Ledger::new(&catalog.config, [0; 3]);
    ledger.rows.clear();
    ledger.revision = 0;
    ledger.write(
        [
            put(CONFIG, catalog.config.clone()),
            put(USAGE_KEY, seal_pair(USAGE_KEY, 0, 0)),
        ]
        .into_iter()
        .chain((0..8).map(|lane| {
            let key = slot(lane);
            put(&key, seal_pair(&key, 0, SLOTS))
        })),
    );
    // Action pressure builds after bootstrap. Unchanged rows at creation
    // must still have the initial value, just as with real voters.
    ledger.write([put(
        USAGE_KEY,
        seal_pair(USAGE_KEY, BASE_ACTIONS, BASE_BYTES),
    )]);
    let ledger = Arc::new(Mutex::new(ledger));
    let mut peers = JoinSet::new();
    for (index, listener) in listeners.into_iter().enumerate() {
        let peer = Peer {
            index,
            ledger: ledger.clone(),
        };
        peers.spawn(async move {
            Server::builder()
                .add_service(peer)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
        });
    }
    Fixture {
        catalog,
        ledger,
        _peers: peers,
    }
}

fn receipt_rows(ledger: &Ledger) -> BTreeMap<Vec<u8>, Vec<u8>> {
    ledger
        .rows
        .iter()
        .filter(|(key, _)| key.starts_with(b"/forge/v1/b/") || key.starts_with(b"/forge/v1/slots/"))
        .map(|(key, row)| (key.clone(), row.encode_to_vec()))
        .collect()
}

fn action_usage(ledger: &Ledger, count: u64, bytes: u64) {
    let row = &ledger.rows[USAGE_KEY];
    assert_eq!(row.created, 1);
    assert_eq!(
        record::open(USAGE_KEY, &row.value).unwrap(),
        [count.to_be_bytes(), bytes.to_be_bytes()]
            .concat()
            .as_slice()
    );
}

fn concurrent_receipt(fixture: &Fixture, blob: Blob, lane: usize) {
    let key = object(blob);
    let counter = slot(lane);
    fixture.fault(Fault::Concurrent(vec![
        put(&key, record::seal(&key, &fixture.catalog.fingerprint)),
        put(&counter, seal_pair(&counter, 1, SLOTS)),
    ]));
}

fn check_receipt(ledger: &Ledger, blob: Blob, lane: usize, revision: i64) {
    let key = object(blob);
    let receipt = &ledger.rows[&key];
    let counter = &ledger.rows[&slot(lane)];
    assert_eq!(
        (receipt.created, receipt.revision, receipt.version),
        (revision, revision, 1)
    );
    assert_eq!(
        (counter.created, counter.revision, counter.version),
        (1, revision, 2)
    );
    assert_eq!(
        record::open(&key, &receipt.value).unwrap(),
        ledger.fingerprint
    );
    assert_eq!(counter.value, seal_pair(&slot(lane), 1, SLOTS));
}

#[tokio::test]
async fn striped_action_lifecycle_does_not_fence_or_recharge_receipts() {
    let fixture = striped_fixture().await;
    let catalog = &fixture.catalog;
    let key = record::action_key(ACTION, SIZE);
    let encode = |exit_code| {
        crate::api::ActionResult {
            exit_code,
            ..Default::default()
        }
        .encode_to_vec()
    };
    let old = encode(7);
    let new = encode(16_384);
    assert!(new.len() > old.len());

    catalog.publish(&[FIRST]).await.unwrap();
    let seeded = receipt_rows(&fixture.ledger());
    catalog.put_action(ACTION, SIZE, &old).await.unwrap();
    let (old_revision, old_writes) = {
        let ledger = fixture.ledger();
        assert_eq!(receipt_rows(&ledger), seeded);
        action_usage(&ledger, ACTION_LIMIT, BASE_BYTES + old.len() as u64);
        (
            ledger.rows[&key].revision,
            ledger.calls.writes.iter().sum::<usize>(),
        )
    };

    // A later receipt commits at the action replacement's compare boundary.
    // The unrelated stripe's change must not require a second proposal.
    concurrent_receipt(&fixture, SECOND, 2);
    catalog.put_action(ACTION, SIZE, &new).await.unwrap();
    let (replacement, receipts, writes) = {
        let ledger = fixture.ledger();
        let mut untouched = receipt_rows(&ledger);
        untouched.remove(&object(SECOND));
        untouched.insert(slot(2), seeded[&slot(2)].clone());
        assert_eq!(untouched, seeded);
        check_receipt(&ledger, SECOND, 2, old_revision + 1);
        let action = &ledger.rows[&key];
        assert_eq!(
            (action.created, action.revision, action.version),
            (old_revision, old_revision + 2, 2)
        );
        assert_eq!(ledger.rows[USAGE_KEY].revision, action.revision);
        action_usage(&ledger, ACTION_LIMIT, BASE_BYTES + new.len() as u64);
        let writes = ledger.calls.writes.iter().sum::<usize>();
        assert_eq!(writes, old_writes + 1);
        (action.revision, receipt_rows(&ledger), writes)
    };
    assert_eq!(catalog.action(ACTION, SIZE).await.unwrap(), new);

    // The current operator policy allows automatic pressure retirement only
    // for shared large catalogs. A striped standard catalog must refuse even
    // when action usage reaches the high-water mark.
    let mut cursor = None;
    let error = tick(catalog, "once", 1, 1, false, &mut cursor)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("shared large catalog"), "{error}");
    assert!(cursor.is_none());
    assert_eq!(
        catalog
            .retire_action_at(ACTION, SIZE, old_revision)
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    {
        let ledger = fixture.ledger();
        assert_eq!(ledger.revision, replacement);
        assert_eq!(ledger.calls.writes.iter().sum::<usize>(), writes);
        assert_eq!(receipt_rows(&ledger), receipts);
    }

    catalog
        .retire_action_at(ACTION, SIZE, replacement)
        .await
        .unwrap();
    let retired_usage = {
        let ledger = fixture.ledger();
        assert!(!ledger.rows.contains_key(&key));
        assert_eq!(ledger.calls.writes.iter().sum::<usize>(), writes + 1);
        assert_eq!(receipt_rows(&ledger), receipts);
        action_usage(&ledger, BASE_ACTIONS, BASE_BYTES);
        assert_eq!(ledger.rows[USAGE_KEY].revision, replacement + 1);
        ledger.rows[USAGE_KEY].encode_to_vec()
    };

    // Both receipt publications are later than USAGE. Each must compare and
    // charge its own slot without rewriting action accounting or old receipts.
    concurrent_receipt(&fixture, FOURTH, 5);
    catalog.publish(&[THIRD]).await.unwrap();
    catalog
        .require(&[FIRST, SECOND, THIRD, FOURTH])
        .await
        .unwrap();
    let ledger = fixture.ledger();
    assert_eq!(ledger.calls.writes.iter().sum::<usize>(), writes + 2);
    assert_eq!(ledger.rows[USAGE_KEY].encode_to_vec(), retired_usage);
    check_receipt(&ledger, FOURTH, 5, replacement + 2);
    check_receipt(&ledger, THIRD, 4, replacement + 3);
    let mut unchanged = receipt_rows(&ledger);
    for (blob, lane) in [(THIRD, 4), (FOURTH, 5)] {
        unchanged.remove(&object(blob));
        unchanged.insert(slot(lane), receipts[&slot(lane)].clone());
    }
    assert_eq!(unchanged, receipts);
}

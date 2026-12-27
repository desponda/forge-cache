//! Exercise queued degraded publication against striped accounting using the
//! real catalog client and the parent fixture's pinned voters.
use super::*;
use crate::incoming::member_header;

const ORIGIN: i64 = 1;
const LANE_LIMIT: u64 = 8192;
const PRIOR: Blob = ([1; 32], 4096);
const GROUP: [Blob; 2] = [([2; 32], 4096), ([5; 32], 4096)];

fn slot(lane: usize) -> Vec<u8> {
    format!("/forge/v1/slots/{lane}").into_bytes()
}

fn ticket((key, size): Blob) -> Vec<u8> {
    [FIXTURE_DEBT_PREFIX, &key, &size.to_be_bytes()].concat()
}

fn slot_value(key: &[u8], used: u64) -> Vec<u8> {
    let payload = [used.to_be_bytes(), LANE_LIMIT.to_be_bytes()].concat();
    record::seal(key, &payload)
}

async fn fixture() -> Fixture {
    fixture_on([1, 2, 3]).await
}

pub(super) async fn fixture_on(ports: [u16; 3]) -> Fixture {
    let mut listeners = Vec::new();
    for _ in VOTERS {
        listeners.push(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
    }
    let catalog = Catalog::new(&Config {
        cluster_id: CLUSTER,
        member_ids: VOTERS,
        endpoints: std::array::from_fn(|i| listeners[i].local_addr().unwrap().port()),
        groups: vec![ports],
        two_copy: true,
        striped: true,
        members: Members {
            large: false,
            ids: vec![[1; 32], [2; 32], [3; 32]],
            generation: 1,
            added: vec![],
        },
    })
    .unwrap();
    // Seed the rows at one origin, using the wire layout rather than the
    // implementation's ledger serializers or mutation builder.
    let mut ledger = Ledger::bootstrap(&catalog.config, [0; 3], true);
    ledger.rows.clear();
    ledger.revision = 0;
    ledger.write(
        [
            put(CONFIG, catalog.config.clone()),
            put(USAGE_KEY, record::seal(USAGE_KEY, &[0; 16])),
            put(
                FIXTURE_DEBT_KEY,
                record::seal(FIXTURE_DEBT_KEY, &0u64.to_be_bytes()),
            ),
        ]
        .into_iter()
        .chain((0..8).map(|lane| {
            let key = slot(lane);
            put(&key, slot_value(&key, 0))
        })),
    );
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

fn assert_slots(ledger: &Ledger, prior_cut: i64, group_cut: Option<i64>) {
    for lane in 0..8 {
        let key = slot(lane);
        let row = &ledger.rows[&key];
        let revision = match lane {
            1 => prior_cut,
            2 | 5 => group_cut.unwrap_or(ORIGIN),
            _ => ORIGIN,
        };
        let used = u64::from(revision != ORIGIN);
        assert_eq!(row.value, slot_value(&key, used), "lane {lane}");
        assert_eq!(
            (row.created, row.revision),
            (ORIGIN, revision),
            "lane {lane}"
        );
    }
}

fn assert_debt(ledger: &Ledger, count: u64) {
    let row = &ledger.rows[FIXTURE_DEBT_KEY];
    assert_eq!(row.created, ORIGIN);
    assert_eq!(
        record::open(FIXTURE_DEBT_KEY, &row.value).unwrap(),
        count.to_be_bytes()
    );
    let actual: BTreeSet<_> = ledger
        .rows
        .keys()
        .filter(|key| queue_key(key))
        .cloned()
        .collect();
    let expected = if count == 0 {
        BTreeSet::new()
    } else {
        GROUP.into_iter().map(ticket).collect()
    };
    assert_eq!(actual, expected);
}

async fn publish_degraded_pair(catalog: &Catalog) {
    let pins = [1, 2, 3].map(|id| member_header(&[id; 32]));
    let _turn = catalog.batch_publication_turn().await.unwrap();
    let results = catalog
        .publish_degraded_group(&pins, ORIGIN, &GROUP)
        .await
        .expect("striped action usage can stay at origin while receipts advance");
    assert_eq!(results.len(), GROUP.len());
    for result in results {
        result.unwrap();
    }
}

#[tokio::test]
async fn striped_origin_requires_empty_usage_and_unmoved_capacity() {
    // Keep the encoding and total quota valid. No owner can have published
    // a receipt or transferred a slot at the bootstrap revision itself.
    let account = [1u64.to_be_bytes(), 8u64.to_be_bytes()].concat();
    let changed_limit = |lane, limit: u64| {
        let key = slot(lane);
        let value = record::seal(&key, &[0u64.to_be_bytes(), limit.to_be_bytes()].concat());
        (key, value)
    };
    for edits in [
        vec![(slot(3), slot_value(&slot(3), 1))],
        vec![
            changed_limit(0, LANE_LIMIT - 1),
            changed_limit(2, LANE_LIMIT + 1),
        ],
        vec![(USAGE_KEY.to_vec(), record::seal(USAGE_KEY, &account))],
    ] {
        let fixture = fixture().await;
        for (key, value) in edits {
            fixture.ledger().rows.get_mut(&key).unwrap().value = value;
        }
        assert_eq!(
            fixture.catalog.ready().await.unwrap_err().code(),
            tonic::Code::DataLoss
        );
        assert_eq!(fixture.ledger().calls.committed, 0);
    }
}

#[tokio::test]
async fn striped_queue_admits_and_renews_group_with_action_usage_at_origin() {
    let fixture = fixture().await;
    let catalog = &fixture.catalog;
    catalog.ready().await.unwrap();
    let usage = fixture.ledger().rows[USAGE_KEY].encode_to_vec();
    catalog.publish(&[PRIOR]).await.unwrap();
    let (prior_cut, prior_receipt) = {
        let ledger = fixture.ledger();
        let row = &ledger.rows[&object(PRIOR)];
        assert!(row.created > ORIGIN);
        assert_eq!(ledger.rows[USAGE_KEY].encode_to_vec(), usage);
        assert_slots(&ledger, row.created, None);
        assert_debt(&ledger, 0);
        (row.created, row.encode_to_vec())
    };

    publish_degraded_pair(catalog).await;
    let (first_cut, receipts) = {
        let ledger = fixture.ledger();
        let cut = ledger.revision;
        assert_eq!(ledger.calls.committed, 2);
        assert_eq!(ledger.rows[USAGE_KEY].encode_to_vec(), usage);
        assert_eq!(ledger.rows[FIXTURE_DEBT_KEY].revision, cut);
        assert_slots(&ledger, prior_cut, Some(cut));
        assert_debt(&ledger, 2);
        let receipts = GROUP.map(|blob| {
            let receipt = &ledger.rows[&object(blob)];
            let obligation = &ledger.rows[&ticket(blob)];
            for row in [receipt, obligation] {
                assert_eq!(
                    (row.created, row.revision, row.version, row.lease),
                    (cut, cut, 1, 0)
                );
                assert_eq!(
                    record::open(&row.key, &row.value).unwrap(),
                    ledger.fingerprint
                );
            }
            receipt.encode_to_vec()
        });
        (cut, receipts)
    };

    publish_degraded_pair(catalog).await;
    {
        let ledger = fixture.ledger();
        let renewed = ledger.revision;
        assert!(renewed > first_cut);
        assert_eq!(ledger.calls.committed, 3);
        assert_eq!(ledger.calls.writes.iter().sum::<usize>(), 3);
        assert_eq!(ledger.rows[USAGE_KEY].encode_to_vec(), usage);
        assert_eq!(ledger.rows[&object(PRIOR)].encode_to_vec(), prior_receipt);
        assert_eq!(ledger.rows[CONFIG].revision, ORIGIN);
        assert_slots(&ledger, prior_cut, Some(renewed));
        assert_debt(&ledger, 2);
        for (blob, receipt) in GROUP.into_iter().zip(receipts) {
            let row = &ledger.rows[&ticket(blob)];
            assert_eq!(
                (row.created, row.revision, row.version, row.lease),
                (first_cut, renewed, 2, 0)
            );
            assert_eq!(
                record::open(&row.key, &row.value).unwrap(),
                ledger.fingerprint
            );
            assert_eq!(ledger.rows[&object(blob)].encode_to_vec(), receipt);
        }
    }
    let (snapshot, repairs) = catalog.repair_snapshot().await.unwrap();
    assert_eq!(snapshot.revision, ORIGIN);
    assert_eq!((snapshot.usage.blobs, repairs), (3, 2));
}

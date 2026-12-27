//! Put both singleton proposals at the compare boundary before either can
//! commit. The real client still decodes all replies from three pinned voters.
mod borrow;

use super::*;
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::{sync::Barrier, time::timeout};

const SLOTS: u64 = 8192;
const SLOT_LANES: usize = 8;

fn slot_key(lane: usize) -> Vec<u8> {
    format!("/forge/v1/slots/{lane}").into_bytes()
}

fn slot_value(lane: usize, used: u64) -> Vec<u8> {
    let mut raw = [0; 16];
    raw[..8].copy_from_slice(&used.to_be_bytes());
    raw[8..].copy_from_slice(&SLOTS.to_be_bytes());
    record::seal(&slot_key(lane), &raw)
}

struct Race {
    ledger: Arc<Mutex<Ledger>>,
    ready: Barrier,
    offers: AtomicUsize,
}

#[derive(Clone)]
struct Voter {
    index: usize,
    race: Arc<Race>,
}

impl NamedService for Voter {
    const NAME: &'static str = "etcdserverpb.KV";
}

fn point_keys(ops: &[Op]) -> BTreeSet<&[u8]> {
    let keys: BTreeSet<_> = ops
        .iter()
        .map(|op| {
            let Some(RequestOp::Get(read)) = &op.op else {
                panic!("expected exact striped snapshot reads");
            };
            assert!(read.end.is_empty());
            assert_eq!((read.limit, read.revision, read.order), (0, 0, 0));
            read.key.as_slice()
        })
        .collect();
    assert_eq!(keys.len(), ops.len());
    keys
}

fn assert_snapshot(keys: &BTreeSet<&[u8]>) {
    assert!(keys.contains(USAGE_KEY));
    for lane in 0..SLOT_LANES {
        assert!(keys.contains(slot_key(lane).as_slice()));
    }
    // One receipt, USAGE, all eight slot rows and an optional cold CONFIG.
    assert_eq!(keys.len(), 10 + usize::from(keys.contains(CONFIG)));
    assert_eq!(
        keys.iter()
            .filter(|key| key.starts_with(b"/forge/v1/b/"))
            .count(),
        1
    );
}

fn assert_proposal(txn: &Txn, ledger: &Ledger) {
    let puts: Vec<_> = txn
        .ops
        .iter()
        .map(|op| {
            let Some(RequestOp::Put(put)) = &op.op else {
                panic!("expected striped receipt and slot puts");
            };
            put
        })
        .collect();
    assert_eq!(
        puts.len(),
        2,
        "singleton publication must put only its receipt and slot"
    );
    let receipt = puts
        .iter()
        .find(|put| put.key.starts_with(b"/forge/v1/b/"))
        .unwrap();
    let suffix = receipt.key.strip_prefix(b"/forge/v1/b/").unwrap();
    assert_eq!(suffix.len(), 40);
    let lane = usize::from(suffix[0] % 8);
    let slot = slot_key(lane);
    let slot_put = puts.iter().find(|put| put.key == slot).unwrap();
    assert_eq!(slot_put.value, slot_value(lane, 1));
    assert_eq!(
        receipt.value,
        record::seal(&receipt.key, &ledger.fingerprint)
    );

    let compares: Vec<_> = txn
        .conditions
        .iter()
        .map(|row| Predicate::decode(row.encode_to_vec().as_slice()).unwrap())
        .collect();
    assert_eq!(
        compares.len(),
        4,
        "no global usage or unrelated lane compare"
    );
    for (key, target) in [
        (CONFIG, 3),
        (CONFIG, 2),
        (slot.as_slice(), 2),
        (receipt.key.as_slice(), 0),
    ] {
        let compare = compares
            .iter()
            .find(|c| c.key == key && c.target == target)
            .unwrap();
        assert_eq!(compare.comparison, 0);
        assert!(
            compare.matches(ledger.rows.get(key)),
            "incorrect initial compare operand"
        );
        if target == 0 {
            assert_eq!(compare.version, Some(0));
        }
    }
    if !txn.failure.is_empty() {
        let keys = point_keys(&txn.failure);
        assert_snapshot(&keys);
        assert!(keys.contains(CONFIG) && keys.contains(receipt.key.as_slice()));
    }
}

impl UnaryService<Txn> for Voter {
    type Response = TxnReply;
    type Future = BoxFuture<Response<TxnReply>, Status>;

    fn call(&mut self, request: Request<Txn>) -> Self::Future {
        let race = self.race.clone();
        let index = self.index;
        Box::pin(async move {
            let mut txn = request.into_inner();
            let publishing = txn
                .ops
                .iter()
                .any(|op| matches!(op.op, Some(RequestOp::Put(_))));
            if publishing {
                assert!(
                    race.offers.fetch_add(1, Ordering::Relaxed) < 2,
                    "unexpected retry write"
                );
                assert_proposal(&txn, &race.ledger.lock().unwrap());
                race.ready.wait().await;
            } else {
                assert_snapshot(&point_keys(&txn.ops));
            }
            let mut ledger = race.ledger.lock().unwrap();
            // The shared fake assumes legacy failure-branch rows. Validate
            // the striped list above and read it in order under the same
            // lock as the compare. The fake still applies the original
            // compares and success operations.
            let failure = std::mem::take(&mut txn.failure);
            let mut reply = ledger.transact(index, txn)?;
            if !reply.applied {
                reply.responses = failure
                    .into_iter()
                    .map(|op| {
                        let Some(RequestOp::Get(read)) = op.op else {
                            unreachable!()
                        };
                        ledger.point_read(&read.key)
                    })
                    .collect();
            }
            Ok(Response::new(reply))
        })
    }
}

impl Service<http::Request<Body>> for Voter {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let voter = self.clone();
        Box::pin(async move {
            assert_eq!(request.uri().path(), "/etcdserverpb.KV/Txn");
            let mut grpc = Grpc::new(ProstCodec::default()).max_decoding_message_size(128 << 10);
            Ok(grpc.unary(voter, request).await)
        })
    }
}

async fn race(right: Blob, committed: usize) {
    let mut listeners = Vec::new();
    for _ in 0..3 {
        listeners.push(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
    }
    let base = Config {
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
    };
    let left_router = Catalog::new(&base).unwrap();
    let right_router = Catalog::new(&base).unwrap();
    let mut ledger = Ledger::new(&left_router.config, [0; 3]);
    // Seed the new wire contract directly in one revision. The legacy
    // bootstrap helper doesn't know about action-only usage or the slots.
    ledger.rows.clear();
    ledger.revision = 0;
    let usage = record::seal(USAGE_KEY, &[0; 16]);
    ledger.write(
        [
            put(CONFIG, left_router.config.clone()),
            put(USAGE_KEY, usage.clone()),
        ]
        .into_iter()
        .chain((0..SLOT_LANES).map(|lane| put(&slot_key(lane), slot_value(lane, 0)))),
    );
    let race = Arc::new(Race {
        ledger: Arc::new(Mutex::new(ledger)),
        ready: Barrier::new(2),
        offers: AtomicUsize::new(0),
    });
    let mut peers = JoinSet::new();
    for (index, listener) in listeners.into_iter().enumerate() {
        let voter = Voter {
            index,
            race: race.clone(),
        };
        peers.spawn(async move {
            Server::builder()
                .add_service(voter)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
        });
    }

    let (left, right_result) = timeout(Duration::from_secs(10), async {
        let keys = [right];
        tokio::join!(left_router.publish(&[FIRST]), right_router.publish(&keys))
    })
    .await
    .expect("both proposals must reach the compare barrier and finish");
    left.unwrap();
    right_result.unwrap();

    let ledger = race.ledger.lock().unwrap();
    assert_eq!(race.offers.load(Ordering::Relaxed), 2);
    assert_eq!(ledger.calls.committed, committed);
    assert_eq!(ledger.calls.writes.iter().sum::<usize>(), 2);
    assert_eq!(ledger.revision, 1 + committed as i64);
    assert_eq!(ledger.rows.len(), 2 + SLOT_LANES + committed);
    assert_eq!(ledger.rows[USAGE_KEY].value, usage);
    assert_eq!(ledger.rows[USAGE_KEY].revision, 1);
    assert_eq!(ledger.rows[CONFIG].revision, 1);
    for lane in 0..SLOT_LANES {
        let row = &ledger.rows[&slot_key(lane)];
        let blob = match lane {
            1 => Some(FIRST),
            2 if right == SECOND => Some(SECOND),
            _ => None,
        };
        assert_eq!(row.value, slot_value(lane, u64::from(blob.is_some())));
        if let Some(blob) = blob {
            let receipt = &ledger.rows[&object(blob)];
            assert_eq!(row.version, 2);
            assert_eq!(
                (receipt.created, receipt.revision, receipt.version),
                (row.revision, row.revision, 1)
            );
        } else {
            assert_eq!((row.revision, row.version), (1, 1));
        }
    }
}

#[tokio::test]
async fn disjoint_striped_singletons_commit_without_global_compare_conflicts() {
    race(SECOND, 2).await;
}

#[tokio::test]
async fn simultaneous_striped_duplicate_publishes_one_receipt_and_charges_once() {
    race(FIRST, 1).await;
}

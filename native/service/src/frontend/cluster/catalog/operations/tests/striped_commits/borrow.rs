//! Make a real competing publication consume the final donor after the grouped
//! proposal has read its cut, but before the fake voter evaluates its compares.
use super::*;
use tokio::sync::Notify;

fn blob(lane: u8, index: u8) -> Blob {
    let mut digest = [0; 32];
    digest[0] = lane;
    digest[31] = index;
    (digest, 400)
}

fn borrower() -> Vec<Blob> {
    (0..50).map(|index| blob(3, index)).collect()
}

fn batches() -> [Vec<Blob>; 3] {
    [
        (0..50)
            .map(|index| blob(1, index))
            .chain([blob(2, 0)])
            .collect(),
        (1..4).map(|index| blob(2, index)).collect(),
        vec![blob(2, 1)],
    ]
}

fn seeded_used(lane: usize) -> u64 {
    match lane {
        2 => SLOTS - 4,
        7 => SLOTS - 50,
        _ => SLOTS,
    }
}

fn balance(lane: usize, used: u64, limit: u64) -> Vec<u8> {
    let mut raw = [0; 16];
    raw[..8].copy_from_slice(&used.to_be_bytes());
    raw[8..].copy_from_slice(&limit.to_be_bytes());
    record::seal(&slot_key(lane), &raw)
}

#[derive(Default)]
struct Gate {
    proposed: Notify,
    borrowed: Notify,
}

#[derive(Clone)]
struct BorrowVoter {
    index: usize,
    ledger: Arc<Mutex<Ledger>>,
    gate: Arc<Gate>,
}

impl NamedService for BorrowVoter {
    const NAME: &'static str = "etcdserverpb.KV";
}

fn assert_mutation(txn: &Txn, ledger: &Ledger, receipts: &[Blob], changed: &[(usize, u64, u64)]) {
    let mut keys: BTreeMap<_, _> = receipts
        .iter()
        .map(|&item| {
            let key = object(item);
            let value = record::seal(&key, &ledger.fingerprint);
            (key, value)
        })
        .collect();
    for &(lane, used, limit) in changed {
        keys.insert(slot_key(lane), balance(lane, used, limit));
    }
    assert_eq!(txn.ops.len(), keys.len());
    for op in &txn.ops {
        let Some(RequestOp::Put(put)) = &op.op else {
            panic!("expected puts only")
        };
        assert_eq!(keys.remove(&put.key).as_ref(), Some(&put.value));
    }
    assert!(keys.is_empty());
    let mut predicates: BTreeSet<_> = receipts.iter().map(|&item| (object(item), 0)).collect();
    predicates.extend(changed.iter().map(|&(lane, _, _)| (slot_key(lane), 2)));
    predicates.extend([(CONFIG.to_vec(), 2), (CONFIG.to_vec(), 3)]);
    assert_eq!(txn.conditions.len(), predicates.len());
    for compare in &txn.conditions {
        let compare = Predicate::decode(compare.encode_to_vec().as_slice()).unwrap();
        assert_eq!(compare.comparison, 0);
        assert!(compare.matches(ledger.rows.get(&compare.key)));
        assert!(predicates.remove(&(compare.key, compare.target)));
    }
    assert!(predicates.is_empty());
}

impl UnaryService<Txn> for BorrowVoter {
    type Response = TxnReply;
    type Future = BoxFuture<Response<TxnReply>, Status>;

    fn call(&mut self, request: Request<Txn>) -> Self::Future {
        let mut txn = request.into_inner();
        let voter = self.clone();
        Box::pin(async move {
            let receipts = txn.ops.iter().filter(|op| {
                matches!(&op.op, Some(RequestOp::Put(put)) if put.key.starts_with(b"/forge/v1/b/"))
            }).count();
            match receipts {
                54 => {
                    let group = batches();
                    let all: Vec<_> = group[..2].iter().flatten().copied().collect();
                    assert_mutation(
                        &txn,
                        &voter.ledger.lock().unwrap(),
                        &all,
                        &[
                            (1, SLOTS + 50, SLOTS + 50),
                            (2, SLOTS, SLOTS),
                            (7, SLOTS - 50, SLOTS - 50),
                        ],
                    );
                    voter.gate.proposed.notify_one();
                    voter.gate.borrowed.notified().await;
                }
                50 => assert_mutation(
                    &txn,
                    &voter.ledger.lock().unwrap(),
                    &borrower(),
                    &[(3, SLOTS + 50, SLOTS + 50), (7, SLOTS - 50, SLOTS - 50)],
                ),
                3 => assert_mutation(
                    &txn,
                    &voter.ledger.lock().unwrap(),
                    &batches()[1],
                    &[(2, SLOTS - 1, SLOTS)],
                ),
                0 => {
                    point_keys(&txn.ops);
                }
                _ => panic!("unexpected receipt count in grouped publication: {receipts}"),
            }

            // Apply the actual predicates and writes in the common fake.
            // For striped failure reads, use its point-read helper under
            // the very same lock because the common validator is legacy-only.
            let failure = std::mem::take(&mut txn.failure);
            if !failure.is_empty() {
                let keys = point_keys(&failure);
                assert_eq!(keys.len(), 64);
                assert!(keys.contains(CONFIG) && keys.contains(USAGE_KEY));
                for lane in 0..SLOT_LANES {
                    assert!(keys.contains(slot_key(lane).as_slice()));
                }
                for &item in batches()[..2].iter().flatten() {
                    assert!(keys.contains(object(item).as_slice()));
                }
            }
            let mut ledger = voter.ledger.lock().unwrap();
            let mut reply = ledger.transact(voter.index, txn)?;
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
            assert_eq!(reply.applied, receipts != 54);
            Ok(Response::new(reply))
        })
    }
}

impl Service<http::Request<Body>> for BorrowVoter {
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

#[tokio::test]
async fn final_donor_lost_after_group_planning_only_refuses_the_unfunded_batch() {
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
    let group = Catalog::new(&base).unwrap();
    let competing = Catalog::new(&base).unwrap();
    let mut ledger = Ledger::new(&group.config, [0; 3]);
    ledger.rows.clear();
    ledger.revision = 0;
    let usage = record::seal(USAGE_KEY, &[0; 16]);
    // The counters model unrelated receipts without materializing 65K rows.
    ledger.write(
        [
            put(CONFIG, group.config.clone()),
            put(USAGE_KEY, usage.clone()),
        ]
        .into_iter()
        .chain(
            (0..SLOT_LANES)
                .map(|lane| put(&slot_key(lane), balance(lane, seeded_used(lane), SLOTS))),
        ),
    );
    let ledger = Arc::new(Mutex::new(ledger));
    let gate = Arc::new(Gate::default());
    let mut peers = JoinSet::new();
    for (index, listener) in listeners.into_iter().enumerate() {
        let voter = BorrowVoter {
            index,
            ledger: ledger.clone(),
            gate: gate.clone(),
        };
        peers.spawn(async move {
            Server::builder()
                .add_service(voter)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
        });
    }

    let staged = batches();
    let competing_keys = borrower();
    let (outcomes, ()) = timeout(Duration::from_secs(10), async {
        tokio::join!(group.publish_group(1, &staged), async {
            gate.proposed.notified().await;
            competing.publish(&competing_keys).await.unwrap();
            gate.borrowed.notify_one();
        })
    })
    .await
    .expect("group compare and competing borrower must finish");
    let outcomes = outcomes.unwrap();
    let [Err(rejected), Ok(true), Ok(true)] = outcomes.as_slice() else {
        panic!("the retry must refuse only the first batch: {outcomes:?}");
    };
    assert_eq!(rejected.code(), Code::ResourceExhausted);

    let ledger = ledger.lock().unwrap();
    assert_eq!(ledger.calls.committed, 2);
    assert_eq!(ledger.calls.writes.iter().sum::<usize>(), 3);
    assert_eq!(ledger.rows.len(), 2 + SLOT_LANES + 53);
    assert_eq!(
        (
            ledger.rows[USAGE_KEY].revision,
            &ledger.rows[USAGE_KEY].value
        ),
        (1, &usage)
    );
    assert_eq!(ledger.rows[CONFIG].revision, 1);
    for &item in &staged[0] {
        assert!(!ledger.rows.contains_key(&object(item)));
    }
    for (items, lane) in [(&competing_keys, 3), (&staged[1], 2), (&staged[2], 2)] {
        for &item in items {
            let row = &ledger.rows[&object(item)];
            assert_eq!(row.version, 1);
            assert_eq!(row.revision, ledger.rows[&slot_key(lane)].revision);
        }
    }
    let mut total_used = 0;
    let mut total_limit = 0;
    for lane in 0..SLOT_LANES {
        let row = &ledger.rows[&slot_key(lane)];
        let (used, limit, revision) = match lane {
            2 => (SLOTS - 1, SLOTS, 3),
            3 => (SLOTS + 50, SLOTS + 50, 2),
            7 => (SLOTS - 50, SLOTS - 50, 2),
            _ => (seeded_used(lane), SLOTS, 1),
        };
        assert_eq!(
            (row.revision, &row.value),
            (revision, &balance(lane, used, limit))
        );
        total_used += used;
        total_limit += limit;
    }
    assert_eq!((total_used, total_limit), (65_535, 65_536));
}

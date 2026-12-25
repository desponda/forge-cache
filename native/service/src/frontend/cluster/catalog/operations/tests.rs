//! Transaction tests using a small KV ledger behind the real pinned client.
//! The fake binds only ephemeral loopback ports. It evaluates compares before
//! applying a transaction at one revision and tracks every attempted mutation.

use super::*;
use crate::frontend::cluster::{
    catalog::{
        config::Config,
        wire::{Header, Put, Read, Reply, RequestOp, ResponseOp, TxnReply, Written},
    },
    members::Members,
};
use prost::Message;
use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    future::{Ready, ready},
    net::Ipv4Addr,
    sync::{Arc, Mutex, MutexGuard},
    task::{Context, Poll},
};
use tokio::{net::TcpListener, task::JoinSet};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Request, Response,
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::{Grpc, NamedService, UnaryService},
    transport::Server,
};
use tonic_prost::ProstCodec;

const VOTERS: [u64; 3] = [11, 12, 13];
const CLUSTER: u64 = 101;
const OBJECT_LIMIT: u64 = 65_536;
const ACTION_LIMIT: u64 = 16_384;
const BYTE_LIMIT: u64 = 64 << 20;

// Decode the compare fields independently of the client constructors. An
// optional scalar distinguishes an omitted operand from a predicate on zero.
#[derive(Clone, Message)]
struct Predicate {
    #[prost(int32, tag = "1")]
    comparison: i32,
    #[prost(int32, tag = "2")]
    target: i32,
    #[prost(bytes = "vec", tag = "3")]
    key: Vec<u8>,
    #[prost(int64, optional, tag = "4")]
    version: Option<i64>,
    #[prost(int64, optional, tag = "6")]
    modified: Option<i64>,
    #[prost(bytes = "vec", optional, tag = "7")]
    value: Option<Vec<u8>>,
}

impl Predicate {
    fn matches(&self, row: Option<&Entry>) -> bool {
        assert_eq!(self.comparison, 0, "only equality is supported");
        match (self.target, self.version, self.modified, &self.value) {
            (0, Some(version), None, None) => row.map_or(0, |row| row.version) == version,
            (2, None, Some(revision), None) => row.map_or(0, |row| row.revision) == revision,
            (3, None, None, Some(value)) => row.is_some_and(|row| row.value == *value),
            _ => panic!("unexpected compare target or operand: {self:?}"),
        }
    }
}

#[derive(Default)]
enum Fault {
    #[default]
    None,
    Concurrent(Vec<Put>),
    BumpUsage,
    LoseReads,
    LoseReply,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Calls {
    reads: usize,
    writes: [usize; 3],
    committed: usize,
}

struct Ledger {
    rows: BTreeMap<Vec<u8>, Entry>,
    revision: i64,
    baseline: [u64; 3],
    fault: Fault,
    calls: Calls,
}

fn put(key: &[u8], value: Vec<u8>) -> Put {
    Put {
        key: key.to_vec(),
        value,
    }
}

fn usage([blobs, actions, action_bytes]: [u64; 3]) -> Vec<u8> {
    Usage {
        blobs,
        actions,
        action_bytes,
    }
    .encode()
}

impl Ledger {
    fn new(config: &[u8], baseline: [u64; 3]) -> Self {
        let mut ledger = Self {
            rows: BTreeMap::new(),
            revision: 0,
            baseline,
            fault: Fault::None,
            calls: Calls::default(),
        };
        ledger.write([
            put(CONFIG, config.to_vec()),
            put(USAGE_KEY, usage(baseline)),
        ]);
        ledger
    }

    fn write(&mut self, puts: impl IntoIterator<Item = Put>) {
        self.revision += 1;
        let mut keys = BTreeSet::new();
        for Put { key, value } in puts {
            assert!(
                keys.insert(key.clone()),
                "duplicate mutation in a single txn"
            );
            assert!(
                self.rows.len() < 16,
                "fixture ledger exceeded its row bound"
            );
            let (created, version) = self
                .rows
                .get(&key)
                .map_or((self.revision, 1), |row| (row.created, row.version + 1));
            self.rows.insert(
                key.clone(),
                Entry {
                    key,
                    created,
                    revision: self.revision,
                    version,
                    value,
                    lease: 0,
                },
            );
        }
    }

    fn transact(&mut self, index: usize, request: Txn) -> Result<TxnReply, Status> {
        let mut puts = Vec::new();
        for op in &request.ops {
            match op.op.as_ref().expect("fixture operation") {
                RequestOp::Get(_) => (),
                RequestOp::Put(put) => puts.push(put.clone()),
            }
        }
        let write = !puts.is_empty();
        assert!(
            self.calls.reads + self.calls.writes.iter().sum::<usize>() < 32,
            "unexpected transaction loop"
        );
        if write {
            self.calls.writes[index] += 1;
        } else {
            self.calls.reads += 1;
            if matches!(self.fault, Fault::LoseReads) {
                return Err(Status::unavailable("fixture read quorum unavailable"));
            }
        }
        let fault = if write {
            match std::mem::take(&mut self.fault) {
                Fault::Concurrent(replacement) => {
                    self.write(replacement);
                    Fault::None
                }
                Fault::BumpUsage => {
                    let old = self.rows[USAGE_KEY].value.clone();
                    self.write([put(USAGE_KEY, old)]);
                    self.fault = Fault::BumpUsage;
                    Fault::None
                }
                fault => fault,
            }
        } else {
            Fault::None
        };
        let applied = request.conditions.iter().all(|compare| {
            let compare = Predicate::decode(compare.encode_to_vec().as_slice()).unwrap();
            compare.matches(self.rows.get(&compare.key))
        });
        assert!(!request.conditions.is_empty(), "unfenced catalog operation");
        if applied && write {
            self.write(puts);
            self.calls.committed += 1;
            if matches!(fault, Fault::LoseReply) {
                return Err(Status::unavailable("fixture lost reply after committing"));
            }
        }
        let mut responses = Vec::new();
        if applied {
            for op in request.ops {
                let response = match op.op.unwrap() {
                    RequestOp::Get(get) => {
                        assert!(!write, "operations must use a separate snapshot");
                        let row = self.rows.get(&get.key).cloned();
                        ResponseOp::Read(Read {
                            count: i64::from(row.is_some()),
                            rows: row.into_iter().collect(),
                            more: false,
                        })
                    }
                    RequestOp::Put(_) => ResponseOp::Written(Written {}),
                };
                responses.push(Reply { op: Some(response) });
            }
        }
        Ok(TxnReply {
            header: Some(Header {
                cluster: CLUSTER,
                member: VOTERS[index],
                revision: self.revision,
                term: 1,
            }),
            applied,
            responses,
        })
    }

    // Near-limit cases represent unrelated existing rows with a scalar
    // baseline. Count every actual test row independently of Usage updates.
    fn assert_accounting(&self, expected: [u64; 3]) {
        let mut model = self.baseline;
        for (key, row) in &self.rows {
            if key.starts_with(b"/forge/v1/b/") {
                model[0] += 1;
                assert_eq!(row.version, 1, "immutable receipt was rewritten");
            } else if key.starts_with(b"/forge/v1/a/") {
                model[1] += 1;
                model[2] += (row.value.len() - 33) as u64;
            } else {
                assert!(key == CONFIG || key == USAGE_KEY, "unexpected catalog key");
            }
        }
        assert_eq!(model, expected, "independent fixture row count");
        let reported = Usage::decode(&self.rows[USAGE_KEY].value).unwrap();
        assert_eq!(
            [reported.blobs, reported.actions, reported.action_bytes],
            expected
        );
    }

    fn assert_read_only(&self) {
        assert_eq!(self.calls.writes, [0; 3], "unexpected mutation attempt");
        assert_eq!(self.calls.committed, 0);
    }
}

#[derive(Clone)]
struct Peer {
    index: usize,
    ledger: Arc<Mutex<Ledger>>,
}

impl NamedService for Peer {
    const NAME: &'static str = "etcdserverpb.KV";
}

impl UnaryService<Txn> for Peer {
    type Response = TxnReply;
    type Future = Ready<Result<Response<TxnReply>, Status>>;

    fn call(&mut self, request: Request<Txn>) -> Self::Future {
        ready(
            self.ledger
                .lock()
                .unwrap()
                .transact(self.index, request.into_inner())
                .map(Response::new),
        )
    }
}

impl Service<http::Request<Body>> for Peer {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let peer = self.clone();
        Box::pin(async move {
            assert_eq!(request.uri().path(), "/etcdserverpb.KV/Txn");
            let mut grpc = Grpc::new(ProstCodec::default()).max_decoding_message_size(128 << 10);
            Ok(grpc.unary(peer, request).await)
        })
    }
}

struct Fixture {
    catalog: Catalog,
    ledger: Arc<Mutex<Ledger>>,
    _peers: JoinSet<Result<(), tonic::transport::Error>>,
}

impl Fixture {
    async fn start(baseline: [u64; 3]) -> Self {
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
        }
        let endpoints = std::array::from_fn(|i| listeners[i].local_addr().unwrap().port());
        let catalog = Catalog::new(&Config {
            cluster_id: CLUSTER,
            member_ids: VOTERS,
            endpoints,
            groups: vec![[1, 2, 3]],
            members: Members {
                ids: vec![[1; 32], [2; 32], [3; 32]],
                generation: 1,
                added: Vec::new(),
            },
        })
        .unwrap();
        let ledger = Arc::new(Mutex::new(Ledger::new(&catalog.config, baseline)));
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
        Self {
            catalog,
            ledger,
            _peers: peers,
        }
    }

    fn ledger(&self) -> MutexGuard<'_, Ledger> {
        self.ledger.lock().unwrap()
    }

    fn fault(&self, fault: Fault) {
        self.ledger().fault = fault;
    }
}

const FIRST: Blob = ([1; 32], 400);
const SECOND: Blob = ([2; 32], 480);
const ACTION: Key = [3; 32];

fn object(blob: Blob) -> Vec<u8> {
    record::object_key(blob.0, blob.1)
}

#[tokio::test]
async fn config_change_between_snapshot_and_commit_fences_the_mutation() {
    let fixture = Fixture::start([0; 3]).await;
    fixture.fault(Fault::Concurrent(vec![put(
        CONFIG,
        b"other configuration".to_vec(),
    )]));
    let failure = fixture.catalog.publish(&[FIRST]).await.unwrap_err();
    assert_eq!(failure.code(), Code::FailedPrecondition);
    assert_eq!(
        fixture.catalog.ready().await.unwrap_err().code(),
        Code::FailedPrecondition
    );

    let ledger = fixture.ledger();
    assert_eq!(
        ledger.calls,
        Calls {
            reads: 3,
            writes: [1, 0, 0],
            committed: 0
        }
    );
    assert_eq!(ledger.rows[CONFIG].value, b"other configuration");
    assert!(!ledger.rows.contains_key(&object(FIRST)));
    ledger.assert_accounting([0; 3]);
}

#[tokio::test]
async fn reads_and_updates_refuse_missing_usage_and_wrongly_bound_receipts() {
    let fixture = Fixture::start([1, 0, 0]).await;
    fixture.ledger().rows.remove(USAGE_KEY);
    assert_eq!(
        fixture.catalog.ready().await.unwrap_err().code(),
        Code::DataLoss
    );
    assert_eq!(
        fixture.catalog.publish(&[FIRST]).await.unwrap_err().code(),
        Code::DataLoss
    );

    let key = object(FIRST);
    for sealed in [
        record::seal(&object(SECOND), &fixture.catalog.fingerprint),
        record::seal(&key, &[0; 32]),
    ] {
        fixture
            .ledger()
            .write([put(&key, sealed), put(USAGE_KEY, usage([2, 0, 0]))]);
        assert_eq!(
            fixture.catalog.require(&[FIRST]).await.unwrap_err().code(),
            Code::DataLoss
        );
        assert_eq!(
            fixture.catalog.publish(&[FIRST]).await.unwrap_err().code(),
            Code::DataLoss
        );
    }
    fixture
        .ledger()
        .write([put(&key, record::seal(&key, &fixture.catalog.fingerprint))]);
    assert_eq!(
        fixture.catalog.require(&[FIRST]).await.unwrap_err().code(),
        Code::DataLoss,
        "receipt revision is ahead of the usage record"
    );
    assert_eq!(fixture.ledger().calls.writes, [0; 3]);
}

#[tokio::test]
async fn compare_conflict_preserves_the_winner_and_replans_only_missing_objects() {
    let fixture = Fixture::start([0; 3]).await;
    let key = object(FIRST);
    fixture.fault(Fault::Concurrent(vec![
        put(&key, record::seal(&key, &fixture.catalog.fingerprint)),
        put(USAGE_KEY, usage([1, 0, 0])),
    ]));
    let empty = (Sha256::digest([]).into(), 0);
    fixture
        .catalog
        .publish(&[FIRST, FIRST, SECOND, empty])
        .await
        .unwrap();
    fixture
        .catalog
        .require(&[FIRST, SECOND, empty])
        .await
        .unwrap();
    assert_eq!(
        fixture
            .catalog
            .missing(&[(FIRST.0, FIRST.1 + 1)])
            .await
            .unwrap(),
        HashSet::from([(FIRST.0, FIRST.1 + 1)])
    );
    fixture
        .catalog
        .publish(&[FIRST, SECOND, SECOND, empty])
        .await
        .unwrap();

    let ledger = fixture.ledger();
    assert_eq!(
        ledger.calls,
        Calls {
            reads: 5,
            writes: [2, 0, 0],
            committed: 1
        }
    );
    assert!(ledger.rows[&key].revision < ledger.rows[&object(SECOND)].revision);
    assert!(!ledger.rows.contains_key(&object(empty)));
    ledger.assert_accounting([2, 0, 0]);
}

#[tokio::test]
async fn quotas_are_enforced_independently_for_objects_actions_and_bytes() {
    let objects = Fixture::start([OBJECT_LIMIT - 1, 0, 0]).await;
    objects.catalog.publish(&[FIRST, FIRST]).await.unwrap();
    assert_eq!(
        objects.catalog.publish(&[SECOND]).await.unwrap_err().code(),
        Code::ResourceExhausted
    );
    assert_eq!(objects.ledger().calls.writes, [1, 0, 0]);
    assert!(!objects.ledger().rows.contains_key(&object(SECOND)));
    objects.ledger().assert_accounting([OBJECT_LIMIT, 0, 0]);

    let actions = Fixture::start([0, ACTION_LIMIT - 1, 0]).await;
    actions.catalog.put_action(ACTION, 1, b"ab").await.unwrap();
    assert_eq!(
        actions
            .catalog
            .put_action(ACTION, 2, b"c")
            .await
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );
    // Replacement remains possible at the count ceiling.
    actions.catalog.put_action(ACTION, 1, b"abc").await.unwrap();
    assert_eq!(actions.catalog.action(ACTION, 1).await.unwrap(), b"abc");
    assert_eq!(actions.ledger().calls.writes, [2, 0, 0]);
    actions.ledger().assert_accounting([0, ACTION_LIMIT, 3]);

    let bytes = Fixture::start([0, 64, BYTE_LIMIT - 2]).await;
    bytes.catalog.put_action(ACTION, 1, b"ab").await.unwrap();
    assert_eq!(
        bytes
            .catalog
            .put_action(ACTION, 2, b"c")
            .await
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );
    assert_eq!(
        bytes
            .catalog
            .put_action(ACTION, 1, b"abc")
            .await
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );
    assert_eq!(bytes.catalog.action(ACTION, 1).await.unwrap(), b"ab");
    assert_eq!(bytes.ledger().calls.writes, [1, 0, 0]);

    bytes.catalog.put_action(ACTION, 1, b"a").await.unwrap();
    bytes.catalog.put_action(ACTION, 2, b"c").await.unwrap();
    assert_eq!(bytes.catalog.action(ACTION, 2).await.unwrap(), b"c");
    bytes.ledger().assert_accounting([0, 66, BYTE_LIMIT]);
}

#[tokio::test]
async fn action_compare_conflict_rebases_accounting_and_duplicate_is_read_only() {
    let fixture = Fixture::start([0; 3]).await;
    fixture
        .catalog
        .put_action(ACTION, 1, b"prior")
        .await
        .unwrap();
    let key = record::action_key(ACTION, 1);
    fixture.fault(Fault::Concurrent(vec![
        put(&key, record::seal(&key, b"concurrent winner")),
        put(USAGE_KEY, usage([0, 1, 17])),
    ]));
    fixture.catalog.put_action(ACTION, 1, b"new").await.unwrap();
    let revision = fixture.ledger().rows[&key].revision;
    fixture.catalog.put_action(ACTION, 1, b"new").await.unwrap();
    assert_eq!(fixture.catalog.action(ACTION, 1).await.unwrap(), b"new");
    let ledger = fixture.ledger();
    assert_eq!(
        ledger.calls,
        Calls {
            reads: 5,
            writes: [3, 0, 0],
            committed: 2
        }
    );
    assert_eq!(
        ledger.rows[&key].revision, revision,
        "duplicate rewrote the action"
    );
    assert_eq!(ledger.rows[&key].version, 3);
    ledger.assert_accounting([0, 1, 3]);
}

#[tokio::test]
async fn definite_compare_conflicts_exhaust_the_fixed_retry_budget() {
    for action in [false, true] {
        let fixture = Fixture::start([0; 3]).await;
        fixture.fault(Fault::BumpUsage);
        let failure = if action {
            fixture.catalog.put_action(ACTION, 1, b"unpublished").await
        } else {
            fixture.catalog.publish(&[FIRST]).await
        }
        .unwrap_err();
        assert_eq!(failure.code(), Code::Aborted);
        let ledger = fixture.ledger();
        assert_eq!(
            ledger.calls,
            Calls {
                reads: 8,
                writes: [8, 0, 0],
                committed: 0
            }
        );
        assert_eq!(ledger.rows.len(), 2);
        ledger.assert_accounting([0; 3]);
    }
}

#[tokio::test]
async fn ambiguous_mutation_response_does_not_replay_and_explicit_retry_is_idempotent() {
    let fixture = Fixture::start([0; 3]).await;
    fixture.fault(Fault::LoseReply);
    assert_eq!(
        fixture
            .catalog
            .put_action(ACTION, 1, b"committed")
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    assert_eq!(
        fixture.ledger().calls,
        Calls {
            reads: 1,
            writes: [1, 0, 0],
            committed: 1
        }
    );
    assert_eq!(
        fixture.catalog.action(ACTION, 1).await.unwrap(),
        b"committed"
    );

    fixture
        .catalog
        .put_action(ACTION, 1, b"committed")
        .await
        .unwrap();
    let ledger = fixture.ledger();
    assert_eq!(ledger.calls.writes, [1, 0, 0]);
    assert_eq!(ledger.calls.committed, 1);
    ledger.assert_accounting([0, 1, 9]);
}

fn distinct_fixtures(count: usize) -> Vec<Blob> {
    (0..count)
        .map(|index| {
            let data = format!("catalog quota preflight fixture {index}");
            (Sha256::digest(data.as_bytes()).into(), data.len() as u64)
        })
        .collect()
}

#[tokio::test]
async fn preflight_prices_the_whole_request_across_publication_and_snapshot_boundaries() {
    // The first pair crosses the number of puts per publication page.
    // The second also crosses the number of gets per catalog snapshot.
    for room in [60, 64] {
        let baseline = [OBJECT_LIMIT - room as u64, 0, 0];
        let fixture = Fixture::start(baseline).await;
        let items = distinct_fixtures(room + 1);
        fixture.catalog.preflight(&items[..room]).await.unwrap();
        let failure = fixture.catalog.preflight(&items).await.unwrap_err();
        assert_eq!(failure.code(), Code::ResourceExhausted);

        let ledger = fixture.ledger();
        ledger.assert_read_only();
        assert_eq!(ledger.rows.len(), 2);
        ledger.assert_accounting(baseline);
    }
}

#[tokio::test]
async fn preflight_counts_distinct_new_objects_and_allows_published_retries_at_capacity() {
    let fixture = Fixture::start([OBJECT_LIMIT - 1, 0, 0]).await;
    let empty = (Sha256::digest([]).into(), 0);
    // Duplicates across page boundaries still cost one slot in total.
    let mut requested = vec![FIRST; 65];
    requested.extend([empty, empty]);
    fixture.catalog.preflight(&requested).await.unwrap();
    fixture.ledger().assert_accounting([OBJECT_LIMIT - 1, 0, 0]);

    let key = object(FIRST);
    fixture.ledger().write([
        put(&key, record::seal(&key, &fixture.catalog.fingerprint)),
        put(USAGE_KEY, usage([OBJECT_LIMIT, 0, 0])),
    ]);

    fixture.catalog.preflight(&[empty]).await.unwrap();
    fixture.catalog.preflight(&requested).await.unwrap();
    requested.push(SECOND);
    assert_eq!(
        fixture
            .catalog
            .preflight(&requested)
            .await
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );
    let ledger = fixture.ledger();
    ledger.assert_read_only();
    assert!(!ledger.rows.contains_key(&object(empty)));
    assert!(!ledger.rows.contains_key(&object(SECOND)));
    ledger.assert_accounting([OBJECT_LIMIT, 0, 0]);
}

#[tokio::test]
async fn preflight_rejects_one_digest_reported_with_conflicting_lengths() {
    let fixture = Fixture::start([0; 3]).await;
    let mut items = distinct_fixtures(64);
    // Keep the contradiction on the far side of either internal page size.
    items.insert(0, FIRST);
    items.push((FIRST.0, FIRST.1 + 1));
    for request in [&items[..], &[items[65], items[0]][..]] {
        assert_eq!(
            fixture.catalog.preflight(request).await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }
    let ledger = fixture.ledger();
    ledger.assert_read_only();
    ledger.assert_accounting([0; 3]);
}

#[tokio::test]
async fn preflight_rejects_missing_usage_and_a_corrupt_receipt_after_the_first_page() {
    let fixture = Fixture::start([0; 3]).await;
    fixture.ledger().rows.remove(USAGE_KEY);
    assert_eq!(
        fixture
            .catalog
            .preflight(&[FIRST])
            .await
            .unwrap_err()
            .code(),
        Code::DataLoss
    );

    let items = distinct_fixtures(65);
    let key = object(items[64]);
    fixture.ledger().write([
        put(
            &key,
            record::seal(&object(SECOND), &fixture.catalog.fingerprint),
        ),
        put(USAGE_KEY, usage([1, 0, 0])),
    ]);
    assert_eq!(
        fixture.catalog.preflight(&items).await.unwrap_err().code(),
        Code::DataLoss
    );

    let ledger = fixture.ledger();
    ledger.assert_read_only();
    assert_eq!(ledger.rows.len(), 3);
    ledger.assert_accounting([1, 0, 0]);
}

#[tokio::test]
async fn unavailable_read_quorum_stops_admission_and_publication_before_any_mutation() {
    let fixture = Fixture::start([0; 3]).await;
    fixture.fault(Fault::LoseReads);
    assert_eq!(
        fixture
            .catalog
            .preflight(&[FIRST])
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    assert_eq!(fixture.ledger().calls.reads, VOTERS.len());
    assert_eq!(
        fixture.catalog.publish(&[FIRST]).await.unwrap_err().code(),
        Code::Unavailable
    );
    let ledger = fixture.ledger();
    assert_eq!(ledger.calls.reads, 2 * VOTERS.len());
    ledger.assert_read_only();
    ledger.assert_accounting([0; 3]);
}

#[tokio::test]
async fn publication_rechecks_quota_when_a_concurrent_mutation_wins_after_preflight() {
    let fixture = Fixture::start([OBJECT_LIMIT - 1, 0, 0]).await;
    fixture.catalog.preflight(&[FIRST]).await.unwrap();
    fixture.ledger().assert_read_only();
    let preflight_reads = fixture.ledger().calls.reads;

    let winner = object(SECOND);
    fixture.fault(Fault::Concurrent(vec![
        put(&winner, record::seal(&winner, &fixture.catalog.fingerprint)),
        put(USAGE_KEY, usage([OBJECT_LIMIT, 0, 0])),
    ]));
    assert_eq!(
        fixture.catalog.publish(&[FIRST]).await.unwrap_err().code(),
        Code::ResourceExhausted
    );

    let ledger = fixture.ledger();
    assert_eq!(
        ledger.calls,
        Calls {
            reads: preflight_reads + 2,
            writes: [1, 0, 0],
            committed: 0
        }
    );
    assert!(!ledger.rows.contains_key(&object(FIRST)));
    assert_eq!(
        ledger.rows[&winner].value,
        record::seal(&winner, &fixture.catalog.fingerprint)
    );
    ledger.assert_accounting([OBJECT_LIMIT, 0, 0]);
}

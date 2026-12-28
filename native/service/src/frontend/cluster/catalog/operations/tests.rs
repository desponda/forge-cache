//! Transaction tests using a small KV ledger behind the real pinned client.
//! The fake binds only ephemeral loopback ports. It evaluates compares before
//! applying a transaction at one revision and tracks every attempted mutation.

mod abort_race;
mod action_lookup_batch;
#[cfg(target_os = "linux")]
mod action_read_cost;
mod batch_admission;
#[cfg(target_os = "linux")]
mod degraded_actions;
mod group_fences;
mod group_handoff;
mod group_quota;
mod grouped_debt;
mod hint_cost;
#[cfg(target_os = "linux")]
mod hint_large_miss;
mod hint_race;
mod hint_wire;
mod large_actions;
mod large_grace;
mod large_proof_race;
mod logical_admission;
mod partition_receipts;
mod pressure_count;
mod pressure_fences;
mod protected_lookup;
mod protected_retire;
mod queued_owner_results;
mod queued_singletons;
mod rebuild_fence;
mod rebuild_page;
mod replacement_debt;
mod retire_action;
#[cfg(target_os = "linux")]
mod sealed_activation;
#[cfg(target_os = "linux")]
mod shared_large_read;
mod strict_batch;
mod turnover_race;

use super::*;
use crate::frontend::cluster::{
    catalog::{
        config::Config,
        wire::{Deleted, Header, Put, Read, Reply, RequestOp, ResponseOp, TxnReply, Written},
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
const FIXTURE_DEBT_KEY: &[u8] = b"/forge/v1/debt";
const FIXTURE_DEBT_PREFIX: &[u8] = b"/forge/v1/d/";
const FIXTURE_WORKER_KEY: &[u8] = b"/forge/v1/worker";

fn queue_key(key: &[u8]) -> bool {
    key.strip_prefix(FIXTURE_DEBT_PREFIX)
        .is_some_and(|suffix| suffix.len() == 32 + size_of::<u64>())
}

fn worker_revisions(value: &[u8], fingerprint: &Key) -> (i64, i64) {
    const PAYLOAD_BYTES: usize = 48;
    assert_eq!(value.len(), 33 + PAYLOAD_BYTES, "worker record length");
    assert_eq!(value[0], 1, "worker seal version");
    let payload = &value[33..];
    let digest = Sha256::new()
        .chain_update(b"forge-catalog-record\0\x01")
        .chain_update((FIXTURE_WORKER_KEY.len() as u64).to_be_bytes())
        .chain_update(FIXTURE_WORKER_KEY)
        .chain_update((PAYLOAD_BYTES as u64).to_be_bytes())
        .chain_update(payload)
        .finalize();
    assert_eq!(value[1..33], digest[..], "worker seal digest");
    assert_eq!(&payload[..32], fingerprint, "worker bootstrap binding");
    let placement = i64::from_be_bytes(payload[32..40].try_into().unwrap());
    let previous = i64::from_be_bytes(payload[40..48].try_into().unwrap());
    assert!(
        placement > 0 && previous >= 0,
        "invalid worker revision payload"
    );
    (placement, previous)
}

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
    fn assert_worker_claim(conditions: &[Self], placement: i64, previous: i64) {
        let [config_value, config_revision, worker] = conditions else {
            panic!("expected exact CONFIG and worker claim fences");
        };
        assert_eq!(
            (
                config_value.key.as_slice(),
                config_value.comparison,
                config_value.target
            ),
            (CONFIG, 0, 3)
        );
        assert!(
            config_value
                .value
                .as_ref()
                .is_some_and(|value| !value.is_empty())
        );
        assert_eq!((config_value.version, config_value.modified), (None, None));
        assert_eq!(
            (
                config_revision.key.as_slice(),
                config_revision.comparison,
                config_revision.target
            ),
            (CONFIG, 0, 2)
        );
        assert_eq!(
            (
                config_revision.version,
                config_revision.modified,
                &config_revision.value
            ),
            (None, Some(placement), &None)
        );
        assert_eq!(
            (worker.key.as_slice(), worker.comparison, &worker.value),
            (FIXTURE_WORKER_KEY, 0, &None)
        );
        let expected = if previous == 0 {
            (0, Some(0), None)
        } else {
            (2, None, Some(previous))
        };
        assert_eq!((worker.target, worker.version, worker.modified), expected);
    }

    fn matches(&self, row: Option<&Entry>) -> bool {
        if self.comparison == 1 {
            assert_eq!(
                (self.target, self.version, self.modified, &self.value),
                (0, Some(0), None, &None)
            );
            assert_eq!(self.key, CONFIG);
            return row.is_some_and(|v| v.version > 0);
        }
        assert_eq!(self.comparison, 0, "unexpected comparison");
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
    #[cfg(target_os = "linux")]
    ActivateAppend {
        prepared: Put,
        active: Put,
    },
    OtherCluster,
    RewriteConfig {
        lease: i64,
    },
    BumpUsage,
    BumpThenReplace(Vec<Put>),
    BumpUsageWithFailure(BadFailureReply),
    LoseReads,
    LoseReply,
    RewriteBeforeWorkerConfirmation,
}

enum BadFailureReply {
    MissingRow,
    WrongOrder,
    LostReply,
    Stale { revision: i64, rows: Vec<Reply> },
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Calls {
    reads: usize,
    writes: [usize; 3],
    committed: usize,
}

#[cfg(target_os = "linux")]
struct RepairWatch {
    page_starts: Vec<Vec<u8>>,
    ticket: Vec<u8>,
    retired: Option<tokio::sync::oneshot::Sender<tokio::time::Instant>>,
}

struct Ledger {
    cluster_id: u64,
    rows: BTreeMap<Vec<u8>, Entry>,
    revision: i64,
    baseline: [u64; 3],
    two_copy: bool,
    fingerprint: Key,
    fault: Fault,
    calls: Calls,
    #[cfg(target_os = "linux")]
    repair_watch: Option<RepairWatch>,
    failure_branches: Vec<Vec<Vec<u8>>>,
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
        Self::bootstrap(config, baseline, false)
    }

    fn bootstrap(config: &[u8], baseline: [u64; 3], two_copy: bool) -> Self {
        let mut ledger = Self {
            cluster_id: CLUSTER,
            rows: BTreeMap::new(),
            revision: 0,
            baseline,
            two_copy,
            fingerprint: Sha256::digest(config).into(),
            fault: Fault::None,
            calls: Calls::default(),
            #[cfg(target_os = "linux")]
            repair_watch: None,
            failure_branches: Vec::new(),
        };
        let debt = two_copy.then(|| {
            put(
                FIXTURE_DEBT_KEY,
                record::seal(FIXTURE_DEBT_KEY, &0u64.to_be_bytes()),
            )
        });
        ledger.write(
            [
                put(CONFIG, config.to_vec()),
                put(USAGE_KEY, usage(baseline)),
            ]
            .into_iter()
            .chain(debt),
        );
        ledger
    }

    fn write(&mut self, puts: impl IntoIterator<Item = Put>) {
        drop(self.apply_mutations(puts.into_iter().map(RequestOp::Put)));
    }

    fn apply_mutations(&mut self, ops: impl IntoIterator<Item = RequestOp>) -> Vec<Reply> {
        let ops: Vec<_> = ops.into_iter().collect();
        let mut keys = BTreeSet::new();
        let mut added = 0;
        let mut removed = 0;
        let mut has_put = false;
        for op in &ops {
            let key = match op {
                RequestOp::Put(put) => {
                    has_put = true;
                    added += usize::from(!self.rows.contains_key(&put.key));
                    &put.key
                }
                RequestOp::Delete(delete) => {
                    removed += usize::from(self.rows.contains_key(&delete.key));
                    &delete.key
                }
                RequestOp::Get(_) => panic!("operations must use a separate snapshot"),
            };
            assert!(keys.insert(key), "duplicate mutation in a single txn");
        }
        // A two-copy fixture can hold 64 tickets on the first page and
        // two on the next, plus their receipts and the three control rows.
        let limit = if self.two_copy { 135 } else { 67 };
        assert!(
            self.rows.len() - removed + added <= limit,
            "fixture ledger exceeded its row bound"
        );

        if has_put || removed != 0 {
            self.revision += 1;
        }
        ops.into_iter()
            .map(|op| {
                let response = match op {
                    RequestOp::Put(Put { key, value }) => {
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
                        ResponseOp::Written(Written {})
                    }
                    RequestOp::Delete(delete) => ResponseOp::Deleted(Deleted {
                        deleted: i64::from(self.rows.remove(&delete.key).is_some()),
                    }),
                    RequestOp::Get(_) => unreachable!("validated mutation set"),
                };
                Reply { op: Some(response) }
            })
            .collect()
    }

    fn rewrite_config(&mut self, lease: i64) {
        let value = self.rows[CONFIG].value.clone();
        self.write([put(CONFIG, value)]);
        self.rows.get_mut(CONFIG).unwrap().lease = lease;
    }

    fn assert_failure_reads(&self, success: &[RequestOp], keys: &[Vec<u8>]) {
        let Some((items, [config, usage])) = keys.split_last_chunk::<2>() else {
            panic!("failure reads lack CONFIG and USAGE");
        };
        assert_eq!(config, CONFIG);
        assert_eq!(usage, USAGE_KEY);
        assert!(!items.is_empty() && keys.len() <= 64);
        assert_eq!(keys.iter().collect::<BTreeSet<_>>().len(), keys.len());
        let receipt = |key: &[u8]| {
            key.strip_prefix(b"/forge/v1/b/")
                .is_some_and(|tail| tail.len() == 40)
        };
        let degraded = success
            .iter()
            .any(|op| matches!(op, RequestOp::Put(put) if queue_key(&put.key)));
        assert!(
            success.iter().all(|op| {
                matches!(op, RequestOp::Put(put) if put.key == USAGE_KEY ||
                items.contains(&put.key) && (receipt(&put.key) ||
                degraded && (put.key == FIXTURE_DEBT_KEY || queue_key(&put.key))))
            }),
            "a non-CAS mutation requested failure reads"
        );
        if degraded {
            assert!(self.two_copy);
            assert_eq!(items[0], FIXTURE_DEBT_KEY);
            let (pairs, tail) = items[1..].as_chunks::<2>();
            assert!(tail.is_empty() && !pairs.is_empty());
            for [object, ticket] in pairs {
                assert!(receipt(object) && queue_key(ticket));
                assert_eq!(
                    &object[b"/forge/v1/b/".len()..],
                    &ticket[FIXTURE_DEBT_PREFIX.len()..]
                );
            }
        } else {
            assert!(items.iter().all(|key| receipt(key)));
        }
    }

    fn point_read(&self, key: &[u8]) -> Reply {
        let row = self.rows.get(key).cloned();
        Reply {
            op: Some(ResponseOp::Read(Read {
                count: i64::from(row.is_some()),
                rows: row.into_iter().collect(),
                more: false,
            })),
        }
    }

    fn transact(&mut self, index: usize, request: Txn) -> Result<TxnReply, Status> {
        let predicates: Vec<_> = request
            .conditions
            .iter()
            .map(|compare| Predicate::decode(compare.encode_to_vec().as_slice()).unwrap())
            .collect();
        assert!(!predicates.is_empty(), "unfenced catalog operation");
        let ops: Vec<_> = request
            .ops
            .into_iter()
            .map(|op| op.op.expect("fixture operation"))
            .collect();
        let worker_claim = ops
            .iter()
            .find_map(|op| match op {
                RequestOp::Put(put) if put.key == FIXTURE_WORKER_KEY => Some(&put.value),
                _ => None,
            })
            .map(|value| {
                assert_eq!(ops.len(), 1, "worker claim changed unrelated rows");
                let (placement, previous) = worker_revisions(value, &self.fingerprint);
                Predicate::assert_worker_claim(&predicates, placement, previous);
                (placement, previous)
            });
        let mut write = false;
        for op in &ops {
            match op {
                RequestOp::Get(_) => (),
                RequestOp::Put(_) => write = true,
                RequestOp::Delete(delete) => {
                    write = true;
                    if let Some(suffix) = delete.key.strip_prefix(b"/forge/v1/a/") {
                        assert_eq!(suffix.len(), 40, "retirement requires an exact action key");
                        assert!(
                            matches!(&ops[..], [RequestOp::Delete(_), RequestOp::Put(usage)] if usage.key == USAGE_KEY)
                        );
                        assert_eq!(predicates.len(), 4);
                        for (key, target) in [(CONFIG, 3), (CONFIG, 2), (USAGE_KEY, 2)] {
                            assert!(
                                predicates
                                    .iter()
                                    .any(|p| p.key == key && p.target == target)
                            );
                        }
                    } else {
                        assert!(
                            self.two_copy && queue_key(&delete.key),
                            "unexpected deletion"
                        );
                    }
                    assert!(
                        predicates.iter().any(|predicate| {
                            predicate.key == delete.key
                                && predicate.comparison == 0
                                && predicate.target == 2
                                && predicate.modified.is_some_and(|revision| revision > 0)
                                && predicate.version.is_none()
                                && predicate.value.is_none()
                        }),
                        "unfenced exact deletion"
                    );
                }
            }
        }
        assert!(
            !write || ops.iter().all(|op| !matches!(op, RequestOp::Get(_))),
            "operations must use a separate snapshot"
        );
        let failure: Vec<_> = request
            .failure
            .into_iter()
            .map(|op| {
                let Some(RequestOp::Get(get)) = op.op else {
                    panic!("failure branch must contain only point reads");
                };
                assert!(get.end.is_empty() && (get.limit, get.revision, get.order) == (0, 0, 0));
                get.key
            })
            .collect();
        if !failure.is_empty() {
            assert!(write, "a standalone read requested a failure branch");
            self.assert_failure_reads(&ops, &failure);
        }
        assert!(
            self.calls.reads + self.calls.writes.iter().sum::<usize>() < 32,
            "unexpected transaction loop"
        );
        if write {
            self.calls.writes[index] += 1;
            self.failure_branches.push(failure.clone());
        } else {
            self.calls.reads += 1;
            if matches!(self.fault, Fault::LoseReads) {
                return Err(Status::unavailable("fixture read quorum unavailable"));
            }
            // A worker-confirmation read comes after the successor snapshot.
            // Move only CONFIG's revision immediately before its compares.
            if matches!(self.fault, Fault::RewriteBeforeWorkerConfirmation)
                && matches!(&ops[..], [RequestOp::Get(get)] if get.key == FIXTURE_WORKER_KEY)
            {
                self.rewrite_config(0);
                self.fault = Fault::None;
            }
        }
        let fault = if write {
            match std::mem::take(&mut self.fault) {
                Fault::Concurrent(replacement) => {
                    self.write(replacement);
                    Fault::None
                }
                #[cfg(target_os = "linux")]
                Fault::ActivateAppend { prepared, active } => {
                    self.write([prepared]);
                    self.write([active]);
                    Fault::None
                }
                Fault::OtherCluster => {
                    // A new endpoint can have precisely the same revisions.
                    // Only its pinned voter and owner identities differ.
                    self.rows.get_mut(CONFIG).unwrap().value = b"other cluster".to_vec();
                    Fault::OtherCluster
                }
                Fault::RewriteConfig { lease } => {
                    self.rewrite_config(lease);
                    Fault::None
                }
                Fault::RewriteBeforeWorkerConfirmation => {
                    self.fault = Fault::RewriteBeforeWorkerConfirmation;
                    Fault::None
                }
                Fault::BumpThenReplace(replacement) => {
                    self.write([put(USAGE_KEY, self.rows[USAGE_KEY].value.clone())]);
                    self.fault = Fault::Concurrent(replacement);
                    Fault::None
                }
                fault @ (Fault::BumpUsage | Fault::BumpUsageWithFailure(_)) => {
                    let old = self.rows[USAGE_KEY].value.clone();
                    self.write([put(USAGE_KEY, old)]);
                    let inject = match &fault {
                        Fault::BumpUsageWithFailure(BadFailureReply::Stale { .. }) => {
                            self.failure_branches.len() == 3
                        }
                        Fault::BumpUsageWithFailure(_) => true,
                        _ => false,
                    };
                    if !failure.is_empty() && inject {
                        fault
                    } else {
                        self.fault = fault;
                        Fault::None
                    }
                }
                fault => fault,
            }
        } else {
            Fault::None
        };
        let applied = predicates
            .iter()
            .all(|compare| compare.matches(self.rows.get(&compare.key)));
        let mut reply_revision = self.revision;
        let responses = if !applied {
            let mut rows: Vec<_> = failure.iter().map(|key| self.point_read(key)).collect();
            match &fault {
                Fault::BumpUsageWithFailure(BadFailureReply::Stale {
                    revision,
                    rows: stale,
                }) => {
                    reply_revision = *revision;
                    rows.clone_from(stale);
                }
                Fault::BumpUsageWithFailure(BadFailureReply::MissingRow) => {
                    rows.pop().expect("requested USAGE row");
                }
                Fault::BumpUsageWithFailure(BadFailureReply::WrongOrder) => {
                    let len = rows.len();
                    rows.swap(len - 1, len - 2);
                }
                Fault::BumpUsageWithFailure(BadFailureReply::LostReply) => {
                    return Err(Status::unavailable("fixture lost the compare response"));
                }
                _ => {}
            }
            rows
        } else if write {
            if let Some((placement, previous)) = worker_claim {
                assert_eq!(placement, self.rows[CONFIG].revision);
                assert_eq!(
                    previous,
                    self.rows
                        .get(FIXTURE_WORKER_KEY)
                        .map_or(0, |row| row.revision)
                );
            }
            let responses = self.apply_mutations(ops);
            self.calls.committed += 1;
            #[cfg(target_os = "linux")]
            if let Some(watch) = &mut self.repair_watch
                && !self.rows.contains_key(&watch.ticket)
                && let Some(notify) = watch.retired.take()
            {
                let _ = notify.send(tokio::time::Instant::now());
            }
            if matches!(fault, Fault::LoseReply) {
                return Err(Status::unavailable("fixture lost reply after committing"));
            }
            responses
        } else {
            ops.into_iter()
                .map(|op| {
                    let RequestOp::Get(get) = op else {
                        unreachable!("validated read-only operation");
                    };
                    let result = if get.end.is_empty() {
                        return self.point_read(&get.key);
                    } else {
                        // Model etcd's ascending half-open range. Count includes
                        // the whole suffix, even though at most 64 rows are sent.
                        assert!(self.two_copy && get.key.starts_with(FIXTURE_DEBT_PREFIX));
                        assert_eq!(get.end, b"/forge/v1/d0");
                        assert_eq!((get.limit, get.order), (64, 1));
                        #[cfg(target_os = "linux")]
                        if let Some(watch) = &mut self.repair_watch {
                            watch.page_starts.push(get.key.clone());
                        }
                        let suffix = self.rows.range(get.key..get.end);
                        let count = suffix.clone().count() as i64;
                        let rows = suffix.take(64).map(|(_, entry)| entry.clone()).collect();
                        Read {
                            count,
                            rows,
                            more: count > 64,
                        }
                    };
                    Reply {
                        op: Some(ResponseOp::Read(result)),
                    }
                })
                .collect()
        };
        Ok(TxnReply {
            header: Some(Header {
                cluster: if matches!(fault, Fault::OtherCluster) {
                    self.cluster_id + 1
                } else {
                    self.cluster_id
                },
                member: VOTERS[index],
                revision: if applied {
                    self.revision
                } else {
                    reply_revision
                },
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
        let mut debt = 0u64;
        for (key, row) in &self.rows {
            if key.starts_with(b"/forge/v1/b/") {
                model[0] += 1;
                assert_eq!(row.version, 1, "immutable receipt was rewritten");
            } else if key.starts_with(b"/forge/v1/a/") {
                model[1] += 1;
                model[2] += (row.value.len() - 33) as u64;
            } else if self.two_copy && queue_key(key) {
                debt += 1;
                assert_eq!(row.lease, 0, "repair obligation has a lease");
                assert_eq!(
                    record::open(key, &row.value).unwrap(),
                    self.fingerprint,
                    "repair obligation does not bind the bootstrap"
                );
            } else if key == FIXTURE_WORKER_KEY {
                let (placement, previous) = worker_revisions(&row.value, &self.fingerprint);
                let config = &self.rows[CONFIG];
                assert_eq!(row.key, FIXTURE_WORKER_KEY);
                assert_eq!(row.lease, 0);
                assert!(config.created < row.created && row.created <= row.revision);
                assert!(config.created < placement && placement <= config.revision);
                assert!(placement < row.revision && row.revision <= self.revision);
                assert_eq!(placement == config.revision, row.revision > config.revision);
                assert!(row.version >= 1);
                if row.version == 1 {
                    assert_eq!((row.created, previous), (row.revision, 0));
                } else {
                    assert!(row.created <= previous && previous < row.revision);
                }
            } else {
                assert!(
                    key == CONFIG || key == USAGE_KEY || (self.two_copy && key == FIXTURE_DEBT_KEY),
                    "unexpected catalog key"
                );
            }
        }
        if self.two_copy {
            assert_eq!(
                record::open(FIXTURE_DEBT_KEY, &self.rows[FIXTURE_DEBT_KEY].value).unwrap(),
                debt.to_be_bytes(),
                "repair counter disagrees with the independent queue inventory"
            );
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
        Self::start_profile(baseline, false, false).await
    }

    async fn start_two_copy(baseline: [u64; 3]) -> Self {
        Self::start_profile(baseline, true, false).await
    }

    async fn start_profile(baseline: [u64; 3], two_copy: bool, large: bool) -> Self {
        Self::start_on(baseline, two_copy, large, [1, 2, 3]).await
    }

    async fn start_on(baseline: [u64; 3], two_copy: bool, large: bool, source: [u16; 3]) -> Self {
        Self::start_roster(
            baseline,
            two_copy,
            large,
            vec![source],
            vec![[1; 32], [2; 32], [3; 32]],
        )
        .await
    }

    async fn start_roster(
        baseline: [u64; 3],
        two_copy: bool,
        large: bool,
        groups: Vec<[u16; 3]>,
        ids: Vec<Key>,
    ) -> Self {
        Self::start_identified_roster(baseline, two_copy, large, groups, ids, CLUSTER).await
    }

    async fn start_identified_roster(
        baseline: [u64; 3],
        two_copy: bool,
        large: bool,
        groups: Vec<[u16; 3]>,
        ids: Vec<Key>,
        cluster_id: u64,
    ) -> Self {
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
        }
        let endpoints = std::array::from_fn(|i| listeners[i].local_addr().unwrap().port());
        let catalog = Catalog::new(&Config {
            cluster_id,
            member_ids: VOTERS,
            endpoints,
            groups,
            two_copy,
            striped: false,
            members: Members {
                large,
                ids,
                generation: 1,
                added: Vec::new(),
            },
        })
        .unwrap();
        let mut ledger = if two_copy {
            Ledger::bootstrap(&catalog.config, baseline, true)
        } else {
            Ledger::new(&catalog.config, baseline)
        };
        ledger.cluster_id = cluster_id;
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
async fn changing_clusters_at_equal_revisions_cannot_publish_before_the_reply_is_checked() {
    let fixture = Fixture::start([0; 3]).await;
    fixture.fault(Fault::OtherCluster);
    fixture.catalog.publish(&[FIRST]).await.unwrap_err();
    let ledger = fixture.ledger();
    assert_eq!(ledger.rows[CONFIG].value, b"other cluster");
    assert_eq!(ledger.calls.committed, 0);
    assert_eq!(ledger.calls.writes, [1, 0, 0]);
    assert!(!ledger.rows.contains_key(&object(FIRST)));
    ledger.assert_accounting([0; 3]);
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
            // Both the retry and readiness must resolve the failed
            // revision guard before rejecting the unknown route value.
            reads: 5,
            writes: [1, 0, 0],
            committed: 0
        }
    );
    assert_eq!(ledger.rows[CONFIG].value, b"other configuration");
    assert!(!ledger.rows.contains_key(&object(FIRST)));
    ledger.assert_accounting([0; 3]);
}

#[tokio::test]
async fn accounting_gates_refuse_rewritten_or_leased_config_on_initial_read() {
    for lease in [0, 51] {
        let fixture = Fixture::start([0; 3]).await;
        if lease == 0 {
            fixture.ledger().rewrite_config(0);
        } else {
            // Model a config created with a lease, with no later rewrite.
            fixture.ledger().rows.get_mut(CONFIG).unwrap().lease = lease;
        }

        let ready = fixture.catalog.ready().await;
        let publish = fixture.catalog.publish(&[FIRST]).await;
        let ledger = fixture.ledger();
        assert_eq!(ledger.rows[CONFIG].value, fixture.catalog.config);
        assert_eq!(ledger.rows[CONFIG].lease, lease);
        assert_eq!(ledger.rows[CONFIG].version, if lease == 0 { 2 } else { 1 });
        for result in [ready, publish] {
            let error = result.expect_err("matching config bytes alone must not pass");
            assert!(matches!(
                error.code(),
                Code::DataLoss | Code::FailedPrecondition
            ));
        }
        ledger.assert_read_only();
        ledger.assert_accounting([0; 3]);
    }
}

#[tokio::test]
async fn accounting_gates_fence_same_value_config_rewrite_between_read_and_commit() {
    for lease in [0, 51] {
        let fixture = Fixture::start([0; 3]).await;
        let revision = fixture.ledger().rows[CONFIG].revision;
        fixture.fault(Fault::RewriteConfig { lease });
        let result = fixture.catalog.publish(&[FIRST]).await;

        let ledger = fixture.ledger();
        let config = &ledger.rows[CONFIG];
        assert_eq!(config.value, fixture.catalog.config);
        assert_eq!(config.created, revision);
        assert!(config.revision > revision);
        assert_eq!(config.lease, lease);
        let error = result.expect_err("the stale config revision must fence publication");
        assert!(matches!(
            error.code(),
            Code::DataLoss | Code::FailedPrecondition
        ));
        assert_eq!(ledger.calls.writes, [1, 0, 0]);
        assert_eq!(ledger.calls.committed, 0);
        assert!(!ledger.rows.contains_key(&object(FIRST)));
        ledger.assert_accounting([0; 3]);
    }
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
            .unwrap()
            .missing,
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
                reads: if action { 8 } else { 2 },
                writes: [8, 0, 0],
                committed: 0
            }
        );
        if action {
            assert_eq!(ledger.failure_branches, vec![Vec::<Vec<u8>>::new(); 8]);
        } else {
            failure_reads::assert_eight_attempts(&ledger, &[object(FIRST)]);
        }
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
async fn accounting_gates_count_distinct_receipts_across_read_pages() {
    let fixture = Fixture::start([0; 3]).await;
    let items = distinct_fixtures(65);
    let receipt = |item| {
        let key = object(item);
        put(&key, record::seal(&key, &fixture.catalog.fingerprint))
    };
    fixture.ledger().write(
        items[..64]
            .iter()
            .copied()
            .map(receipt)
            .chain([put(USAGE_KEY, usage([64, 0, 0]))]),
    );
    fixture.ledger().assert_accounting([64, 0, 0]);
    let mut requested = items[..64].to_vec();
    requested.extend([items[0], items[63]]);
    fixture.catalog.require(&requested).await.unwrap();
    fixture.catalog.preflight(&requested).await.unwrap();

    // Update usage at the same revision but undercount the new receipt.
    fixture
        .ledger()
        .write([receipt(items[64]), put(USAGE_KEY, usage([64, 0, 0]))]);
    requested.push(items[64]);
    let read = fixture.catalog.require(&requested).await;
    let preflight = fixture.catalog.preflight(&requested).await;
    assert_eq!(read.unwrap_err().code(), Code::DataLoss);
    assert_eq!(preflight.unwrap_err().code(), Code::DataLoss);
    let ledger = fixture.ledger();
    ledger.assert_read_only();
    assert_eq!(ledger.rows.len(), 67);
    assert_eq!(ledger.rows[USAGE_KEY].value, usage([64, 0, 0]));
}

#[tokio::test]
async fn accounting_gates_refuse_an_action_with_unattributed_bytes() {
    let fixture = Fixture::start([0; 3]).await;
    let key = record::action_key(ACTION, 1);
    let payload = crate::api::ActionResult {
        exit_code: 7,
        ..Default::default()
    }
    .encode_to_vec();
    let row = record::seal(&key, &payload);
    let correct_bytes = payload.len() as u64;
    fixture.ledger().write([
        put(&key, row.clone()),
        put(USAGE_KEY, usage([0, 1, correct_bytes])),
    ]);
    assert_eq!(fixture.catalog.action(ACTION, 1).await.unwrap(), payload);
    fixture.ledger().assert_accounting([0, 1, correct_bytes]);

    let inconsistent_usage = usage([0, 1, correct_bytes + 1]);
    fixture
        .ledger()
        .write([put(USAGE_KEY, inconsistent_usage.clone())]);
    let read = fixture.catalog.action(ACTION, 1).await;
    let duplicate = fixture.catalog.put_action(ACTION, 1, &payload).await;
    assert_eq!(read.unwrap_err().code(), Code::DataLoss);
    assert_eq!(duplicate.unwrap_err().code(), Code::DataLoss);
    let ledger = fixture.ledger();
    ledger.assert_read_only();
    assert_eq!(ledger.rows[&key].value, row);
    assert_eq!(ledger.rows[USAGE_KEY].value, inconsistent_usage);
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

mod abort;
mod boundary;
mod expansion_race;
mod failure_reads;
mod growth;
mod repair;
mod repair_pages;
#[cfg(target_os = "linux")]
mod repair_pin_fairness;
mod scan;
mod status;
mod striped_commits;
mod striped_pressure;
mod striped_queue;
mod striped_queue_barrier;
mod worker;

#[tokio::test]
async fn tree_action_replacements_keep_payload_accounting_and_legacy_encoding() {
    let fixture = Fixture::start([0; 3]).await;
    let key = record::action_key(ACTION, 1);
    let flat = b"\x20\x07";
    let tree = crate::action_record::encode_tree(b"\x1a\0", &[(FIRST.0, FIRST.1)]).unwrap();
    fixture.catalog.put_action(ACTION, 1, flat).await.unwrap();
    fixture.catalog.put_action(ACTION, 1, &tree).await.unwrap();
    assert_eq!(fixture.catalog.action(ACTION, 1).await.unwrap(), tree);
    {
        let ledger = fixture.ledger();
        ledger.assert_accounting([0, 1, tree.len() as u64]);
        assert_eq!(ledger.rows[&key].value[0], 2);
        // The old writer uses this exact open operation before constructing
        // a transaction to replace the prior row.
        assert_eq!(
            record::open(&key, &ledger.rows[&key].value)
                .unwrap_err()
                .message(),
            "unsupported catalog record version"
        );
    }
    fixture.catalog.put_action(ACTION, 1, &tree).await.unwrap();
    assert_eq!(fixture.ledger().calls.writes, [2, 0, 0]);
    fixture.catalog.put_action(ACTION, 1, flat).await.unwrap();
    assert_eq!(fixture.catalog.action(ACTION, 1).await.unwrap(), flat);
    let ledger = fixture.ledger();
    ledger.assert_accounting([0, 1, flat.len() as u64]);
    assert_eq!(ledger.rows[&key].value, record::seal(&key, flat));
    assert_eq!(ledger.calls.writes, [3, 0, 0]);
}

#[tokio::test]
async fn unsupported_prior_action_refuses_both_replacements_and_preserves_usage() {
    let fixture = Fixture::start([0; 3]).await;
    let key = record::action_key(ACTION, 1);
    let flat = b"\x20\x07";
    let tree = crate::action_record::encode_tree(b"\x1a\0", &[(FIRST.0, FIRST.1)]).unwrap();
    fixture.catalog.put_action(ACTION, 1, flat).await.unwrap();

    let mut unsupported = record::seal_action(&key, &tree).unwrap();
    unsupported[0] = 99;
    // A competing writer installs the unsupported row after our original
    // snapshot. The compare must lose, then the re-read must refuse it.
    fixture.fault(Fault::Concurrent(vec![
        put(&key, unsupported.clone()),
        put(USAGE_KEY, usage([0, 1, tree.len() as u64])),
    ]));
    assert_eq!(
        fixture
            .catalog
            .put_action(ACTION, 1, b"\x20\x08")
            .await
            .unwrap_err()
            .code(),
        Code::DataLoss
    );
    assert_eq!(
        fixture
            .catalog
            .put_action(ACTION, 1, &tree)
            .await
            .unwrap_err()
            .code(),
        Code::DataLoss
    );
    assert_eq!(
        fixture.catalog.action(ACTION, 1).await.unwrap_err().code(),
        Code::DataLoss
    );

    let misversioned = {
        let mut ledger = fixture.ledger();
        assert_eq!(ledger.rows[&key].value, unsupported);
        assert_eq!(ledger.calls.writes, [2, 0, 0]);
        assert_eq!(ledger.calls.committed, 1);
        ledger.assert_accounting([0, 1, tree.len() as u64]);
        // A physically valid v1 row containing a Tree predates the version
        // fence. New readers and writers must reject that mismatched format.
        let misversioned = record::seal(&key, &tree);
        ledger.write([put(&key, misversioned.clone())]);
        misversioned
    };
    assert_eq!(
        fixture
            .catalog
            .put_action(ACTION, 1, flat)
            .await
            .unwrap_err()
            .code(),
        Code::DataLoss
    );
    let ledger = fixture.ledger();
    assert_eq!(ledger.rows[&key].value, misversioned);
    assert_eq!(ledger.calls.writes, [2, 0, 0]);
    ledger.assert_accounting([0, 1, tree.len() as u64]);
}

//! Loopback voter harness derived from the catalog-presence fixture. The wire
//! types come from the checked-in etcd schema. The ledger admits the exact
//! snapshot and publication transactions used by this test.
use super::{Blob, LIVE, RPC, TestRoot, etcd::*};
use crate::catalog_rpc::{CLUSTER, Endpoint, Unary, VOTERS, configuration, seal};
use prost::Message;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeSet, HashMap},
    fs,
    net::Ipv4Addr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Status, transport::Server};

// The fake must release stalled handlers even if the test is cancelled.
// This is longer than the client's 1.8 second voter attempt.
const HOLD_LIMIT: Duration = Duration::from_secs(2);
const CONFIG: &[u8] = b"/forge/v1/config";
const USAGE: &[u8] = b"/forge/v1/usage";
pub(super) const OBJECT: &[u8] = b"/forge/v1/b/";

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) enum Kind {
    Read,
    Write,
}

pub(super) struct Hold {
    key: Vec<u8>,
    kind: Kind,
    release: oneshot::Sender<bool>,
}

impl Hold {
    pub(super) fn resume(self) {
        self.release.send(true).expect("voter still waiting");
    }

    pub(super) fn reject(self) {
        self.release.send(false).expect("voter still waiting");
    }
}

fn usage(blobs: u64) -> Vec<u8> {
    let mut payload = [0; 24];
    payload[..8].copy_from_slice(&blobs.to_be_bytes());
    seal(USAGE, &payload)
}

fn entry(key: &[u8], value: Vec<u8>, revision: i64) -> Entry {
    Entry {
        key: key.to_vec(),
        value,
        created: revision,
        revision,
        version: 1,
        lease: 0,
    }
}

struct Ledger {
    config: Entry,
    usage: Entry,
    fingerprint: [u8; 32],
    receipts: HashMap<Vec<u8>, Entry>,
    seen: HashMap<(Vec<u8>, Kind), usize>,
}

fn key_of(operation: &Op) -> Option<(&[u8], Kind)> {
    match operation.op.as_ref()? {
        RequestOp::Get(get) => Some((&get.key, Kind::Read)),
        RequestOp::Put(put) => Some((&put.key, Kind::Write)),
        RequestOp::Delete(_) => None,
    }
}

impl Ledger {
    fn header(&self, member: u64) -> Header {
        Header {
            cluster: CLUSTER,
            member,
            revision: self.usage.revision,
            term: 1,
        }
    }

    fn transact(&mut self, member: u64, request: Txn) -> TxnReply {
        let mut applied = true;
        let mut replies = Vec::new();
        if let [
            Op {
                op: Some(RequestOp::Put(object)),
            },
            Op {
                op: Some(RequestOp::Put(next_usage)),
            },
        ] = request.ops.as_slice()
        {
            assert_eq!(next_usage.key, USAGE);
            assert_eq!(object.value, seal(&object.key, &self.fingerprint));
            assert!(!self.receipts.contains_key(&object.key));
            let [config_value, config_revision, usage_revision, absent] =
                request.conditions.as_slice()
            else {
                panic!("unexpected catalog publication compare shape");
            };
            assert_eq!(
                config_value.encode_to_vec(),
                Compare::value(CONFIG, &self.config.value).encode_to_vec()
            );
            assert_eq!(
                config_revision.encode_to_vec(),
                Compare::revision(CONFIG, 1).encode_to_vec()
            );
            assert_eq!(
                absent.encode_to_vec(),
                Compare::missing(&object.key).encode_to_vec()
            );
            applied = usage_revision.encode_to_vec()
                == Compare::revision(USAGE, self.usage.revision).encode_to_vec();
            if applied {
                assert_eq!(next_usage.value, usage(self.receipts.len() as u64 + 1));
                self.usage.revision += 1;
                self.usage.version += 1;
                self.usage.value = next_usage.value.clone();
                self.receipts.insert(
                    object.key.clone(),
                    entry(&object.key, object.value.clone(), self.usage.revision),
                );
                replies = request
                    .ops
                    .iter()
                    .map(|_| Reply {
                        op: Some(ResponseOp::Written(Written {})),
                    })
                    .collect();
            }
        } else {
            let [guard] = request.conditions.as_slice() else {
                panic!("unexpected catalog read compare shape");
            };
            let guard = guard.encode_to_vec();
            assert!(
                guard == Compare::value(CONFIG, &self.config.value).encode_to_vec()
                    || guard == Compare::revision(CONFIG, 1).encode_to_vec()
            );
            for op in request.ops {
                let Some(RequestOp::Get(get)) = op.op else {
                    panic!("unexpected non-read catalog operation");
                };
                assert!(get.end.is_empty() && get.limit == 0 && get.order == 0);
                let row = match get.key.as_slice() {
                    CONFIG => Some(&self.config),
                    USAGE => Some(&self.usage),
                    key if key.starts_with(OBJECT) && key.len() == OBJECT.len() + 40 => {
                        self.receipts.get(key)
                    }
                    _ => panic!("unexpected catalog key {:?}", get.key),
                };
                let rows: Vec<_> = row.cloned().into_iter().collect();
                replies.push(Reply {
                    op: Some(ResponseOp::Read(Read {
                        count: rows.len() as i64,
                        more: false,
                        rows,
                    })),
                });
            }
        }
        TxnReply {
            header: Some(self.header(member)),
            applied,
            responses: replies,
        }
    }
}

struct State {
    ledger: Mutex<Ledger>,
    gates: HashMap<Vec<u8>, Kind>,
    entered: mpsc::Sender<Hold>,
}

#[derive(Clone)]
struct Membership(u64, Arc<State>);

#[tonic::async_trait]
impl Endpoint for Membership {
    type Input = MemberList;
    type Output = Members;
    const SERVICE: &'static str = "etcdserverpb.Cluster";
    const PATH: &'static str = "/etcdserverpb.Cluster/MemberList";

    async fn reply(&self, request: MemberList) -> Result<Members, Status> {
        assert!(request.linearizable);
        Ok(Members {
            header: Some(self.1.ledger.lock().unwrap().header(self.0)),
            members: VOTERS.map(|id| Member { id, learner: false }).into(),
        })
    }
}

#[derive(Clone)]
struct Catalog(u64, Arc<State>);

#[tonic::async_trait]
impl Endpoint for Catalog {
    type Input = Txn;
    type Output = TxnReply;
    const SERVICE: &'static str = "etcdserverpb.KV";
    const PATH: &'static str = "/etcdserverpb.KV/Txn";

    async fn reply(&self, request: Txn) -> Result<TxnReply, Status> {
        let state = &self.1;
        if let Some((key, kind)) = request
            .ops
            .iter()
            .filter_map(key_of)
            .find(|(key, _)| key.starts_with(OBJECT))
        {
            let key = key.to_vec();
            *state
                .ledger
                .lock()
                .unwrap()
                .seen
                .entry((key.clone(), kind))
                .or_default() += 1;
            if state.gates.get(&key) == Some(&kind) {
                let (release, next) = oneshot::channel();
                state
                    .entered
                    .try_send(Hold { key, kind, release })
                    .map_err(|_| Status::internal("unexpected burst of held voter calls"))?;
                match timeout(HOLD_LIMIT, next).await {
                    Ok(Ok(true)) => {}
                    Ok(_) => {
                        return Err(Status::unavailable(
                            "fixture withheld metadata acknowledgement",
                        ));
                    }
                    Err(_) => return Err(Status::deadline_exceeded("fixture voter gate expired")),
                }
            }
        }
        Ok(state.ledger.lock().unwrap().transact(self.0, request))
    }
}

pub(super) struct Lab {
    pub(super) config: PathBuf,
    state: Arc<State>,
    arrived: mpsc::Receiver<Hold>,
    _voters: JoinSet<()>,
}

impl Lab {
    pub(super) async fn start(
        root: &TestRoot,
        owners: [(u16, [u8; 32]); 3],
        gates: Vec<(Vec<u8>, Kind)>,
    ) -> Self {
        let mut listeners = Vec::new();
        for _ in VOTERS {
            listeners.push(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
        }
        let voter_ports =
            std::array::from_fn(|index| listeners[index].local_addr().unwrap().port());
        let config = configuration(
            voter_ports,
            owners.map(|(port, _)| port),
            owners.map(|(_, pin)| pin),
        );
        let path = root.path().join("burst.conf");
        fs::write(&path, &config).unwrap();

        let (entered, arrived) = mpsc::channel(LIVE * 2);
        let state = Arc::new(State {
            ledger: Mutex::new(Ledger {
                fingerprint: Sha256::digest(&config).into(),
                config: entry(CONFIG, config, 1),
                usage: entry(USAGE, usage(0), 1),
                receipts: HashMap::new(),
                seen: HashMap::new(),
            }),
            gates: gates.into_iter().collect(),
            entered,
        });
        let mut tasks = JoinSet::new();
        for (id, listener) in VOTERS.into_iter().zip(listeners) {
            let state = state.clone();
            tasks.spawn(async move {
                Server::builder()
                    .add_service(Unary(Membership(id, state.clone())))
                    .add_service(Unary(Catalog(id, state)))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
        }
        Self {
            config: path,
            state,
            arrived,
            _voters: tasks,
        }
    }

    pub(super) async fn held(&mut self, objects: &[Blob], kind: Kind) -> Vec<Hold> {
        let mut expected: BTreeSet<_> =
            objects.iter().map(|object| object.key.as_slice()).collect();
        let mut holds = Vec::with_capacity(expected.len());
        timeout(RPC, async {
            while !expected.is_empty() {
                let hold = self.arrived.recv().await.expect("voter control channel");
                assert_eq!(hold.kind, kind);
                assert!(
                    expected.remove(hold.key.as_slice()),
                    "unexpected or repeated held key"
                );
                holds.push(hold);
            }
        })
        .await
        .expect("all designated RPCs reached the voter without spilling");
        holds
    }

    pub(super) fn calls(&self, object: &Blob, kind: Kind) -> usize {
        self.state
            .ledger
            .lock()
            .unwrap()
            .seen
            .get(&(object.key.clone(), kind))
            .copied()
            .unwrap_or(0)
    }
}

//! Disposable read-only voter fixture for inventory cursor acceptance.
use super::api;
use super::*;
use prost::Message;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    convert::Infallible,
    fs,
    net::Ipv4Addr,
    path::PathBuf,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};
use tokio::{net::TcpListener, task::JoinSet};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, Service as HttpService, http},
    server::{Grpc, NamedService, UnaryService},
    transport::Server,
};
use tonic_prost::ProstCodec;

const CLUSTER: u64 = 71;
const VOTERS: [u64; 3] = [91, 92, 93];
const CONFIG: &[u8] = b"/forge/v1/config";
const USAGE: &[u8] = b"/forge/v1/usage";
const OBJECTS: &[u8] = b"/forge/v1/b/";
const ACTIONS: &[u8] = b"/forge/v1/a/";
const MEMBERS: &str = "/etcdserverpb.Cluster/MemberList";
const TXN: &str = "/etcdserverpb.KV/Txn";

#[derive(Clone, Message)]
struct Header {
    #[prost(uint64, tag = "1")]
    cluster: u64,
    #[prost(uint64, tag = "2")]
    member: u64,
    #[prost(int64, tag = "3")]
    revision: i64,
    #[prost(uint64, tag = "4")]
    term: u64,
}

#[derive(Clone, Message)]
struct MemberList {
    #[prost(bool, tag = "1")]
    linearizable: bool,
}

#[derive(Clone, Message)]
struct Member {
    #[prost(uint64, tag = "1")]
    id: u64,
}

#[derive(Clone, Message)]
struct Members {
    #[prost(message, optional, tag = "1")]
    header: Option<Header>,
    #[prost(message, repeated, tag = "2")]
    members: Vec<Member>,
}

#[derive(Clone, Message)]
struct Range {
    #[prost(bytes, tag = "1")]
    key: Vec<u8>,
    #[prost(bytes, tag = "2")]
    end: Vec<u8>,
    #[prost(int64, tag = "3")]
    limit: i64,
    #[prost(int64, tag = "4")]
    revision: i64,
    #[prost(int32, tag = "5")]
    order: i32,
}

#[derive(Clone, Message)]
struct Operation {
    #[prost(message, optional, tag = "1")]
    get: Option<Range>,
}

#[derive(Clone, Message)]
struct Transaction {
    #[prost(bytes, repeated, tag = "1")]
    comparisons: Vec<Vec<u8>>,
    #[prost(bytes, repeated, tag = "2")]
    success: Vec<Vec<u8>>,
    #[prost(bytes, repeated, tag = "3")]
    failure: Vec<Vec<u8>>,
}

#[derive(Clone, Message)]
struct Entry {
    #[prost(bytes, tag = "1")]
    key: Vec<u8>,
    #[prost(int64, tag = "2")]
    created: i64,
    #[prost(int64, tag = "3")]
    revision: i64,
    #[prost(int64, tag = "4")]
    version: i64,
    #[prost(bytes, tag = "5")]
    value: Vec<u8>,
}

#[derive(Clone, Message)]
struct Read {
    #[prost(message, repeated, tag = "2")]
    rows: Vec<Entry>,
    #[prost(bool, tag = "3")]
    more: bool,
    #[prost(int64, tag = "4")]
    count: i64,
}

#[derive(Clone, Message)]
struct Reply {
    #[prost(message, optional, tag = "1")]
    read: Option<Read>,
}

#[derive(Clone, Message)]
struct TransactionReply {
    #[prost(message, optional, tag = "1")]
    header: Option<Header>,
    #[prost(bool, tag = "2")]
    applied: bool,
    #[prost(message, repeated, tag = "3")]
    responses: Vec<Reply>,
}

fn digest_key(prefix: &[u8], digest: [u8; 32], size: u64) -> Vec<u8> {
    [prefix, &digest, &size.to_be_bytes()].concat()
}

fn seal(key: &[u8], payload: &[u8]) -> Vec<u8> {
    let sum = Sha256::new()
        .chain_update(b"forge-catalog-record\0\x01")
        .chain_update((key.len() as u64).to_be_bytes())
        .chain_update(key)
        .chain_update((payload.len() as u64).to_be_bytes())
        .chain_update(payload)
        .finalize();
    [&[1], &sum[..], payload].concat()
}

fn action_row(input: [u8; 32], output: &[u8], revision: i64, version: i64) -> Entry {
    let key = digest_key(ACTIONS, input, 128);
    let payload = api::ActionResult {
        execution_metadata: Some(api::ExecutedActionMetadata {
            worker: String::from_utf8(output.to_vec()).unwrap(),
            ..Default::default()
        }),
        ..Default::default()
    }
    .encode_to_vec();
    Entry {
        value: seal(&key, &payload),
        key,
        created: 6,
        revision,
        version,
    }
}

struct State {
    config: Vec<u8>,
    current: i64,
    compact_through: i64,
    rows: BTreeMap<Vec<u8>, Vec<Entry>>,
}

impl State {
    fn add(&mut self, row: Entry) {
        self.rows.entry(row.key.clone()).or_default().push(row);
    }

    fn at(&self, key: &[u8], revision: i64) -> Option<Entry> {
        self.rows
            .get(key)?
            .iter()
            .rev()
            .find(|row| row.revision <= revision)
            .cloned()
    }

    fn usage(&mut self, receipts: u64, actions: u64, action_bytes: u64) {
        let key = USAGE.to_vec();
        let payload = [receipts, actions, action_bytes]
            .into_iter()
            .flat_map(u64::to_be_bytes)
            .collect::<Vec<_>>();
        let prior = self.rows.get(&key).and_then(|rows| rows.last());
        self.add(Entry {
            key: key.clone(),
            created: 1,
            revision: self.current,
            version: prior.map_or(1, |row| row.version + 1),
            value: seal(&key, &payload),
        });
    }

    fn range(&self, request: &Range, cut: i64) -> Read {
        let is_range = !request.end.is_empty();
        // A historical inventory page must apply LIMIT in natural key
        // order. An explicit sort would materialize the remaining suffix.
        assert_eq!(request.order, 0);
        if is_range {
            assert!(request.revision > 0);
            assert!((1..=64).contains(&request.limit));
        }
        let all: Vec<_> = self
            .rows
            .keys()
            .filter(|key| {
                if is_range {
                    key.as_slice() >= request.key.as_slice()
                        && key.as_slice() < request.end.as_slice()
                } else {
                    key.as_slice() == request.key.as_slice()
                }
            })
            .filter_map(|key| self.at(key, cut))
            .collect();
        let count = all.len() as i64;
        let rows = all
            .into_iter()
            .take(if is_range {
                request.limit.max(0) as usize
            } else {
                1
            })
            .collect::<Vec<_>>();
        Read {
            more: is_range && count > request.limit,
            count,
            rows,
        }
    }
}

#[derive(Clone)]
struct Endpoint<const KV: bool>(u64, Arc<Mutex<State>>);

impl<const KV: bool> NamedService for Endpoint<KV> {
    const NAME: &'static str = if KV {
        "etcdserverpb.KV"
    } else {
        "etcdserverpb.Cluster"
    };
}

impl UnaryService<MemberList> for Endpoint<false> {
    type Response = Members;
    type Future = BoxFuture<Response<Members>, Status>;

    fn call(&mut self, request: Request<MemberList>) -> Self::Future {
        let state = self.1.lock().unwrap();
        assert!(request.into_inner().linearizable);
        let reply = Members {
            header: Some(Header {
                cluster: CLUSTER,
                member: self.0,
                revision: state.current,
                term: 1,
            }),
            members: VOTERS.map(|id| Member { id }).into(),
        };
        Box::pin(async move { Ok(Response::new(reply)) })
    }
}

impl UnaryService<Transaction> for Endpoint<true> {
    type Response = TransactionReply;
    type Future = BoxFuture<Response<TransactionReply>, Status>;

    fn call(&mut self, request: Request<Transaction>) -> Self::Future {
        let state = self.1.lock().unwrap();
        let txn = request.into_inner();
        assert!(txn.failure.is_empty());
        let cut = state.current;
        let mut responses = Vec::with_capacity(txn.success.len());
        for operation in txn.success {
            let request = Operation::decode(operation.as_slice())
                .expect("read transaction has valid operation")
                .get
                .expect("read transaction operation is a range");
            let revision = if request.revision == 0 {
                cut
            } else {
                request.revision
            };
            if revision <= state.compact_through {
                return Box::pin(async {
                    Err(Status::out_of_range(
                        "etcdserver: mvcc: required revision has been compacted",
                    ))
                });
            }
            let page = state.range(&request, revision);
            responses.push(Reply { read: Some(page) });
        }
        let reply = TransactionReply {
            header: Some(Header {
                cluster: CLUSTER,
                member: self.0,
                revision: cut,
                term: 1,
            }),
            applied: true,
            responses,
        };
        Box::pin(async move { Ok(Response::new(reply)) })
    }
}

impl<const KV: bool> HttpService<http::Request<Body>> for Endpoint<KV> {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let (id, state) = (self.0, self.1.clone());
        Box::pin(async move {
            let response = match (KV, request.uri().path()) {
                (true, TXN) => {
                    Grpc::new(ProstCodec::<TransactionReply, Transaction>::default())
                        .max_decoding_message_size(1 << 20)
                        .unary(Endpoint::<true>(id, state), request)
                        .await
                }
                (false, MEMBERS) => {
                    Grpc::new(ProstCodec::<Members, MemberList>::default())
                        .max_decoding_message_size(128)
                        .unary(Endpoint::<false>(id, state), request)
                        .await
                }
                _ => Status::unimplemented("unexpected fixture RPC").into_http(),
            };
            Ok(response)
        })
    }
}

pub(super) struct Lab {
    pub(super) config: PathBuf,
    state: Arc<Mutex<State>>,
    tasks: JoinSet<()>,
}

impl Lab {
    pub(super) async fn start(root: &TestRoot) -> Self {
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
        }
        let ports = listeners
            .iter()
            .map(|listener| listener.local_addr().unwrap().port())
            .collect::<Vec<_>>();
        let [a, b, c]: [u16; 3] = ports.try_into().unwrap();
        let config = configuration([a, b, c]);
        let fingerprint: [u8; 32] = Sha256::digest(&config).into();
        let config_path = root.path().join("inventory.conf");
        fs::write(&config_path, &config).unwrap();

        let mut state = State {
            config: config.clone(),
            current: 10,
            compact_through: 0,
            rows: BTreeMap::new(),
        };
        state.add(Entry {
            key: CONFIG.to_vec(),
            value: config,
            created: 1,
            revision: 1,
            version: 1,
        });
        for byte in 0..65_u8 {
            let key = digest_key(OBJECTS, [byte; 32], 100 + u64::from(byte));
            state.add(Entry {
                value: seal(&key, &fingerprint),
                key,
                created: 6,
                revision: 6,
                version: 1,
            });
        }
        let first = action_row([0x41; 32], b"PRIVATE-OLD-ALPHA", 6, 1);
        let second = action_row([0x42; 32], b"PRIVATE-OLD-BRAVO", 6, 1);
        let action_bytes = first.value.len() as u64 - 33 + second.value.len() as u64 - 33;
        state.add(first);
        state.add(second);
        state.usage(65, 2, action_bytes);

        let state = Arc::new(Mutex::new(state));
        let mut tasks = JoinSet::new();
        for (id, listener) in VOTERS.into_iter().zip(listeners) {
            let state = state.clone();
            tasks.spawn(async move {
                Server::builder()
                    .add_service(Endpoint::<false>(id, state.clone()))
                    .add_service(Endpoint::<true>(id, state))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
        }
        Self {
            config: config_path,
            state,
            tasks,
        }
    }

    pub(super) fn advance(&self) {
        let mut state = self.state.lock().unwrap();
        state.current = 11;
        state.add(action_row([0x42; 32], b"PRIVATE-NEW-BRAVO-LONGER", 11, 2));
        let new_receipt = digest_key(OBJECTS, [0xff; 32], 999);
        let fingerprint = Sha256::digest(&state.config);
        state.add(Entry {
            value: seal(&new_receipt, &fingerprint),
            key: new_receipt,
            created: 11,
            revision: 11,
            version: 1,
        });
        let action_bytes = state
            .rows
            .values()
            .filter_map(|rows| rows.iter().rev().find(|row| row.revision <= 11))
            .filter(|row| row.key.starts_with(ACTIONS))
            .map(|row| row.value.len() as u64 - 33)
            .sum();
        state.usage(66, 2, action_bytes);
    }

    pub(super) fn compact_through(&self, revision: i64) {
        self.state.lock().unwrap().compact_through = revision;
    }

    pub(super) async fn shutdown(mut self) {
        self.tasks.shutdown().await;
    }
}

fn configuration(voters: [u16; 3]) -> Vec<u8> {
    let mut bytes = b"forge-catalog-config-v1\0".to_vec();
    bytes.extend(CLUSTER.to_le_bytes());
    bytes.extend(1_u64.to_le_bytes());
    for (id, port) in VOTERS.into_iter().zip(voters) {
        bytes.extend(id.to_le_bytes());
        bytes.extend(port.to_le_bytes());
    }
    bytes.push(1);
    for (slot, pin) in [[0x91; 32], [0x92; 32], [0x93; 32]].into_iter().enumerate() {
        bytes.extend((20_001 + slot as u16).to_le_bytes());
        bytes.extend(pin);
    }
    let checksum = Sha256::digest(&bytes);
    bytes.extend(checksum);
    bytes
}

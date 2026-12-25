//! Read-only etcd wire fixture. The test controls each visible row.
use super::*;
use prost::Message;
use std::{
    collections::BTreeMap,
    convert::Infallible,
    sync::Mutex,
    task::{Context, Poll},
};
use tokio::{net::TcpListener, task::JoinSet};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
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
const DEBT: &[u8] = b"/forge/v1/debt";
const TICKET: &[u8] = b"/forge/v1/d/";
const OBJECT: &[u8] = b"/forge/v1/b/";
const ACTION_ROW: &[u8] = b"/forge/v1/a/";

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
struct Txn {
    #[prost(message, repeated, tag = "1")]
    guards: Vec<Guard>,
    #[prost(message, repeated, tag = "2")]
    reads: Vec<Operation>,
    #[prost(bytes, repeated, tag = "3")]
    failure: Vec<Vec<u8>>,
}

#[derive(Clone, Message)]
struct Guard {
    #[prost(int32, tag = "1")]
    result: i32,
    #[prost(int32, tag = "2")]
    target: i32,
    #[prost(bytes, tag = "3")]
    key: Vec<u8>,
    #[prost(int64, optional, tag = "4")]
    version: Option<i64>,
    #[prost(int64, optional, tag = "6")]
    modified: Option<i64>,
    #[prost(bytes, optional, tag = "7")]
    value: Option<Vec<u8>>,
}

#[derive(Clone, Message)]
struct Operation {
    #[prost(message, optional, tag = "1")]
    get: Option<Range>,
}

#[derive(Clone, Message)]
struct Range {
    #[prost(bytes, tag = "1")]
    key: Vec<u8>,
    #[prost(bytes, tag = "2")]
    end: Vec<u8>,
    #[prost(int64, tag = "3")]
    limit: i64,
    #[prost(int32, tag = "5")]
    order: i32,
}

#[derive(Clone, Message)]
struct Row {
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
    rows: Vec<Row>,
    #[prost(int64, tag = "4")]
    count: i64,
}

#[derive(Clone, Message)]
struct Reply {
    #[prost(message, optional, tag = "1")]
    read: Option<Read>,
}

#[derive(Clone, Message)]
struct TxnReply {
    #[prost(message, optional, tag = "1")]
    header: Option<Header>,
    #[prost(bool, tag = "2")]
    applied: bool,
    #[prost(message, repeated, tag = "3")]
    replies: Vec<Reply>,
}

fn digest_key(prefix: &[u8], bytes: &[u8]) -> Vec<u8> {
    [
        prefix,
        &Sha256::digest(bytes),
        &(bytes.len() as u64).to_be_bytes(),
    ]
    .concat()
}

fn seal(key: &[u8], payload: &[u8]) -> Vec<u8> {
    let checksum = Sha256::new()
        .chain_update(b"forge-catalog-record\0\x01")
        .chain_update((key.len() as u64).to_be_bytes())
        .chain_update(key)
        .chain_update((payload.len() as u64).to_be_bytes())
        .chain_update(payload)
        .finalize();
    [&[1], &checksum[..], payload].concat()
}

#[derive(Default)]
struct State {
    offline: bool,
    revision: i64,
    rows: BTreeMap<Vec<u8>, Row>,
    mutations: usize,
}

impl State {
    fn row(&mut self, key: &[u8], value: Vec<u8>) {
        let old = self.rows.get(key);
        self.rows.insert(
            key.to_vec(),
            Row {
                key: key.to_vec(),
                created: old.map_or(self.revision, |row| row.created),
                revision: self.revision,
                version: old.map_or(1, |row| row.version + 1),
                value,
            },
        );
    }

    fn usage(&mut self, objects: u64) {
        let size = action().encoded_len() as u64;
        let bytes = [
            objects.to_be_bytes(),
            1u64.to_be_bytes(),
            size.to_be_bytes(),
        ]
        .concat();
        self.row(USAGE, seal(USAGE, &bytes));
    }

    fn header(&self, member: u64) -> Header {
        Header {
            cluster: CLUSTER,
            member,
            revision: self.revision,
            term: 1,
        }
    }

    fn transact(&mut self, member: u64, txn: Txn) -> Result<TxnReply, Status> {
        if txn.reads.iter().any(|op| op.get.is_none()) {
            self.mutations += 1;
            return Err(Status::invalid_argument("fixture is read-only"));
        }
        if self.offline {
            return Err(Status::unavailable("fixture quorum unavailable"));
        }
        let [guard] = txn.guards.as_slice() else {
            return Err(Status::invalid_argument(
                "expected exactly one CONFIG guard",
            ));
        };
        assert_eq!(guard.key, CONFIG);
        assert!(txn.failure.is_empty() && (1..=5).contains(&txn.reads.len()));
        let config = &self.rows[CONFIG];
        let applied = match (guard.result, guard.target) {
            (0, 3) => guard.value.as_ref() == Some(&config.value),
            (0, 2) => guard.modified == Some(config.revision),
            (1, 0) => guard.version == Some(0),
            _ => panic!("unexpected CONFIG guard: {guard:?}"),
        };
        let mut replies = Vec::new();
        if applied {
            for get in txn.reads.into_iter().map(|op| op.get.unwrap()) {
                let rows: Vec<_> = if get.end.is_empty() {
                    assert_eq!((get.limit, get.order), (0, 0));
                    assert!(
                        [CONFIG, USAGE, DEBT].contains(&get.key.as_slice())
                            || [OBJECT, ACTION_ROW, TICKET]
                                .iter()
                                .any(|prefix| get.key.starts_with(prefix)
                                    && get.key.len() == prefix.len() + 40)
                    );
                    self.rows.get(&get.key).cloned().into_iter().collect()
                } else {
                    assert_eq!(get.key, TICKET);
                    assert_eq!(get.end, b"/forge/v1/d0");
                    assert!(get.limit > 0 && get.order == 1);
                    self.rows
                        .range(get.key..get.end)
                        .map(|(_, row)| row.clone())
                        .collect()
                };
                replies.push(Reply {
                    read: Some(Read {
                        count: rows.len() as i64,
                        rows,
                    }),
                });
            }
        }
        Ok(TxnReply {
            header: Some(self.header(member)),
            applied,
            replies,
        })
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
        let response = Members {
            header: Some(state.header(self.0)),
            members: VOTERS.map(|id| Member { id }).into(),
        };
        Box::pin(async move { Ok(Response::new(response)) })
    }
}

impl UnaryService<Txn> for Endpoint<true> {
    type Response = TxnReply;
    type Future = BoxFuture<Response<TxnReply>, Status>;

    fn call(&mut self, request: Request<Txn>) -> Self::Future {
        let reply = self
            .1
            .lock()
            .unwrap()
            .transact(self.0, request.into_inner());
        Box::pin(async move { reply.map(Response::new) })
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
                (true, "/etcdserverpb.KV/Txn") => {
                    Grpc::new(ProstCodec::<TxnReply, Txn>::default())
                        .max_decoding_message_size(4096)
                        .unary(Endpoint::<true>(id, state), request)
                        .await
                }
                (false, "/etcdserverpb.Cluster/MemberList") => {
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
    state: Arc<Mutex<State>>,
    pub(super) config: PathBuf,
    fingerprint: [u8; 32],
    tasks: JoinSet<()>,
}

impl Lab {
    pub(super) async fn start(root: &TestRoot, owners: [(u16, [u8; 32]); 3]) -> Self {
        let mut config = b"forge-catalog-config-2a\0".to_vec();
        config.extend(CLUSTER.to_le_bytes());
        config.extend(1u64.to_le_bytes());
        let mut listeners = Vec::new();
        for id in VOTERS {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            config.extend(id.to_le_bytes());
            config.extend(listener.local_addr().unwrap().port().to_le_bytes());
            listeners.push(listener);
        }
        config.push(1);
        for (port, pin) in owners {
            config.extend(port.to_le_bytes());
            config.extend(pin);
        }
        config.extend(Sha256::digest(&config));
        let fingerprint: [u8; 32] = Sha256::digest(&config).into();
        let path = root.path().join("catalog.conf");
        fs::write(&path, &config).unwrap();

        let mut state = State {
            revision: 1,
            ..State::default()
        };
        state.row(CONFIG, config);
        state.row(USAGE, seal(USAGE, &[0; 24]));
        state.row(DEBT, seal(DEBT, &0u64.to_be_bytes()));
        state.revision += 1;
        for bytes in [WARM_BATCH, WARM_STREAM, PARTIAL] {
            let key = digest_key(OBJECT, bytes);
            state.row(&key, seal(&key, &fingerprint));
        }
        let key = digest_key(ACTION_ROW, ACTION);
        state.row(&key, seal(&key, &action().encode_to_vec()));
        state.usage(3);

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
            state,
            config: path,
            fingerprint,
            tasks,
        }
    }

    pub(super) fn offline(&self, offline: bool) {
        self.state.lock().unwrap().offline = offline;
    }

    pub(super) fn remove_receipt(&self, bytes: &[u8]) {
        let mut state = self.state.lock().unwrap();
        assert!(state.rows.remove(&digest_key(OBJECT, bytes)).is_some());
        state.revision += 1;
        state.usage(2);
    }

    pub(super) fn repair_ticket(&self, bytes: &[u8]) {
        let mut state = self.state.lock().unwrap();
        state.revision += 1;
        let key = digest_key(TICKET, bytes);
        state.row(&key, seal(&key, &self.fingerprint));
        state.row(DEBT, seal(DEBT, &1u64.to_be_bytes()));
        state.usage(2);
    }

    pub(super) fn rewrite_config(&self) {
        let mut state = self.state.lock().unwrap();
        let bytes = state.rows[CONFIG].value.clone();
        state.revision += 1;
        state.row(CONFIG, bytes);
    }

    pub(super) async fn shutdown(mut self) {
        self.tasks.shutdown().await;
        assert_eq!(
            self.state.lock().unwrap().mutations,
            0,
            "router tried to mutate catalog"
        );
    }
}

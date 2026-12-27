//! Keep the voter and owner outcomes independent. The fixture starts with
//! an existing action, CAS receipt and old repair ticket on one CONFIG.
use super::*;
use crate::{
    api::{self, action_cache_server::ActionCache},
    cas_dir::Dir,
    frontend::{
        cluster::catalog::{
            Config, base_router,
            wire::{Header, Read, Reply, RequestOp, ResponseOp, TxnReply, Written},
        },
        spool_lease::SpoolLease,
    },
    incoming::REPLICA,
    wire::google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use prost::{Message as _, bytes::Bytes};
use std::{
    collections::BTreeMap,
    convert::Infallible,
    future::{Ready, ready},
    net::Ipv4Addr,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpSocket},
    task::JoinSet,
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Request, Response,
    body::Body,
    codegen::{BoxFuture, BoxStream, Service, http},
    server::{Grpc, NamedService, UnaryService},
    transport::Server,
};

const VOTERS: [u64; 3] = [11, 12, 13];
const ACTION: Key = [9; 32];
const FILE: &[u8] = b"compiled artifact";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
    None,
    LoseAuthorityAfterRenewal,
    LoseRenewalReply,
    Busy,
}

// Decode etcd predicates independently so a missing comparison cannot be
// papered over by selecting a response based on the RPC number.
#[derive(Clone, prost::Message)]
struct Predicate {
    #[prost(int32, tag = "1")]
    result: i32,
    #[prost(int32, tag = "2")]
    target: i32,
    #[prost(bytes = "vec", tag = "3")]
    key: Vec<u8>,
    #[prost(int64, optional, tag = "4")]
    version: Option<i64>,
    #[prost(int64, optional, tag = "6")]
    revision: Option<i64>,
    #[prost(bytes = "vec", optional, tag = "7")]
    value: Option<Vec<u8>>,
}

impl Predicate {
    fn accepts(&self, row: Option<&Entry>) -> bool {
        match (
            self.result,
            self.target,
            self.version,
            self.revision,
            &self.value,
        ) {
            (0, 0, Some(n), None, None) => row.map_or(0, |row| row.version) == n,
            (1, 0, Some(0), None, None) => row.is_some(),
            (0, 2, None, Some(n), None) => row.map_or(0, |row| row.revision) == n,
            (0, 3, None, None, Some(value)) => row.is_some_and(|row| row.value == *value),
            _ => panic!("unexpected test compare {self:?}"),
        }
    }
}

struct Ledger {
    rows: BTreeMap<Vec<u8>, Entry>,
    revision: i64,
    ticket: Vec<u8>,
    action: Vec<u8>,
    fault: Fault,
    debt_attempts: usize,
    action_attempts: usize,
    unavailable_reads: usize,
    fenced: bool,
}

impl Ledger {
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
        let before = self.rows.get(&key);
        let row = Entry {
            key: key.clone(),
            created: before.map_or(self.revision, |row| row.created),
            revision: self.revision,
            version: before.map_or(1, |row| row.version + 1),
            value,
            lease: 0,
        };
        self.rows.insert(key, row);
    }

    fn transact(&mut self, slot: usize, request: Txn) -> Result<TxnReply, Status> {
        let writes = |key: &[u8]| {
            request
                .ops
                .iter()
                .any(|op| matches!(&op.op, Some(RequestOp::Put(put)) if put.key == key))
        };
        let renewal = writes(&self.ticket);
        let action = writes(&self.action);
        assert!(
            !(renewal && action),
            "the action must follow confirmed repair debt"
        );
        self.debt_attempts += usize::from(renewal);
        self.action_attempts += usize::from(action);
        assert!(self.debt_attempts <= RETRIES + 2 && self.action_attempts <= 2);
        if self.fenced {
            self.unavailable_reads += usize::from(!renewal && !action);
            return Err(Status::unavailable(
                "fixture lost voter quorum after ticket renewal",
            ));
        }
        let conditions: Vec<_> = request
            .conditions
            .iter()
            .map(|condition| Predicate::decode(condition.encode_to_vec().as_slice()).unwrap())
            .collect();
        if renewal && self.fault != Fault::None {
            assert!(
                conditions
                    .iter()
                    .any(|c| c.key == CONFIG && c.revision == Some(self.rows[CONFIG].revision))
            );
            assert!(
                conditions.iter().any(|c| c.key == self.ticket
                    && c.revision == Some(self.rows[&self.ticket].revision))
            );
        }
        if renewal && self.fault == Fault::Busy {
            let usage = self.rows[USAGE_KEY].value.clone();
            self.revision += 1;
            self.put(USAGE_KEY.to_vec(), usage);
        }
        let applied = conditions.iter().all(|c| c.accepts(self.rows.get(&c.key)));
        let ops = if applied {
            request.ops
        } else {
            request.failure
        };
        if applied
            && ops
                .iter()
                .any(|op| matches!(op.op, Some(RequestOp::Put(_))))
        {
            self.revision += 1;
        }
        let responses = ops
            .into_iter()
            .map(|op| Reply {
                op: Some(match op.op.unwrap() {
                    RequestOp::Get(get) => {
                        assert!(get.end.is_empty() && get.limit == 0 && get.revision == 0);
                        let rows: Vec<_> = self.rows.get(&get.key).cloned().into_iter().collect();
                        ResponseOp::Read(Read {
                            count: rows.len() as i64,
                            rows,
                            more: false,
                        })
                    }
                    RequestOp::Put(put) if applied => {
                        self.put(put.key, put.value);
                        ResponseOp::Written(Written {})
                    }
                    _ => panic!("unexpected mutation in degraded action fixture"),
                }),
            })
            .collect();
        if renewal && applied {
            match self.fault {
                Fault::LoseRenewalReply => {
                    self.fault = Fault::None;
                    return Err(Status::unavailable(
                        "fixture lost reply after durable renewal",
                    ));
                }
                Fault::LoseAuthorityAfterRenewal => self.fenced = true,
                Fault::None | Fault::Busy => {}
            }
        }
        Ok(TxnReply {
            header: Some(Header {
                cluster: 101,
                member: VOTERS[slot],
                revision: self.revision,
                term: 1,
            }),
            applied,
            responses,
        })
    }
}

#[derive(Clone)]
struct Voter {
    slot: usize,
    ledger: Arc<Mutex<Ledger>>,
}

impl NamedService for Voter {
    const NAME: &'static str = "etcdserverpb.KV";
}

impl UnaryService<Txn> for Voter {
    type Response = TxnReply;
    type Future = Ready<Result<Response<TxnReply>, Status>>;

    fn call(&mut self, request: Request<Txn>) -> Self::Future {
        ready(
            self.ledger
                .lock()
                .unwrap()
                .transact(self.slot, request.into_inner())
                .map(Response::new),
        )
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
            let mut grpc =
                Grpc::new(tonic_prost::ProstCodec::default()).max_decoding_message_size(128 << 10);
            Ok(grpc.unary(voter, request).await)
        })
    }
}

struct Owner {
    slot: usize,
    reads: Arc<Mutex<[usize; 2]>>,
    resource: String,
}

#[tonic::async_trait]
impl ByteStream for Owner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let id = [1 + self.slot as u8; 32];
        assert_eq!(
            request.metadata().get(REPLICA).unwrap().as_encoded_bytes(),
            large_member_pin(&member_header(&id)).as_bytes(),
        );
        let request = request.into_inner();
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        assert_eq!(request.resource_name, self.resource);
        let mut reads = self.reads.lock().unwrap();
        reads[self.slot] += 1;
        assert_eq!(reads[self.slot], 1, "owner proof was unexpectedly replayed");
        let reply = ReadResponse {
            data: Bytes::from_static(FILE),
        };
        Ok(Response::new(Box::pin(tokio_stream::iter([Ok(reply)]))))
    }
}

async fn exercise(fault: Fault) {
    async fn listener() -> TcpListener {
        TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap()
    }
    let voters = [listener().await, listener().await, listener().await];
    let owners = [listener().await, listener().await];
    let endpoints = voters
        .each_ref()
        .map(|voter| voter.local_addr().unwrap().port());
    // Reserve the third owner address without listening. The fresh TCP
    // connection is refused even if other tests are binding new ports.
    let absent = TcpSocket::new_v4().unwrap();
    absent.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
    let [a, b] = owners
        .each_ref()
        .map(|owner| owner.local_addr().unwrap().port());
    let config = Config {
        cluster_id: 101,
        member_ids: VOTERS,
        endpoints,
        groups: vec![[a, b, absent.local_addr().unwrap().port()]],
        two_copy: true,
        striped: false,
        members: Members {
            large: true,
            ids: vec![[1; 32], [2; 32], [3; 32]],
            generation: 1,
            added: Vec::new(),
        },
    };
    let mut catalog = Catalog::new(&config).unwrap();
    catalog.allow_degraded_actions = true;
    let hash = Sha256::digest(FILE);
    let blob = (hash.into(), FILE.len() as u64);
    let receipt = record::object_key(blob.0, blob.1);
    let ticket = record::ticket(blob.0, blob.1);
    let action = record::action_key(ACTION, 0);
    let action_digest = api::Digest {
        hash: "09".repeat(32),
        size_bytes: 0,
    };
    let prior = api::ActionResult {
        exit_code: 17,
        ..Default::default()
    }
    .encode_to_vec();

    let mut state = Ledger {
        rows: BTreeMap::new(),
        revision: 1,
        action: action.clone(),
        ticket: ticket.clone(),
        fault: Fault::None,
        debt_attempts: 0,
        action_attempts: 0,
        unavailable_reads: 0,
        fenced: false,
    };
    state.put(CONFIG.to_vec(), catalog.config.clone());
    state.put(USAGE_KEY.to_vec(), record::Usage::default().encode());
    state.put(record::DEBT_COUNT.to_vec(), record::count_bytes(0));
    let ledger = Arc::new(Mutex::new(state));
    let mut servers = JoinSet::new();
    for (slot, listener) in voters.into_iter().enumerate() {
        let voter = Voter {
            slot,
            ledger: ledger.clone(),
        };
        servers.spawn(async move {
            Server::builder()
                .add_service(voter)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap()
        });
    }
    let reads = Arc::new(Mutex::new([0; 2]));
    for (slot, listener) in owners.into_iter().enumerate() {
        let owner = Owner {
            slot,
            reads: reads.clone(),
            resource: format!("blobs/{hash:x}/{}", blob.1),
        };
        servers.spawn(async move {
            Server::builder()
                .add_service(ByteStreamServer::new(owner))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap()
        });
    }

    let catalog = Arc::new(catalog);
    let active = catalog.snapshot(&[]).await.unwrap().epoch;
    let pins: Vec<_> = config
        .members
        .ids
        .iter()
        .map(|id| large_member_pin(&member_header(id)))
        .collect();
    catalog.publish(&[blob]).await.unwrap();
    catalog
        .enqueue_repairs_from_at(&pins, 0, active.revision, &[blob])
        .await
        .unwrap();
    assert!(
        catalog
            .put_action_at(ACTION, 0, &prior, Some(active.revision))
            .await
            .unwrap()
    );
    let (old_receipt, old_ticket, old_action, old_usage) = {
        let mut state = ledger.lock().unwrap();
        assert_eq!((state.debt_attempts, state.action_attempts), (1, 1));
        state.fault = fault;
        (
            state.rows[&receipt].clone(),
            state.rows[&ticket].clone(),
            state.rows[&action].clone(),
            state.rows[USAGE_KEY].value.clone(),
        )
    };

    let dir = Dir::new();
    let mut router = base_router(catalog).unwrap();
    router.spool = Some(SpoolLease::open(&dir.0, 2, 256 << 20).unwrap());
    let error = router
        .update_action_result(Request::new(api::UpdateActionResultRequest {
            action_digest: Some(action_digest),
            action_result: Some(api::ActionResult {
                output_files: vec![api::OutputFile {
                    path: "artifact".into(),
                    digest: Some(api::Digest {
                        hash: format!("{hash:x}"),
                        size_bytes: blob.1 as i64,
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    let expected = if fault == Fault::Busy {
        Code::Aborted
    } else {
        Code::Unavailable
    };
    assert_eq!(error.code(), expected, "{fault:?}: {error}");
    assert_eq!(*reads.lock().unwrap(), [1, 1], "{fault:?}");
    let state = ledger.lock().unwrap();
    assert_eq!(state.rows[CONFIG].revision, active.revision);
    assert_eq!(
        state.rows[&receipt].encode_to_vec(),
        old_receipt.encode_to_vec()
    );
    assert_eq!(
        state.rows[&action].encode_to_vec(),
        old_action.encode_to_vec()
    );
    assert_eq!(state.rows[USAGE_KEY].value, old_usage);
    assert_eq!(state.rows[record::DEBT_COUNT].value, record::count_bytes(1));
    assert_eq!(state.action_attempts, 1, "fault reached action mutation");
    let current_ticket = &state.rows[&ticket];
    assert_eq!(current_ticket.created, old_ticket.created);
    assert_eq!(current_ticket.value, old_ticket.value);
    if fault == Fault::Busy {
        assert_eq!(state.debt_attempts, 1 + RETRIES);
        assert_eq!(current_ticket.revision, old_ticket.revision);
        assert_eq!(current_ticket.version, old_ticket.version);
    } else {
        assert_eq!(state.debt_attempts, 2, "renewal was replayed");
        assert!(current_ticket.revision > old_ticket.revision);
        assert_eq!(current_ticket.version, old_ticket.version + 1);
    }
    if fault == Fault::LoseAuthorityAfterRenewal {
        assert!(
            state.unavailable_reads > 0,
            "post-renewal fence was never checked"
        );
    }
}

#[tokio::test]
async fn degraded_update_fails_closed_after_durable_renewal_if_authority_is_lost() {
    timeout(
        Duration::from_secs(12),
        exercise(Fault::LoseAuthorityAfterRenewal),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn ambiguous_ticket_renewal_does_not_publish_or_replay() {
    timeout(Duration::from_secs(12), exercise(Fault::LoseRenewalReply))
        .await
        .unwrap();
}

#[tokio::test]
async fn busy_debt_accounting_does_not_publish_or_consume_another_owner_proof() {
    timeout(Duration::from_secs(12), exercise(Fault::Busy))
        .await
        .unwrap();
}

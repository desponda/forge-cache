use super::*;
use hyper::{Request, Response};
use std::{
    convert::Infallible,
    future::{Future, Ready, ready},
    net::Ipv4Addr,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};
use tokio::{net::TcpListener, task::JoinSet};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    body::Body,
    codegen::BoxFuture,
    server::{NamedService, ServerStreamingService},
    transport::Server,
};
use tower::Service;

type Script = Vec<Result<TxnReply, Status>>;
type Requests = Arc<Mutex<[Vec<Txn>; 3]>>;

#[derive(Clone)]
struct Voter {
    index: usize,
    script: Script,
    observed: Requests,
}

impl NamedService for Voter {
    const NAME: &'static str = "etcdserverpb.KV";
}

impl Service<Request<Body>> for Voter {
    type Response = Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let voter = self.clone();
        Box::pin(async move {
            assert_eq!(request.uri().path(), "/etcdserverpb.KV/Txn");
            Ok(tonic::server::Grpc::new(ProstCodec::default())
                .max_decoding_message_size(4096)
                .server_streaming(voter, request)
                .await)
        })
    }
}

impl ServerStreamingService<Txn> for Voter {
    type Response = TxnReply;
    type ResponseStream = tokio_stream::Iter<std::vec::IntoIter<Result<TxnReply, Status>>>;
    type Future = Ready<Result<tonic::Response<Self::ResponseStream>, Status>>;

    fn call(&mut self, request: tonic::Request<Txn>) -> Self::Future {
        let mut observed = self.observed.lock().unwrap();
        let requests = &mut observed[self.index];
        assert!(requests.len() < 2, "unexpected transaction loop");
        requests.push(request.into_inner());
        ready(Ok(tonic::Response::new(tokio_stream::iter(
            std::mem::take(&mut self.script),
        ))))
    }
}

struct Fixture {
    client: Client,
    observed: Requests,
    _servers: JoinSet<Result<(), tonic::transport::Error>>,
}

impl Fixture {
    async fn start(script: Script) -> Self {
        let observed = Requests::default();
        let mut servers = JoinSet::new();
        let mut ports = [0; 3];
        for (index, port) in ports.iter_mut().enumerate() {
            let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = socket.local_addr().unwrap().port();
            let voter = Voter {
                index,
                script: if index == 0 {
                    script.clone()
                } else {
                    vec![Err(Status::unavailable("mutation sent to a second voter"))]
                },
                observed: observed.clone(),
            };
            servers.spawn(async move {
                Server::builder()
                    .add_service(voter)
                    .serve_with_incoming(TcpListenerStream::new(socket))
                    .await
            });
        }
        Self {
            client: Client::pinned(ports, CLUSTER, VOTERS),
            observed,
            _servers: servers,
        }
    }

    fn counts(&self) -> [usize; 3] {
        self.observed.lock().unwrap().each_ref().map(Vec::len)
    }
}

fn keys() -> [Vec<u8>; 2] {
    [
        record::object_key([8; 32], 17),
        record::object_key([9; 32], 19),
    ]
}

fn write_request() -> Txn {
    let [key, _] = keys();
    Txn {
        conditions: vec![
            Compare::revision(CONFIG, 11),
            Compare::revision(USAGE_KEY, 29),
            Compare::missing(&key),
        ],
        ops: vec![
            Op::put(key, b"receipt".to_vec()),
            Op::put(USAGE_KEY.to_vec(), b"usage".to_vec()),
        ],
        failure: Vec::new(),
    }
}

fn failure_reply() -> TxnReply {
    let [present, _] = keys();
    TxnReply {
        header: Some(header(VOTERS[0])),
        applied: false,
        responses: vec![
            read(Some(entry(&present, b"winning receipt"))),
            read(None),
            read(Some(entry(CONFIG, b"configuration"))),
            read(Some(entry(USAGE_KEY, b"winning usage"))),
        ],
    }
}

fn applied_reply() -> TxnReply {
    TxnReply {
        header: Some(header(VOTERS[0])),
        applied: true,
        responses: vec![written(), written()],
    }
}

// Check the etcd failure field number and operation encoding independently.
// Each contained RequestOp must be field 1 (Range), with only field 1 (key)
// serialized inside it. No range, historical revision or serializable flag.
#[derive(prost::Message)]
struct FailureWire {
    #[prost(bytes = "vec", repeated, tag = "3")]
    ranges: Vec<Vec<u8>>,
}

#[tokio::test]
async fn receipt_commit_returns_the_exact_linearizable_failure_cut_or_success() {
    let keys = keys();
    let voter = Fixture::start(vec![Ok(failure_reply())]).await;
    let cut = voter
        .client
        .commit_receipts(write_request(), &keys)
        .await
        .unwrap()
        .expect("definite compare loss must supply its read set");
    assert_eq!(cut.revision, REVISION);
    assert_eq!(cut.rows.len(), 4);
    assert_eq!(cut.rows[0].as_ref().unwrap().key, keys[0]);
    assert_eq!(cut.rows[0].as_ref().unwrap().value, b"winning receipt");
    assert!(cut.rows[1].is_none());
    assert_eq!(cut.rows[2].as_ref().unwrap().key, CONFIG);
    assert_eq!(cut.rows[3].as_ref().unwrap().key, USAGE_KEY);
    assert_eq!(cut.rows[3].as_ref().unwrap().value, b"winning usage");
    assert_eq!(voter.counts(), [1, 0, 0]);

    let request = voter.observed.lock().unwrap()[0][0].clone();
    let ranges = FailureWire::decode(request.encode_to_vec().as_slice())
        .unwrap()
        .ranges;
    let expected: Vec<_> = [keys[0].as_slice(), keys[1].as_slice(), CONFIG, USAGE_KEY]
        .into_iter()
        .map(|key| {
            let length = u8::try_from(key.len()).unwrap();
            assert!(length < 126);
            [vec![10, length + 2, 10, length], key.to_vec()].concat()
        })
        .collect();
    assert_eq!(ranges, expected);
    assert_eq!(request.conditions.len(), 3);
    assert_eq!(request.ops.len(), 2);

    let voter = Fixture::start(vec![Ok(applied_reply())]).await;
    assert!(
        voter
            .client
            .commit_receipts(write_request(), &keys)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(voter.counts(), [1, 0, 0]);
}

#[tokio::test]
async fn malformed_failure_rows_never_supply_a_replan() {
    type Mutation = fn(&mut TxnReply);
    let bad_replies: [(&str, Mutation); 7] = [
        ("wrong receipt key", |reply| {
            reply.responses[0] = read(Some(entry(b"unrequested", b"receipt")));
        }),
        ("wrong row order", |reply| reply.responses.swap(2, 3)),
        ("missing config response", |reply| {
            reply.responses.remove(2);
        }),
        ("missing usage response", |reply| {
            reply.responses.pop();
        }),
        ("extra response", |reply| reply.responses.push(read(None))),
        ("wrong type", |reply| reply.responses[2] = written()),
        ("partial range", |reply| first_read(reply).more = true),
    ];
    for (name, corrupt) in bad_replies {
        let mut reply = failure_reply();
        corrupt(&mut reply);
        let voter = Fixture::start(vec![Ok(reply)]).await;
        let Err(error) = voter.client.commit_receipts(write_request(), &keys()).await else {
            panic!("accepted {name}");
        };
        assert_eq!(error.code(), Code::DataLoss, "{name}");
        assert_eq!(voter.counts(), [1, 0, 0], "{name}");
    }

    let mut reply = failure_reply();
    reply.header.as_mut().unwrap().member = VOTERS[1];
    let voter = Fixture::start(vec![Ok(reply)]).await;
    let Err(error) = voter.client.commit_receipts(write_request(), &keys()).await else {
        panic!("accepted a different voter");
    };
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(voter.counts(), [1, 0, 0]);
}

#[tokio::test]
async fn receipt_commit_requires_complete_transport_and_never_replays() {
    for (reply, tail, code) in [
        (
            applied_reply(),
            Err(Status::unavailable("lost mutation reply")),
            Code::Unavailable,
        ),
        (
            failure_reply(),
            Err(Status::unavailable("interrupted failure cut")),
            Code::Unavailable,
        ),
        (failure_reply(), Ok(applied_reply()), Code::DataLoss),
    ] {
        let voter = Fixture::start(vec![Ok(reply), tail]).await;
        let Err(error) = voter.client.commit_receipts(write_request(), &keys()).await else {
            panic!("accepted an incomplete or contradictory transaction");
        };
        assert_eq!(error.code(), code);
        assert_eq!(voter.counts(), [1, 0, 0]);
    }
}

#[tokio::test]
async fn failure_reads_count_toward_wire_and_retained_queue_bounds() {
    let voter = Fixture::start(vec![Ok(applied_reply())]).await;
    let _held = voter.client.slots.try_acquire_many(4).unwrap();

    let wire_keys = [vec![9; MAX_WIRE]];
    let request = voter.client.commit_receipts(write_request(), &wire_keys);
    tokio::pin!(request);
    let err = std::future::poll_fn(|cx| Poll::Ready(request.as_mut().poll(cx))).await;
    assert!(matches!(err, Poll::Ready(Err(error)) if error.code() == Code::ResourceExhausted));

    let mut small = write_request();
    small.failure = keys()
        .iter()
        .map(|key| Op::get(key))
        .chain([Op::get(CONFIG), Op::get(USAGE_KEY)])
        .collect();
    assert!(queueable(&small));
    {
        let admission = voter.client.admit(&small);
        tokio::pin!(admission);
        let state = std::future::poll_fn(|cx| Poll::Ready(admission.as_mut().poll(cx))).await;
        assert!(state.is_pending());
        assert_eq!(voter.client.waiters.available_permits(), MAX_WAITERS - 1);
    }
    assert_eq!(voter.client.waiters.available_permits(), MAX_WAITERS);

    let mut spare_ops = small.clone();
    spare_ops
        .failure
        .reserve_exact(MAX_QUEUED_TXN / size_of::<Op>() + 1);
    let mut spare_key = small.clone();
    let Some(RequestOp::Get(range)) = &mut spare_key.failure[0].op else {
        panic!("expected a failure-branch range");
    };
    range.key.reserve_exact(MAX_QUEUED_TXN + 1);
    for request in [spare_ops, spare_key] {
        assert_eq!(request.encoded_len(), small.encoded_len());
        let admission = voter.client.admit(&request);
        tokio::pin!(admission);
        let err = std::future::poll_fn(|cx| Poll::Ready(admission.as_mut().poll(cx))).await;
        assert!(matches!(err, Poll::Ready(Err(error)) if error.code() == Code::ResourceExhausted));
    }
    assert_eq!(voter.client.waiters.available_permits(), MAX_WAITERS);
    assert_eq!(voter.counts(), [0, 0, 0]);
}

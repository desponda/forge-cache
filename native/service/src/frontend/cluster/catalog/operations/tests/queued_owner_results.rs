//! Verify grouped owner evidence through dispatch, replies and the voter ledger.
use super::{
    Catalog, FIXTURE_DEBT_PREFIX, Fault, Fixture, OBJECT_LIMIT, USAGE_KEY, object, record, usage,
};
use crate::{
    ContentAddressableStorage, api,
    frontend::cluster::{Cluster, catalog::base_router},
    incoming::{REPLICA, member_header},
};
use api::{
    BatchUpdateBlobsRequest, BatchUpdateBlobsResponse, batch_update_blobs_request::Request as Item,
    batch_update_blobs_response::Response as Ack,
};
use http_body_util::{BodyExt, Limited, StreamBody};
use hyper::{
    Request, Response,
    body::{Bytes, Frame, Incoming},
    header::HeaderMap,
    server::conn::http2,
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message as _;
use sha2::{Digest, Sha256};
use std::{
    convert::Infallible,
    future::{Future, poll_fn},
    net::{Ipv4Addr, SocketAddrV4},
    pin::Pin,
    sync::Arc,
    task::Poll,
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpSocket},
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::timeout,
};
use tonic::{Code, Status, body::Body};

const LEADER: u8 = 10;
const REFUSED: u8 = 11;
const SURVIVOR: u8 = 12;
const TAGS: [u8; 3] = [LEADER, REFUSED, SURVIVOR];
const PATH: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs";

#[derive(Clone, Copy)]
enum Reply {
    Valid,
    Refuse(u8, Code),
    MissingTrailers,
    HttpFailure,
    WrongType,
    RepeatedType,
}

struct Visit {
    member: usize,
    tags: Vec<u8>,
    reply: oneshot::Sender<Reply>,
}

fn data(tag: u8) -> Vec<u8> {
    vec![tag; 4096]
}

fn digest(tag: u8) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(data(tag))),
        size_bytes: 4096,
    }
}

fn frame(reply: BatchUpdateBlobsResponse) -> Frame<Bytes> {
    let mut bytes = vec![0];
    bytes.extend_from_slice(&u32::try_from(reply.encoded_len()).unwrap().to_be_bytes());
    reply.encode(&mut bytes).unwrap();
    Frame::data(Bytes::from(bytes))
}

async fn owner_reply(
    request: Request<Incoming>,
    member: usize,
    visits: mpsc::Sender<Visit>,
    body_limit: usize,
) -> Result<Response<Body>, Infallible> {
    assert_eq!(request.uri().path(), PATH);
    let pin = member_header(&[member as u8 + 1; 32]);
    assert_eq!(
        request
            .headers()
            .get_all(REPLICA)
            .iter()
            .collect::<Vec<_>>(),
        [&pin]
    );
    let body = Limited::new(request.into_body(), body_limit)
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(body[0], 0);
    assert_eq!(
        u32::from_be_bytes(body[1..5].try_into().unwrap()) as usize,
        body.len() - 5
    );
    let query = BatchUpdateBlobsRequest::decode(&body[5..]).unwrap();
    assert_eq!(query.digest_function, 1);
    let tags: Vec<_> = query
        .requests
        .iter()
        .map(|item| {
            let tag = item.data[0];
            assert_eq!(item.data, data(tag));
            assert_eq!(item.digest, Some(digest(tag)));
            assert_eq!(item.compressor, 0);
            tag
        })
        .collect();
    let (reply, wait) = oneshot::channel();
    visits
        .try_send(Visit {
            member,
            tags: tags.clone(),
            reply,
        })
        .unwrap_or_else(|_| panic!("unexpected owner visit"));
    let mode = wait.await.expect("owner visit must be resolved");
    let responses = query
        .requests
        .into_iter()
        .zip(tags)
        .map(|(item, tag)| Ack {
            digest: item.digest,
            status: match mode {
                Reply::Refuse(rejected, code) if rejected == tag => {
                    crate::status(Some(Status::new(code, "scripted owner refusal")))
                }
                _ => None,
            },
        })
        .collect();
    let mut frames = vec![Ok::<_, Infallible>(frame(BatchUpdateBlobsResponse {
        responses,
    }))];
    // Deliver the complete protobuf result, then EOF instead of the gRPC
    // completion trailer. Trusting the decoded message alone would pass.
    if !matches!(mode, Reply::MissingTrailers) {
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", "0".parse().unwrap());
        frames.push(Ok(Frame::trailers(trailers)));
    }
    let response = Response::builder().header(
        "content-type",
        match mode {
            Reply::WrongType => "text/plain",
            _ => "application/grpc",
        },
    );
    let response = match mode {
        Reply::HttpFailure => response.status(503),
        Reply::RepeatedType => response.header("content-type", "application/grpc"),
        _ => response,
    };
    Ok(response
        .body(Body::new(StreamBody::new(tokio_stream::iter(frames))))
        .unwrap())
}

async fn put(router: &Cluster, tag: u8) -> Result<Code, Status> {
    let expected = digest(tag);
    let reply = router
        .batch_update_blobs(tonic::Request::new(BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: vec![Item {
                digest: Some(expected.clone()),
                data: data(tag),
                ..Default::default()
            }],
            ..Default::default()
        }))
        .await?
        .into_inner();
    let [ack] = reply.responses.as_slice() else {
        panic!("expected a single reply for caller {tag}");
    };
    assert_eq!(ack.digest.as_ref(), Some(&expected));
    Ok(Code::from_i32(
        ack.status.as_ref().map_or(0, |status| status.code),
    ))
}

async fn enqueue<T: std::fmt::Debug>(
    catalog: &Catalog,
    mut call: Pin<&mut impl Future<Output = T>>,
    count: usize,
) {
    poll_fn(|cx| {
        if let Poll::Ready(result) = call.as_mut().poll(cx) {
            panic!("call completed before writer admission: {result:?}");
        }
        if catalog.queued_singletons() == count {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}

async fn visit(
    events: &mut mpsc::Receiver<Visit>,
    member: usize,
    expected: &[u8],
) -> oneshot::Sender<Reply> {
    let visit = events.recv().await.unwrap();
    assert_eq!(visit.member, member);
    assert_eq!(visit.tags, expected);
    visit.reply
}

async fn run(fault: Option<Reply>) {
    let malformed = fault.is_some();
    let (send, mut events) = mpsc::channel(4);
    let mut owners = JoinSet::new();
    let mut ports = [0; 3];
    for (member, port) in ports[..2].iter_mut().enumerate() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        *port = listener.local_addr().unwrap().port();
        let send = send.clone();
        owners.spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let service =
                service_fn(move |request| owner_reply(request, member, send.clone(), 16 << 10));
            let _ = http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(socket), service)
                .await;
        });
    }
    drop(send);
    // A bound socket that never listens gives a genuine opening refusal
    // while preventing another fixture from taking the third owner's port.
    let absent = TcpSocket::new_v4().unwrap();
    absent
        .bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0).into())
        .unwrap();
    ports[2] = absent.local_addr().unwrap().port();
    let Fixture {
        catalog,
        ledger,
        _peers,
    } = Fixture::start_on([0; 3], true, false, ports).await;
    let catalog = Arc::new(catalog);
    let router = base_router(catalog.clone()).unwrap();
    let a = catalog
        .batch_writers
        .clone()
        .try_acquire_many_owned(2)
        .unwrap();
    let b = catalog.batch_writers.clone().try_acquire_owned().unwrap();
    let mut leader = Box::pin(put(&router, LEADER));
    let mut refused = Box::pin(put(&router, REFUSED));
    let mut survivor = Box::pin(put(&router, SURVIVOR));
    enqueue(&catalog, leader.as_mut(), 1).await;
    enqueue(&catalog, refused.as_mut(), 2).await;
    enqueue(&catalog, survivor.as_mut(), 3).await;
    ledger.lock().unwrap().assert_read_only();
    drop(b);

    let first = tokio::select! {
        biased;
        result = &mut leader => panic!("leader finished before any owner evidence: {result:?}"),
        first = visit(&mut events, 0, &TAGS) => first,
    };
    if let Some(fault) = fault {
        assert!(first.send(Reply::Valid).is_ok());
        assert!(visit(&mut events, 1, &TAGS).await.send(fault).is_ok());
        let (x, y, z) = tokio::join!(leader, refused, survivor);
        for reply in [x, y, z] {
            assert_eq!(reply.unwrap_err().code(), Code::DataLoss);
        }
    } else {
        drop(leader);
        assert!(
            first
                .send(Reply::Refuse(REFUSED, Code::ResourceExhausted))
                .is_ok()
        );
        assert!(
            visit(&mut events, 1, &[LEADER, SURVIVOR])
                .await
                .send(Reply::Valid)
                .is_ok()
        );
        let (rejected, successful) = tokio::join!(refused, survivor);
        assert_eq!(rejected.unwrap(), Code::ResourceExhausted);
        assert_eq!(successful.unwrap(), Code::Ok);
    }

    drop(a);
    assert!(events.try_recv().is_err(), "additional owner dispatch");
    let ledger = ledger.lock().unwrap();
    ledger.assert_accounting([if malformed { 0 } else { 2 }, 0, 0]);
    if malformed {
        ledger.assert_read_only();
    } else {
        assert_eq!(
            ledger.calls.committed, 1,
            "receipt and repair ticket commit together"
        );
    }
    for tag in TAGS {
        let key = Sha256::digest(data(tag)).into();
        let present = !malformed && tag != REFUSED;
        let receipt = ledger.rows.get(&object((key, 4096)));
        let ticket_key = [FIXTURE_DEBT_PREFIX, &key, &4096u64.to_be_bytes()].concat();
        let ticket = ledger.rows.get(&ticket_key);
        assert_eq!(receipt.is_some(), present, "receipt for {tag}");
        assert_eq!(ticket.is_some(), present, "repair ticket for {tag}");
        if let (Some(receipt), Some(ticket)) = (receipt, ticket) {
            assert_eq!(
                receipt.created, ticket.created,
                "atomic publication for {tag}"
            );
        }
    }
}

#[tokio::test]
async fn grouped_owner_refusal_preserves_survivor_delivery_and_exact_debt() {
    timeout(Duration::from_secs(10), run(None)).await.unwrap();
}

#[tokio::test]
async fn grouped_owner_reply_without_trailers_cannot_publish_any_item() {
    timeout(Duration::from_secs(10), run(Some(Reply::MissingTrailers)))
        .await
        .unwrap();
}

#[tokio::test]
async fn grouped_owner_must_send_one_successful_grpc_envelope() {
    for fault in [Reply::HttpFailure, Reply::WrongType, Reply::RepeatedType] {
        timeout(Duration::from_secs(10), run(Some(fault)))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn mixed_batch_preserves_owner_refusal_and_committed_duplicate_at_capacity() {
    timeout(Duration::from_secs(10), mixed_at_capacity())
        .await
        .unwrap();
}

async fn mixed_at_capacity() {
    let (send, mut events) = mpsc::channel(4);
    let mut owners = JoinSet::new();
    let mut ports = [0; 3];
    for (member, port) in ports.iter_mut().enumerate() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        *port = listener.local_addr().unwrap().port();
        let send = send.clone();
        owners.spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let service = service_fn(move |req| owner_reply(req, member, send.clone(), 20 << 10));
            http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(socket), service)
                .await
                .unwrap();
        });
    }
    drop(send);

    let Fixture {
        catalog,
        ledger,
        _peers,
    } = Fixture::start_on([OBJECT_LIMIT - 3, 0, 0], false, false, ports).await;
    let catalog = Arc::new(catalog);
    let router = base_router(catalog.clone()).unwrap();
    let make = |tag| Item {
        digest: Some(digest(tag)),
        data: data(tag),
        ..Default::default()
    };
    let mut invalid = make(LEADER);
    invalid.compressor = 1;
    let requests = vec![
        make(LEADER),
        invalid,
        make(REFUSED),
        make(LEADER),
        make(SURVIVOR),
    ];
    let expected: Vec<_> = requests.iter().map(|item| item.digest.clone()).collect();
    let call = router.batch_update_blobs(tonic::Request::new(BatchUpdateBlobsRequest {
        digest_function: 1,
        requests,
        ..Default::default()
    }));
    let key = |tag| object(crate::parse(&digest(tag)).unwrap());
    let published = key(LEADER);
    let race = async {
        visit(&mut events, 0, &[LEADER, REFUSED, LEADER, SURVIVOR])
            .await
            .send(Reply::Refuse(REFUSED, Code::DataLoss))
            .unwrap_or_else(|_| panic!("first owner canceled"));
        visit(&mut events, 1, &[LEADER, LEADER, SURVIVOR])
            .await
            .send(Reply::Valid)
            .unwrap_or_else(|_| panic!("second owner canceled"));
        let completion = visit(&mut events, 2, &[LEADER, LEADER, SURVIVOR]).await;
        // The complete owner wave can be acknowledged, but the next
        // catalog compare loses its free credits to a concurrent publisher.
        let mut state = ledger.lock().unwrap();
        state.assert_read_only();
        let receipt = |key: Vec<u8>| super::put(&key, record::seal(&key, &catalog.fingerprint));
        state.fault = Fault::Concurrent(vec![
            receipt(published.clone()),
            receipt(key(91)),
            receipt(key(92)),
            super::put(USAGE_KEY, usage([OBJECT_LIMIT, 0, 0])),
        ]);
        drop(state);
        completion
            .send(Reply::Valid)
            .unwrap_or_else(|_| panic!("third owner canceled"));
    };
    let (reply, ()) = tokio::join!(call, race);
    let rows = reply.unwrap().into_inner().responses;
    assert_eq!(
        rows.iter()
            .map(|row| row.digest.clone())
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(
        rows.iter()
            .map(|row| Code::from_i32(row.status.as_ref().map_or(0, |s| s.code)))
            .collect::<Vec<_>>(),
        [
            Code::Ok,
            Code::InvalidArgument,
            Code::DataLoss,
            Code::Ok,
            Code::ResourceExhausted
        ]
    );
    let state = ledger.lock().unwrap();
    state.assert_accounting([OBJECT_LIMIT, 0, 0]);
    assert_eq!(state.calls.writes, [1, 0, 0]);
    assert_eq!(state.calls.committed, 0);
    assert_eq!(state.rows[&published].version, 1);
    assert!(!state.rows.contains_key(&key(REFUSED)));
    assert!(!state.rows.contains_key(&key(SURVIVOR)));
}

use super::*;
use crate::{
    Cache, Store,
    cas_dir::Dir,
    frontend::{
        cluster::{Placement, connect_owner, disposable::records::Records},
        ram,
    },
    incoming::{REPLICA, member_header},
};
use http_body_util::{BodyExt, Limited, StreamBody};
use hyper::{HeaderMap, Method, Response as HttpResponse, StatusCode, body::Frame};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{
    convert::Infallible,
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tonic::body::Body;

const PAYLOAD: &[u8] = b"verified bytes behind contradictory HTTP status";
const METHOD: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";
const WAIT: Duration = Duration::from_secs(6);

fn response(status: StatusCode) -> HttpResponse<Body> {
    let (wanted, _) = digest(PAYLOAD);
    let reply = api::BatchReadBlobsResponse {
        responses: vec![read(&wanted, PAYLOAD)],
    };
    let mut message = vec![0];
    message.extend_from_slice(&(reply.encoded_len() as u32).to_be_bytes());
    reply.encode(&mut message).unwrap();
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", "0".parse().unwrap());
    let frames = [Frame::data(message.into()), Frame::trailers(trailers)].map(Ok::<_, Infallible>);
    HttpResponse::builder()
        .status(status)
        .header("content-type", "application/grpc")
        .body(Body::new(StreamBody::new(tokio_stream::iter(frames))))
        .unwrap()
}

async fn fixture(http_status: StatusCode, expected: Code, resident: usize) {
    let (wanted, _) = digest(PAYLOAD);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let mut peer = Frontend::new(
        connect_owner(listener.local_addr().unwrap().port()).unwrap(),
        false,
    );
    let pin = member_header(&[7; 32]);
    peer.replica = Some(pin.clone());
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let mut server = JoinSet::new();
    server.spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let handler =
            hyper::service::service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                let pin = pin.clone();
                let seen = seen.clone();
                async move {
                    assert_eq!(request.method(), Method::POST);
                    assert_eq!(request.uri().path(), METHOD);
                    assert_eq!(request.headers()[REPLICA], pin);
                    let input = Limited::new(request.into_body(), 1024)
                        .collect()
                        .await
                        .unwrap()
                        .to_bytes();
                    assert_eq!(input[0], 0);
                    assert_eq!(
                        u32::from_be_bytes(input[1..5].try_into().unwrap()) as usize,
                        input.len() - 5
                    );
                    let query = api::BatchReadBlobsRequest::decode(&input[5..]).unwrap();
                    assert_eq!(query.digests, [digest(PAYLOAD).0]);
                    seen.fetch_add(1, Ordering::Relaxed);
                    Ok::<_, Infallible>(response(http_status))
                }
            });
        hyper::server::conn::http2::Builder::new(TokioExecutor::new())
            .serve_connection(TokioIo::new(socket), handler)
            .await
    });

    let dir = Dir::new();
    let router = Disposable {
        handoff: None,
        growth: None,
        local_verify: false,
        spool: None,
        ram: ram::Cache::with_policy(1 << 20, ram::Admission::FirstHit, true, false).unwrap(),
        owners: Arc::from([peer]),
        placement: Arc::new(Placement::initial(1).unwrap()),
        actions: Records::Local(Cache::new(Store::open(&dir.0, 4096, 8, 16).unwrap())),
    };
    let reply = timeout(
        WAIT,
        router.batch_read_blobs(Request::new(api::BatchReadBlobsRequest {
            digest_function: 1,
            digests: vec![wanted.clone()],
            ..Default::default()
        })),
    )
    .await
    .expect("one-copy batch read deadline")
    .unwrap()
    .into_inner();
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    let cache = router.ram.as_ref().unwrap().snapshot().unwrap();
    assert_eq!(reply.responses.len(), 1);
    let item = &reply.responses[0];
    assert_eq!(item.digest.as_ref(), Some(&wanted));
    let actual = reply_code(item.status.as_ref()).unwrap();
    assert_eq!(
        (
            actual,
            cache.counts.verified_fills,
            cache.resident_keys,
            cache.resident_bytes
        ),
        (
            expected,
            resident as u64,
            resident,
            resident * PAYLOAD.len()
        )
    );
    assert_eq!(
        &item.data[..],
        if expected == Code::Ok { PAYLOAD } else { &[] }
    );
    server.shutdown().await;
}

#[tokio::test]
async fn http_503_with_grpc_ok_cannot_admit_a_one_copy_batch_item() {
    fixture(StatusCode::OK, Code::Ok, 1).await;
    fixture(StatusCode::SERVICE_UNAVAILABLE, Code::DataLoss, 0).await;
}

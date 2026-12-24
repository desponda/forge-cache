use super::AdmissionLayer;
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response};
use prost::bytes::Bytes;
use std::convert::Infallible;
use std::task::{Context, Waker};
use tonic::body::Body;
use tower::{Layer, ServiceExt, service_fn};

const BATCH: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";
const ACTION: &str = "/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult";
const READ: &str = "/google.bytestream.ByteStream/Read";
const WRITE: &str = "/google.bytestream.ByteStream/Write";

fn request(path: &str) -> Request<Body> {
    Request::post(path)
        .header("content-type", "application/grpc")
        .body(Body::empty())
        .unwrap()
}

async fn admitted(layer: &AdmissionLayer, path: &str) -> Body {
    let service = layer.layer(service_fn(|_: Request<Body>| async {
        let data = Full::new(Bytes::from_static(b"payload"));
        Ok::<_, Infallible>(Response::new(Body::new(data)))
    }));
    let response = service.oneshot(request(path)).await.unwrap();
    assert!(!response.headers().contains_key("grpc-status"), "{path}");
    response.into_body()
}

async fn rejected(layer: &AdmissionLayer, path: &str) {
    fn forbidden(_: Request<Body>) -> std::future::Ready<Result<Response<Body>, Infallible>> {
        panic!("dispatched overloaded RPC to decoder")
    }
    let service = layer.layer(service_fn(forbidden));
    let response: Response<Body> = service.oneshot(request(path)).await.unwrap();
    assert_eq!(response.headers()["grpc-status"], "8", "{path}");
}

#[tokio::test]
async fn stalled_responses_share_limits_across_routes_and_connections() {
    let layer = AdmissionLayer::default();
    let mut unary = Vec::new();
    let mut reads = Vec::new();
    for _ in 0..8 {
        unary.push(admitted(&layer.clone(), BATCH).await);
    }
    rejected(&layer, ACTION).await;
    for _ in 0..8 {
        reads.push(admitted(&layer.clone(), READ).await);
    }
    rejected(&layer, READ).await;
    drop(admitted(&layer, WRITE).await);
    drop(unary.pop());
    unary.push(admitted(&layer, ACTION).await);
    rejected(&layer, READ).await;
    drop(reads.pop());
    drop(admitted(&layer, READ).await);
    rejected(&layer, BATCH).await;
}

#[tokio::test]
async fn queued_data_retains_capacity_after_body_drop() {
    for path in [BATCH, READ] {
        let layer = AdmissionLayer::default();
        let mut stalled = Vec::new();
        for _ in 0..7 {
            stalled.push(admitted(&layer, path).await);
        }
        let mut body = admitted(&layer, path).await;
        let data = body.frame().await.unwrap().unwrap().into_data().unwrap();
        let queued = data.clone();
        drop(data);
        drop(body);
        assert_eq!(&queued[..], b"payload");
        rejected(&layer, path).await;
        drop(queued);
        drop(admitted(&layer, path).await);
    }
}

#[tokio::test]
async fn cancelling_pending_dispatch_returns_capacity() {
    for path in [BATCH, READ] {
        let layer = AdmissionLayer::default();
        let mut stalled = Vec::new();
        for _ in 0..7 {
            stalled.push(admitted(&layer, path).await);
        }
        let service = layer.layer(service_fn(|_: Request<Body>| {
            std::future::pending::<Result<Response<Body>, Infallible>>()
        }));
        let mut pending = Box::pin(service.oneshot(request(path)));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(pending.as_mut().poll(&mut cx).is_pending());
        rejected(&layer, path).await;
        drop(pending);
        drop(admitted(&layer, path).await);
    }
}

use super::*;
use crate::frontend::{Frontend, owner::Owner};
use http_body_util::StreamBody;
use hyper::{
    Request,
    body::{Bytes, Frame, Incoming},
    server::conn::http2,
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{convert::Infallible, io, net::Ipv4Addr, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Semaphore, oneshot},
    task::JoinSet,
    time::timeout,
};
use tonic::{Code, transport::Endpoint};
use tower::ServiceExt;

const WAIT: Duration = Duration::from_secs(3);
const PREFIX: &[u8] = b"first body frame before retirement";

async fn fixture() -> (TcpListener, Frontend) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(WAIT);
    (
        listener,
        Frontend::new(Owner::new(endpoint, address.port()), false),
    )
}

async fn no_egress(listener: &TcpListener) {
    assert!(
        timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err(),
        "a stale owner transport contacted the retired listener"
    );
}

fn request() -> Request<Body> {
    Request::builder().uri("/held").body(Body::empty()).unwrap()
}

#[tokio::test]
async fn retirement_response_future_inspects_wire_status_before_decoding() {
    for (initial, terminal, expected) in [
        (None, &["0"][..], "0"),
        (None, &["14", "0"][..], "15"),
        (None, &["0", "14"][..], "15"),
        (Some("14"), &["0"][..], "15"),
    ] {
        let (listener, frontend) = fixture().await;
        let mut server = JoinSet::new();
        server.spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let _ = http2::Builder::new(TokioExecutor::new())
                .serve_connection(
                    TokioIo::new(socket),
                    service_fn(move |_: Request<Incoming>| async move {
                        let mut trailers = hyper::HeaderMap::new();
                        for &status in terminal {
                            trailers.append("grpc-status", status.parse().unwrap());
                        }
                        let frames = tokio_stream::iter([
                            Ok::<_, Infallible>(Frame::data(Bytes::from_static(PREFIX))),
                            Ok(Frame::trailers(trailers)),
                        ]);
                        let mut reply =
                            Response::builder().header("content-type", "application/grpc");
                        if let Some(status) = initial {
                            reply = reply.header("grpc-status", status);
                        }
                        Ok::<_, Infallible>(reply.body(Body::new(StreamBody::new(frames))).unwrap())
                    }),
                )
                .await;
        });
        timeout(WAIT, async {
            let reply = frontend
                .unary_channel()
                .unwrap()
                .oneshot(request())
                .await
                .unwrap();
            if initial.is_some() {
                assert_eq!(reply.headers()["grpc-status"], expected);
                assert!(reply.into_body().frame().await.is_none());
            } else {
                assert!(!reply.headers().contains_key("grpc-status"));
                let body = reply.into_body().collect().await.unwrap();
                let values = body.trailers().unwrap().get_all("grpc-status");
                let mut statuses = values.iter();
                assert_eq!(statuses.next().unwrap().as_bytes(), expected.as_bytes());
                assert!(statuses.next().is_none());
                assert_eq!(body.to_bytes().as_ref(), PREFIX);
            }
            server.shutdown().await;
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn captured_channel_cannot_reconnect_and_retirement_waits_for_response_body() {
    let (listener, frontend) = fixture().await;
    let listener = Arc::new(listener);
    let serving = listener.clone();
    let mut server = JoinSet::new();
    server.spawn(async move {
        let (socket, _) = serving.accept().await.unwrap();
        let _ = http2::Builder::new(TokioExecutor::new())
            .serve_connection(
                TokioIo::new(socket),
                service_fn(|_: Request<Incoming>| async {
                    let frames = tokio_stream::iter([Ok::<_, Infallible>(Frame::data(
                        Bytes::from_static(PREFIX),
                    ))]);
                    use tokio_stream::StreamExt as _;
                    let stream = frames.chain(tokio_stream::pending());
                    Ok::<_, Infallible>(Response::new(Body::new(StreamBody::new(stream))))
                }),
            )
            .await;
    });

    let mut reply = timeout(WAIT, frontend.unary_channel().unwrap().oneshot(request()))
        .await
        .unwrap()
        .unwrap()
        .into_body();
    assert_eq!(
        timeout(WAIT, reply.frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap()
            .as_ref(),
        PREFIX
    );
    let old_frontend = frontend.clone();
    let mut old_channel = old_frontend.unary_channel().unwrap();
    timeout(WAIT, old_channel.ready()).await.unwrap().unwrap();
    // The live socket belonged to a generation the Owner no longer holds.
    *frontend.owner.current.lock().unwrap() = Some(frontend.owner.connect());
    frontend.owner.begin_retirement();

    let Err(status) = old_frontend.unary_channel() else {
        panic!("an old route still admitted an outbound request");
    };
    assert_eq!(status.code(), Code::Unavailable);
    timeout(WAIT, server.join_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let error = frontend
        .owner
        .drain_retirement(Instant::now())
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded);
    drop(reply);
    frontend
        .owner
        .drain_retirement(Instant::now() + WAIT)
        .await
        .unwrap();

    let reply = timeout(WAIT, old_channel.oneshot(request()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply.headers()["grpc-status"], "14");
    no_egress(&listener).await;

    // The fence belongs to the retired identity's handle, not the port.
    let address = listener.local_addr().unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
    let successor = Frontend::new(Owner::new(endpoint, address.port()), false);
    server.spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let _ = http2::Builder::new(TokioExecutor::new())
            .serve_connection(
                TokioIo::new(socket),
                service_fn(|_: Request<Incoming>| async {
                    Ok::<_, Infallible>(Response::new(Body::empty()))
                }),
            )
            .await;
    });
    let reply = timeout(WAIT, successor.unary_channel().unwrap().oneshot(request()))
        .await
        .unwrap()
        .unwrap();
    assert!(reply.headers().get("grpc-status").is_none());
    timeout(WAIT, server.shutdown()).await.unwrap();
}

#[tokio::test]
async fn retirement_cancels_a_dial_left_by_a_canceled_request() {
    let (listener, frontend) = fixture().await;
    let address = listener.local_addr().unwrap();
    let (entered, started) = oneshot::channel();
    let (released, dropped) = oneshot::channel::<()>();
    let gate = Arc::new(Semaphore::new(0));
    let dial_gate = gate.clone();
    let signals = std::sync::Mutex::new(Some((entered, released)));
    let generation = frontend.owner.connect_with(move || {
        let signals = signals.lock().unwrap().take();
        let gate = dial_gate.clone();
        async move {
            let (entered, released) = signals.ok_or(io::ErrorKind::AlreadyExists)?;
            let _release_on_drop = released;
            entered.send(()).unwrap();
            let _permit = gate.acquire().await.unwrap();
            TcpStream::connect(address).await
        }
    });
    let stale = generation.channel.clone();
    *frontend.owner.current.lock().unwrap() = Some(generation);
    let channel = frontend.unary_channel().unwrap();
    let mut calls = JoinSet::new();
    calls.spawn(channel.oneshot(request()));
    timeout(WAIT, started).await.unwrap().unwrap();
    timeout(WAIT, calls.shutdown()).await.unwrap();

    frontend.owner.begin_retirement();
    frontend
        .owner
        .drain_retirement(Instant::now() + WAIT)
        .await
        .unwrap();
    // The dial barrier is still closed. Dropping the connector future, rather
    // than letting it finish or detaching it, must have dropped the sender.
    assert!(timeout(WAIT, dropped).await.unwrap().is_err());
    gate.add_permits(1);
    assert!(
        timeout(WAIT, stale.oneshot(request()))
            .await
            .unwrap()
            .is_err()
    );
    no_egress(&listener).await;
}

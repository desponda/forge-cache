//! Observe the TCP effects of retiring two generations of the same owner.
use crate::frontend::{Frontend, owner::Owner};
use http_body_util::{BodyExt as _, Full};
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    server::conn::http2,
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{convert::Infallible, io, net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    sync::{Semaphore, mpsc, oneshot},
    task::JoinSet,
    time::{Instant, timeout},
};
use tonic::{Code, body::Body, transport::Endpoint};
use tower::ServiceExt as _;

const WAIT: Duration = Duration::from_secs(5);
const WINDOW: u32 = 1024;
const UPLOAD: usize = 128 << 10;

fn request(path: &str, body: Body) -> Request<Body> {
    Request::builder().uri(path).body(body).unwrap()
}

async fn closed(socket: &mut TcpStream) {
    match timeout(WAIT, socket.read(&mut [0])).await.unwrap() {
        Ok(0) => {}
        Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
        result => panic!("old TCP socket did not close cleanly: {result:?}"),
    }
}

#[tokio::test]
async fn drain_closes_warm_and_connecting_sockets_with_held_request_data() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(WAIT);
    let frontend = Frontend::new(Owner::new(endpoint, address.port()), false);
    let old_route = frontend.clone();
    let old_dispatch = old_route.unary_channel().unwrap();
    let warm_route = old_route.clone();
    let (held_tx, mut held_rx) = mpsc::channel(1);

    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        let reply = warm_route
            .unary_channel()
            .unwrap()
            .oneshot(request("/warm", Body::empty()))
            .await
            .unwrap();
        assert_eq!(reply.headers()["x-fixture"], "warm");
    });
    let (warm_socket, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
    let stream = warm_socket.into_std().unwrap();
    // The observer is idle until Hyper exits. Then a raw read proves EOF or
    // reset on this exact accepted socket without interpreting HTTP/2 errors.
    let mut observe_warm = TcpStream::from_std(stream.try_clone().unwrap()).unwrap();
    let warm_socket = TcpStream::from_std(stream).unwrap();
    let mut server = JoinSet::new();
    server.spawn(async move {
        let _ = http2::Builder::new(TokioExecutor::new())
            .initial_stream_window_size(WINDOW)
            .adaptive_window(false)
            .serve_connection(
                TokioIo::new(warm_socket),
                service_fn(move |request: Request<Incoming>| {
                    let held_tx = held_tx.clone();
                    async move {
                        let tag = match request.uri().path() {
                            "/warm" => "warm",
                            "/upload" => {
                                held_tx.try_send(request.into_body()).unwrap();
                                "accepted-prefix"
                            }
                            other => panic!("unexpected HTTP/2 request {other}"),
                        };
                        Ok::<_, Infallible>(
                            Response::builder()
                                .header("x-fixture", tag)
                                .body(Body::empty())
                                .unwrap(),
                        )
                    }
                }),
            )
            .await;
    });
    timeout(WAIT, tasks.join_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let slots = Arc::new(Semaphore::new(1));
    let slot = slots.clone().try_acquire_owned().unwrap();
    let payload = Bytes::from(vec![0x6b; UPLOAD]);
    let upload = frontend
        .dispatch(slot)
        .unwrap()
        .oneshot(request("/upload", Body::new(Full::new(payload))));
    let reply = timeout(WAIT, upload).await.unwrap().unwrap();
    assert_eq!(reply.headers()["x-fixture"], "accepted-prefix");
    drop(reply);
    let mut held = timeout(WAIT, held_rx.recv()).await.unwrap().unwrap();
    let first = timeout(WAIT, held.frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert!(!first.is_empty() && first.len() <= WINDOW as usize);
    assert!(first.iter().all(|&byte| byte == 0x6b));
    assert_eq!(
        slots.available_permits(),
        0,
        "upload DATA was released early"
    );

    let released = Arc::new(Semaphore::new(0));
    let connect_gate = released.clone();
    let (dialed_tx, dialed_rx) = oneshot::channel();
    let dialed_tx = std::sync::Mutex::new(Some(dialed_tx));
    let generation = frontend.owner.connect_with(move || {
        let dialed_tx = dialed_tx.lock().unwrap().take();
        let gate = connect_gate.clone();
        async move {
            let dialed = dialed_tx.ok_or(io::ErrorKind::AlreadyExists)?;
            let socket = TcpStream::connect(address).await?;
            dialed.send(socket.local_addr()?).unwrap();
            let _release = gate.acquire().await.unwrap();
            Ok(socket)
        }
    });
    let old_raw = generation.channel.clone();
    *frontend.owner.current.lock().unwrap() = Some(generation);
    let dialing = frontend.unary_channel().unwrap();
    let canceled = tasks.spawn(async move {
        let _ = dialing
            .oneshot(request("/never-dispatched", Body::empty()))
            .await;
    });
    let (mut observe_dial, peer) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
    assert_eq!(timeout(WAIT, dialed_rx).await.unwrap().unwrap(), peer);
    assert_eq!(
        observe_dial.try_read(&mut [0]).unwrap_err().kind(),
        io::ErrorKind::WouldBlock,
        "paused dial sent bytes before handing the socket to Tonic"
    );
    canceled.abort();
    assert!(
        timeout(WAIT, tasks.join_next())
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
            .is_cancelled()
    );

    assert!(
        server.try_join_next().is_none(),
        "warm HTTP/2 socket closed early"
    );
    frontend.owner.begin_retirement();
    frontend
        .owner
        .drain_retirement(Instant::now() + WAIT)
        .await
        .unwrap();
    assert_eq!(slots.available_permits(), 1);
    timeout(WAIT, server.join_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    closed(&mut observe_warm).await;
    closed(&mut observe_dial).await;
    // The downstream reader stayed alive throughout drain. Any remaining
    // queued prefix must end short, because no complete upload was delivered.
    let observed = timeout(WAIT, async {
        let mut observed = first.len();
        while let Some(Ok(frame)) = held.frame().await {
            let data = frame.into_data().unwrap();
            assert!(data.iter().all(|&byte| byte == 0x6b));
            observed += data.len();
            assert!(observed < UPLOAD, "retired upload completed");
        }
        observed
    })
    .await
    .unwrap();
    assert!(observed < UPLOAD);
    released.add_permits(1);

    let Err(status) = old_route.unary_channel() else {
        panic!("old frontend admitted another request");
    };
    assert_eq!(status.code(), Code::Unavailable);
    let refused = timeout(WAIT, old_dispatch.oneshot(request("/stale", Body::empty())))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(refused.headers()["grpc-status"], "14");
    assert!(
        timeout(WAIT, old_raw.oneshot(request("/stale-raw", Body::empty())))
            .await
            .unwrap()
            .is_err()
    );

    // The first post-drain accept must be our positive control. A queued
    // connection from an old channel would have a different source address.
    let probe = timeout(WAIT, TcpStream::connect(address))
        .await
        .unwrap()
        .unwrap();
    let (_, peer) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
    assert_eq!(probe.local_addr().unwrap(), peer);
}

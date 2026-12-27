//! Check the exact HTTP/2 reply allowed to enroll a disposable owner.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use http_body_util::{BodyExt, Limited, StreamBody};
use hyper::{
    Request, Response,
    body::{Bytes, Frame, Incoming},
    header::HeaderMap,
    server::conn::http2,
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message;
use sha2::{Digest as _, Sha256};
use std::{
    convert::Infallible,
    fs,
    net::Ipv4Addr,
    path::Path,
    process::{Command, Output},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};
use support::TestRoot;
use tokio::{net::TcpListener, task::JoinSet};
use tonic::body::Body;
use wire::build::bazel::remote::execution::v2::{CacheCapabilities, ServerCapabilities};

const RPC: &str = "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities";
const PIN: &str = "x-forge-static-replica-v1";
const FIRST: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const SECOND: &str = "2222222222222222222222222222222222222222222222222222222222222222";
const TRAILER: &str = "3333333333333333333333333333333333333333333333333333333333333333";
const LIMIT: Duration = Duration::from_secs(12);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reply {
    Exact,
    ExtraMessage,
    NoCompletion,
    TrailerIdentity,
}

fn reply(pin: &'static str, mode: Reply) -> Response<Body> {
    let message = ServerCapabilities {
        cache_capabilities: Some(CacheCapabilities {
            digest_functions: vec![1],
            max_batch_total_size_bytes: 3 << 20,
            max_cas_blob_size_bytes: 16 << 20,
            ..Default::default()
        }),
        ..Default::default()
    }
    .encode_to_vec();
    let mut data = vec![0]; // One uncompressed gRPC message.
    data.extend(u32::try_from(message.len()).unwrap().to_be_bytes());
    data.extend(message);
    let data = Bytes::from(data);
    let mut frames = vec![Ok::<_, Infallible>(Frame::data(data.clone()))];
    if mode == Reply::ExtraMessage {
        frames.push(Ok(Frame::data(data)));
    }
    if mode != Reply::NoCompletion {
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", "0".parse().unwrap());
        if mode == Reply::TrailerIdentity {
            trailers.insert(PIN, TRAILER.parse().unwrap());
        }
        frames.push(Ok(Frame::trailers(trailers)));
    }
    // Emit wire frames directly. A generated unary server cannot represent
    // an extra message and could add successful trailers to the EOF control.
    Response::builder()
        .header("content-type", "application/grpc")
        .header(PIN, pin)
        .body(Body::new(StreamBody::new(tokio_stream::iter(frames))))
        .unwrap()
}

struct Owner {
    port: u16,
    calls: Arc<AtomicUsize>,
}

async fn owner(tasks: &mut JoinSet<()>, pin: &'static str, mode: Reply) -> Owner {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let calls = Arc::new(AtomicUsize::new(0));
    let served = Arc::clone(&calls);
    tasks.spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let handle = service_fn(move |request: Request<Incoming>| {
            let served = Arc::clone(&served);
            async move {
                assert_eq!(request.uri().path(), RPC);
                assert_eq!(request.method(), hyper::Method::POST);
                let query = Limited::new(request.into_body(), 128)
                    .collect()
                    .await
                    .unwrap()
                    .to_bytes();
                assert_eq!(
                    query.as_ref(),
                    b"\0\0\0\0\0",
                    "empty GetCapabilitiesRequest"
                );
                served.fetch_add(1, Relaxed);
                Ok::<_, Infallible>(reply(pin, mode))
            }
        });
        let _ = http2::Builder::new(TokioExecutor::new())
            .serve_connection(TokioIo::new(socket), handle)
            .await;
    });
    Owner { port, calls }
}

async fn enroll(actions: &Path, ports: [u16; 2]) -> Output {
    let actions = actions.to_owned();
    tokio::task::spawn_blocking(move || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command
            .env_clear()
            .arg("disposable-init")
            .arg(actions)
            .args(ports.map(|port| port.to_string()));
        process::output(&mut command, LIMIT, 4096).expect("bounded disposable-init")
    })
    .await
    .unwrap()
}

async fn enumeration(mode: Reply) {
    let root = TestRoot::new().unwrap();
    let actions = root.store("actions").unwrap();
    // The first valid owner proves enrollment cannot publish a partial
    // roster if the eventual failure comes from a later slot.
    let mut tasks = JoinSet::new();
    let first = owner(&mut tasks, FIRST, Reply::Exact).await;
    let second = owner(&mut tasks, SECOND, mode).await;
    let ports = [first.port, second.port];
    let result = enroll(&actions, ports).await;
    assert_eq!(first.calls.load(Relaxed), 1, "{result:?}");
    assert_eq!(second.calls.load(Relaxed), 1, "{result:?}");

    if mode == Reply::Exact {
        assert!(result.status.success(), "{result:?}");
        assert!(result.stderr.is_empty(), "{result:?}");
        let body = format!(
            "forge-disposable-sha256-v1\n{} {FIRST}\n{} {SECOND}\n",
            ports[0], ports[1]
        );
        let hash = Sha256::digest(body.as_bytes());
        assert_eq!(
            fs::read_to_string(actions.join("placement.v1")).unwrap(),
            format!("{body}sha256 {hash:x}\n")
        );
    } else {
        let names: Vec<_> = fs::read_dir(&actions)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(
            result.status.code(),
            Some(1),
            "{mode:?}: {result:?}; published {names:?}"
        );
        assert!(
            result.stdout.is_empty() && !result.stderr.is_empty(),
            "{mode:?}: {result:?}"
        );
        assert!(
            names.is_empty(),
            "{mode:?} left enrollment state: {names:?}"
        );
    }
}

#[tokio::test]
async fn enrolls_exact_standard_owner_replies() {
    enumeration(Reply::Exact).await;
}

#[tokio::test]
async fn refuses_a_second_capabilities_message() {
    enumeration(Reply::ExtraMessage).await;
}

#[tokio::test]
async fn refuses_eof_without_grpc_completion() {
    enumeration(Reply::NoCompletion).await;
}

#[tokio::test]
async fn refuses_an_identity_in_the_grpc_trailer() {
    enumeration(Reply::TrailerIdentity).await;
}

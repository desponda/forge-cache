//! Exercise record-shard completion through the public disposable edge.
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
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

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
    net::Ipv4Addr,
    process::Command,
    sync::{Arc, Mutex},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    net::{TcpListener, TcpSocket},
    task::JoinSet,
};
use tonic::{Code, Status, body::Body};
use wire::{
    build::bazel::remote::execution::v2::{ActionResult, Digest, ExecutedActionMetadata},
    forge::actions::v1::Record,
};
use wire_client::{Client, digest};

const START: Duration = Duration::from_secs(12);
const RPC: Duration = Duration::from_secs(8);
const PIN: &str = "x-forge-static-replica-v1";
const MEMBER: [u8; 32] = [0x11; 32];
const ACTION: &[u8] = b"record completion test action";
const FETCH: &str = "/forge.actions.v1.ActionRecords/Fetch";
const COMMIT: &str = "/forge.actions.v1.ActionRecords/Commit";

#[derive(Clone, Copy, Debug, Default)]
enum Reply {
    #[default]
    Exact,
    BadHttp,
    WrongType,
    MissingType,
    DuplicateType,
    WrongMember,
    WrongKey,
    WrongSize,
    BadChecksum,
    UnexpectedAckData,
    ExtraMessage,
    MissingMessage,
    MissingStatus,
    LateMissing,
    LateUnavailable,
    OpeningUnavailable,
}

#[derive(Default)]
struct Shard {
    mode: Reply,
    layout: Option<[u8; 32]>,
    saved: Option<Bytes>,
    fetches: usize,
    commits: usize,
}

fn checksum(record: &Record, data: &[u8]) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update(b"forge-action-record-v1\0");
    hash.update(&record.layout);
    hash.update(&record.member);
    hash.update(&record.key);
    hash.update(record.size.to_le_bytes());
    hash.update(data);
    hash.finalize().to_vec()
}

fn response(mode: Reply, record: &Record) -> Response<Body> {
    let builder = Response::builder();
    let builder = match mode {
        Reply::BadHttp => builder
            .status(503)
            .header("content-type", "application/grpc"),
        Reply::WrongType => builder.header("content-type", "text/plain"),
        Reply::MissingType => builder,
        Reply::DuplicateType => builder
            .header("content-type", "application/grpc")
            .header("content-type", "application/grpc+proto"),
        _ => builder.header("content-type", "application/grpc"),
    };
    if matches!(mode, Reply::OpeningUnavailable) {
        return builder
            .header("grpc-status", "14")
            .body(Body::empty())
            .unwrap();
    }

    let mut frames = Vec::new();
    if !matches!(mode, Reply::MissingMessage) {
        let message = record.encode_to_vec();
        let mut data = vec![0]; // compression flag
        data.extend(u32::try_from(message.len()).unwrap().to_be_bytes());
        data.extend(message);
        let data = Bytes::from(data);
        frames.push(Ok::<_, Infallible>(Frame::data(data.clone())));
        if matches!(mode, Reply::ExtraMessage) {
            frames.push(Ok(Frame::data(data)));
        }
    }
    if !matches!(mode, Reply::MissingStatus) {
        let status = match mode {
            Reply::LateMissing => "5",
            Reply::LateUnavailable => "14",
            _ => "0",
        };
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", status.parse().unwrap());
        frames.push(Ok(Frame::trailers(trailers)));
    }
    // Emit frames directly so the fixture can send impossible unary replies.
    builder
        .body(Body::new(StreamBody::new(tokio_stream::iter(frames))))
        .unwrap()
}

async fn record_rpc(
    request: Request<Incoming>,
    state: Arc<Mutex<Shard>>,
) -> Result<Response<Body>, Infallible> {
    assert_eq!(request.method(), hyper::Method::POST);
    let commit = match request.uri().path() {
        COMMIT => true,
        FETCH => false,
        path => panic!("unexpected record method {path}"),
    };
    let mut pins = request.headers().get_all(PIN).iter();
    assert_eq!(pins.next().unwrap().to_str().unwrap(), "11".repeat(32));
    assert!(pins.next().is_none());
    let wire = Limited::new(request.into_body(), 1024)
        .collect()
        .await
        .unwrap()
        .to_bytes();
    let (&[flag, a, b, c, d], payload) = wire.split_first_chunk::<5>().unwrap();
    assert_eq!(flag, 0);
    assert_eq!(u32::from_be_bytes([a, b, c, d]) as usize, payload.len());
    let mut record = Record::decode(payload).unwrap();
    let state = &mut *state.lock().unwrap();
    let layout = record.layout.as_slice().try_into().unwrap();
    assert_ne!(layout, [0; 32]);
    assert_eq!(*state.layout.get_or_insert(layout), layout);
    assert_eq!(record.member, MEMBER);
    let key: [u8; 32] = Sha256::digest(ACTION).into();
    assert_eq!(record.key, key);
    assert_eq!(record.size, ACTION.len() as u64);

    let mode = state.mode;
    let data = if commit {
        let data = record.data.take().expect("commit payload");
        assert_eq!(
            ActionResult::decode(data.as_ref()).unwrap(),
            action_result()
        );
        assert_eq!(record.checksum, checksum(&record, &data));
        // Apply the exact request even if its acknowledgement will fail.
        state.commits += 1;
        state.saved = Some(data.clone());
        Some(data)
    } else {
        assert!(record.data.is_none());
        assert!(record.checksum.is_empty());
        state.fetches += 1;
        state.saved.clone()
    };

    match mode {
        Reply::WrongMember => record.member[0] ^= 1,
        Reply::WrongKey => record.key[0] ^= 1,
        Reply::WrongSize => record.size += 1,
        _ => {}
    }
    // Bind the checksum to the reply's fields, including deliberate identity
    // mismatches. A forged identity with internally valid bytes must fail.
    record.checksum = data
        .as_deref()
        .map_or_else(Vec::new, |data| checksum(&record, data));
    if matches!(mode, Reply::BadChecksum) {
        record.checksum[0] ^= 1;
    }
    if !commit || matches!(mode, Reply::UnexpectedAckData) {
        record.data = data;
    }
    Ok(response(mode, &record))
}

fn serve(tasks: &mut JoinSet<()>, listener: TcpListener, shard: &Arc<Mutex<Shard>>) {
    let shard = Arc::clone(shard);
    tasks.spawn(async move {
        let mut connections = JoinSet::new();
        // The scenario offers fewer than 32 RPCs. Cap the number of accepted
        // connections independently of the edge's behavior on invalid replies.
        for _ in 0..32 {
            let (socket, _) = listener.accept().await.unwrap();
            let state = Arc::clone(&shard);
            connections.spawn(async move {
                let handle = service_fn(move |request| record_rpc(request, Arc::clone(&state)));
                let _ = http2::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(socket), handle)
                    .await;
            });
        }
        while connections.join_next().await.is_some() {}
    });
}

fn reserve() -> (TcpSocket, u16) {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
    let port = socket.local_addr().unwrap().port();
    (socket, port)
}

fn cli() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear();
    command
}

fn member(port: u16, pin_byte: &str) -> String {
    format!("{port}={}", pin_byte.repeat(32))
}

fn action_result() -> ActionResult {
    ActionResult {
        execution_metadata: Some(ExecutedActionMetadata {
            worker: "record-completion-fixture".into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn code(reply: Result<ActionResult, Status>, mode: Reply) -> Code {
    let Err(status) = reply else {
        panic!("{mode:?} unexpectedly returned success");
    };
    assert_ne!(status.code(), Code::DeadlineExceeded, "{mode:?}: {status}");
    status.code()
}

async fn check_replies(client: &Client, action: &Digest, shard: &Mutex<Shard>) {
    assert_eq!(
        code(client.action(action).await, Reply::Exact),
        Code::NotFound
    );
    let malformed = [
        Reply::BadHttp,
        Reply::WrongType,
        Reply::MissingType,
        Reply::DuplicateType,
    ];
    for mode in malformed {
        shard.lock().unwrap().mode = mode;
        assert_eq!(
            code(client.action(action).await, mode),
            Code::DataLoss,
            "{mode:?} concealed absence"
        );
    }
    shard.lock().unwrap().mode = Reply::Exact;
    assert_eq!(
        client.update(action, &action_result()).await.unwrap(),
        action_result()
    );
    assert_eq!(client.action(action).await.unwrap(), action_result());
    let mut fetches = 2 + malformed.len();
    let mut commits = 1;

    for mode in [
        Reply::WrongMember,
        Reply::WrongKey,
        Reply::WrongSize,
        Reply::BadChecksum,
        Reply::ExtraMessage,
        Reply::MissingMessage,
        Reply::MissingStatus,
        Reply::LateMissing,
        Reply::LateUnavailable,
    ]
    .into_iter()
    .chain(malformed)
    {
        shard.lock().unwrap().mode = mode;
        let status = code(client.action(action).await, mode);
        assert_ne!(status, Code::NotFound, "{mode:?} was reported as a miss");
        fetches += 1;
        assert_ne!(
            code(client.update(action, &action_result()).await, mode),
            Code::NotFound,
            "{mode:?} mutation was reported as a miss"
        );
        commits += 1;
        let state = shard.lock().unwrap();
        assert_eq!(state.fetches, fetches, "{mode:?} extra or missing fetch");
        assert_eq!(
            state.commits, commits,
            "{mode:?} mutation replay or no apply"
        );
    }

    shard.lock().unwrap().mode = Reply::UnexpectedAckData;
    assert_ne!(
        code(
            client.update(action, &action_result()).await,
            Reply::UnexpectedAckData,
        ),
        Code::NotFound,
    );
    commits += 1;
    assert_eq!(shard.lock().unwrap().commits, commits);

    shard.lock().unwrap().mode = Reply::OpeningUnavailable;
    assert_eq!(
        code(client.action(action).await, Reply::OpeningUnavailable),
        Code::Unavailable,
        "a live shard's status must remain a refusal"
    );
    shard.lock().unwrap().mode = Reply::Exact;
    assert_eq!(client.action(action).await.unwrap(), action_result());
    let state = shard.lock().unwrap();
    assert_eq!(state.fetches, fetches + 2);
    assert_eq!(state.commits, commits);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_record_completion_is_strict() {
    let root = TestRoot::new().unwrap();
    let layout = root.path().join("layout");
    let (selected, port) = reserve();
    let (_other, other_port) = reserve();
    let (_cas, cas_port) = reserve();
    let shard = Arc::new(Mutex::new(Shard::default()));
    let mut tasks = JoinSet::new();
    serve(&mut tasks, selected.listen(8).unwrap(), &shard);

    // Reserve the unused pins' ports without listening. This makes access to
    // the wrong slot fail promptly while preventing reuse by parallel tests.
    let mut actions = [member(port, "11"), member(other_port, "22")];
    let key = Sha256::digest(ACTION);
    if key[0] % 2 != 0 {
        actions.swap(0, 1);
    }
    let output = process::output(
        cli()
            .arg("disposable-layout")
            .arg(&layout)
            .arg(member(cas_port, "33"))
            .arg(actions.join(",")),
        START,
        4096,
    )
    .expect("bounded layout command");
    assert!(output.status.success(), "{output:?}");

    let mut command = cli();
    command.arg("disposable-edge").arg(&layout).arg("0");
    let mut edge = root.start(command, START).expect("disposable edge ready");
    let client = Client::new(&edge);
    let action = digest(ACTION);
    tokio::time::timeout(
        Duration::from_secs(45),
        check_replies(&client, &action, &shard),
    )
    .await
    .expect("record fixture deadline");
    let exit = edge.terminate(START).unwrap();
    assert!(exit.status.success(), "{exit:?}");
}

//! Public action hits through a disposable router with a scripted pinned owner.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(dead_code)]
#[path = "transport_pressure/frames.rs"]
mod frames;
#[allow(dead_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use frames::Frames;
use prost::{Message, bytes::Bytes};
use sha2::{Digest, Sha256};
use std::{
    future::{Future, poll_fn},
    io,
    net::Ipv4Addr,
    path::Path,
    pin::Pin,
    process::Command,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpSocket, TcpStream},
    sync::oneshot,
    task::JoinSet,
    time::timeout,
};
use tonic::{Code, Status, codegen::http};
use wire::{
    build::bazel::remote::execution::v2::{CacheCapabilities, ServerCapabilities},
    forge::migration::v1::Entry,
    google::bytestream::{ReadRequest, ReadResponse},
};
use wire_client::{Blob, Client, action_result, digest};

const RPC: Duration = Duration::from_secs(8);
const START: Duration = Duration::from_secs(10);
const PIN: &str = "x-forge-static-replica-v1";
const MEMBER: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const STALE: &str = "2222222222222222222222222222222222222222222222222222222222222222";
const VERIFY: &str = "/forge.migration.v1.ContentVerifier/Verify";
const READ: &str = "/google.bytestream.ByteStream/Read";
const CAPABILITIES: &str = "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities";
const DATA: &[u8] = &[0x6b; 4096];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reply {
    Exact,
    Missing,
    Unimplemented,
    RemoteUnavailable,
    StalePin,
    WrongDigest,
    WrongSize,
    MissingAfterHeaders,
    MissingAfterMessage,
    UnavailableAfterMessage,
    ExtraMessage,
    NoTrailers,
    ResetAfterHeaders,
}

#[derive(Debug, PartialEq, Eq)]
enum Visit {
    Capabilities,
    Read,
    Verify { reply: Reply, data_bytes: usize },
    ResetAfterFlushedHeaders,
}

struct Script {
    reply: Reply,
    visits: Vec<Visit>,
}

impl Script {
    fn push(&mut self, visit: Visit) {
        assert!(self.visits.len() < 24, "unexpected extra owner calls");
        self.visits.push(visit);
    }
}

// Observe actual outgoing HEADERS before deliberately resetting the TCP
// connection. Sending a response to h2 alone only queues those headers.
struct Observed {
    socket: TcpStream,
    sent: Arc<Mutex<Frames>>,
}

impl AsyncRead for Observed {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_read(cx, buf)
    }
}

impl AsyncWrite for Observed {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.socket).poll_write(cx, buf);
        if let Poll::Ready(Ok(n)) = &written {
            self.sent.lock().unwrap().feed(&buf[..*n]);
        }
        written
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}

type Connection = h2::server::Connection<Observed, Bytes>;

async fn drive<T>(connection: &mut Connection, work: impl Future<Output = T>) -> T {
    tokio::select! {
        result = timeout(RPC, work) => result.expect("owner fixture deadline"),
        closed = poll_fn(|cx| connection.poll_closed(cx)) => {
            panic!("owner connection closed before fixture barrier: {closed:?}")
        }
    }
}

async fn query(connection: &mut Connection, mut body: h2::RecvStream) -> Vec<u8> {
    drive(connection, async {
        let mut raw = Vec::new();
        while let Some(frame) = body.data().await {
            let frame = frame.unwrap();
            assert!(frame.len() <= 256 - raw.len(), "fixture request too large");
            raw.extend_from_slice(&frame);
            body.flow_control().release_capacity(frame.len()).unwrap();
        }
        assert!(
            raw.len() >= 5 && raw[0] == 0,
            "expected one uncompressed message"
        );
        assert_eq!(
            u32::from_be_bytes(raw[1..5].try_into().unwrap()) as usize,
            raw.len() - 5
        );
        raw.split_off(5)
    })
    .await
}

fn grpc(message: impl Message) -> Bytes {
    let mut encoded = vec![0];
    encoded.extend_from_slice(&(message.encoded_len() as u32).to_be_bytes());
    message.encode(&mut encoded).unwrap();
    encoded.into()
}

fn head() -> http::response::Builder {
    http::Response::builder().header("content-type", "application/grpc")
}

fn send(
    response: &mut h2::server::SendResponse<Bytes>,
    pin: Option<&str>,
    frames: &[Bytes],
    terminal: Option<&'static str>,
) {
    let mut head = head();
    if let Some(pin) = pin {
        head = head.header(PIN, pin);
    }
    let mut stream = response
        .send_response(head.body(()).unwrap(), false)
        .unwrap();
    for (i, frame) in frames.iter().enumerate() {
        stream
            .send_data(frame.clone(), terminal.is_none() && i + 1 == frames.len())
            .unwrap();
    }
    if let Some(code) = terminal {
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", http::HeaderValue::from_static(code));
        stream.send_trailers(trailers).unwrap();
    }
}

fn assert_request_pin(headers: &http::HeaderMap) {
    let mut pins = headers.get_all(PIN).iter();
    assert_eq!(
        pins.next().map(http::HeaderValue::as_bytes),
        Some(MEMBER.as_bytes())
    );
    assert!(pins.next().is_none(), "duplicate request pin");
}

fn verify_reply(
    response: &mut h2::server::SendResponse<Bytes>,
    mut entry: Entry,
    reply: Reply,
) -> usize {
    let status = match reply {
        Reply::Missing => Some("5"),
        Reply::Unimplemented => Some("12"),
        Reply::RemoteUnavailable => Some("14"),
        _ => None,
    };
    if let Some(status) = status {
        response
            .send_response(head().header("grpc-status", status).body(()).unwrap(), true)
            .unwrap();
        return 0;
    }

    if reply == Reply::WrongDigest {
        entry.digest[0] ^= 1;
    }
    if reply == Reply::WrongSize {
        entry.size += 1;
    }
    let pin = if reply == Reply::StalePin {
        STALE
    } else {
        MEMBER
    };
    let frame = grpc(entry);
    let (frames, terminal) = match reply {
        Reply::MissingAfterHeaders => (vec![], Some("5")),
        Reply::MissingAfterMessage => (vec![frame], Some("5")),
        Reply::UnavailableAfterMessage => (vec![frame], Some("14")),
        Reply::ExtraMessage => (vec![frame.clone(), frame], Some("0")),
        Reply::NoTrailers => (vec![frame], None),
        Reply::ResetAfterHeaders => unreachable!("reset needs a wire barrier"),
        _ => (vec![frame], Some("0")),
    };
    send(response, Some(pin), &frames, terminal);
    frames.iter().map(Bytes::len).sum()
}

async fn reset_after_headers(
    connection: &mut Connection,
    response: &mut h2::server::SendResponse<Bytes>,
    sent: &Mutex<Frames>,
) {
    let index = response.stream_id().as_u32() as usize / 2;
    let _open = response
        .send_response(head().header(PIN, MEMBER).body(()).unwrap(), false)
        .unwrap();
    timeout(
        RPC,
        poll_fn(|cx| {
            assert!(
                connection.poll_closed(cx).is_pending(),
                "connection closed before headers"
            );
            let stream = sent.lock().unwrap().side.streams[index];
            if stream.headers == 0 {
                return Poll::Pending;
            }
            assert_eq!(
                (stream.headers, stream.data_frames, stream.end),
                (1, 0, false)
            );
            Poll::Ready(())
        }),
    )
    .await
    .expect("flush success headers");
    // A PING sent after the observed HEADERS makes the peer process the
    // success envelope before the abortive close, without sending DATA.
    let mut ping = connection.ping_pong().unwrap();
    drive(connection, ping.ping(h2::Ping::opaque()))
        .await
        .unwrap();
}

async fn peer(socket: TcpStream, script: Arc<Mutex<Script>>) {
    socket.set_zero_linger().unwrap();
    let sent = Arc::new(Mutex::new(Frames::default()));
    let mut connection = timeout(
        RPC,
        h2::server::handshake(Observed {
            socket,
            sent: sent.clone(),
        }),
    )
    .await
    .unwrap()
    .unwrap();
    while let Some(Ok((request, mut response))) = connection.accept().await {
        assert_eq!(request.method(), http::Method::POST);
        let (head, input) = request.into_parts();
        let body = query(&mut connection, input).await;
        match head.uri.path() {
            CAPABILITIES => {
                assert!(body.is_empty());
                script.lock().unwrap().push(Visit::Capabilities);
                let response_body = ServerCapabilities {
                    cache_capabilities: Some(CacheCapabilities {
                        digest_functions: vec![1],
                        max_cas_blob_size_bytes: 16 << 20,
                        max_batch_total_size_bytes: 3 << 20,
                        ..Default::default()
                    }),
                    ..Default::default()
                };
                send(
                    &mut response,
                    Some(MEMBER),
                    &[grpc(response_body)],
                    Some("0"),
                );
            }
            READ => {
                assert_request_pin(&head.headers);
                let request = ReadRequest::decode(body.as_slice()).unwrap();
                let expected = digest(DATA);
                assert_eq!(
                    request.resource_name,
                    format!("blobs/{}/{}", expected.hash, expected.size_bytes)
                );
                assert_eq!((request.read_offset, request.read_limit), (0, 0));
                script.lock().unwrap().push(Visit::Read);
                send(
                    &mut response,
                    None,
                    &[grpc(ReadResponse {
                        data: Bytes::from_static(DATA),
                    })],
                    Some("0"),
                );
            }
            VERIFY => {
                assert_request_pin(&head.headers);
                let entry = Entry::decode(body.as_slice()).unwrap();
                assert_eq!(entry.digest.as_slice(), &Sha256::digest(DATA)[..]);
                assert_eq!(entry.size, DATA.len() as u64);
                let reply = script.lock().unwrap().reply;
                if reply == Reply::ResetAfterHeaders {
                    script.lock().unwrap().push(Visit::Verify {
                        reply,
                        data_bytes: 0,
                    });
                    reset_after_headers(&mut connection, &mut response, &sent).await;
                    script.lock().unwrap().push(Visit::ResetAfterFlushedHeaders);
                    // The accepted TCP socket has zero linger. Dropping
                    // the driver sends RST, without a gRPC or HTTP/2 close.
                    return;
                }
                let data_bytes = verify_reply(&mut response, entry, reply);
                script
                    .lock()
                    .unwrap()
                    .push(Visit::Verify { reply, data_bytes });
            }
            path => panic!("unexpected owner method {path}"),
        }
    }
}

async fn serve(
    listener: TcpListener,
    script: Arc<Mutex<Script>>,
    mut stopped: oneshot::Receiver<()>,
) {
    let mut peers = JoinSet::new();
    let mut accepted = 0;
    loop {
        tokio::select! {
            _ = &mut stopped => {
                peers.shutdown().await;
                return;
            }
            done = peers.join_next(), if !peers.is_empty() => done.unwrap().unwrap(),
            socket = listener.accept() => {
                let (socket, address) = socket.unwrap();
                assert!(address.ip().is_loopback());
                accepted += 1;
                assert!(accepted <= 8, "fixture accepted too many connections");
                peers.spawn(peer(socket, script.clone()));
            }
        }
    }
}

fn cli(verb: &str, dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(verb)
        .arg(dir);
    command
}

fn router(root: &TestRoot, dir: &Path, verify: bool) -> Service {
    let mut command = cli("disposable-router", dir);
    command.arg("0");
    if verify {
        command.env("FORGE_LOCAL_VERIFY", "1");
    }
    root.start(command, START)
        .expect("disposable router readiness")
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).unwrap();
    assert!(exit.status.success(), "{exit:?}");
}

fn bound_socket(port: u16) -> TcpSocket {
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, port).into()).unwrap();
    socket
}

fn verify_visit(script: &Mutex<Script>, call: Reply, from: usize) -> usize {
    let script = script.lock().unwrap();
    let [Visit::Verify { reply, data_bytes }] = &script.visits[from..] else {
        panic!(
            "expected exactly one Verify for {call:?}, got {:?}",
            &script.visits[from..]
        );
    };
    assert_eq!(*reply, call);
    *data_bytes
}

fn hard_failure(error: Status) {
    assert!(
        !matches!(error.code(), Code::NotFound | Code::DeadlineExceeded),
        "{error}"
    );
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("actions").unwrap();
    let listener = bound_socket(0).listen(8).unwrap();
    let address = listener.local_addr().unwrap();
    let script = Arc::new(Mutex::new(Script {
        reply: Reply::Exact,
        visits: Vec::new(),
    }));
    let (stop_owner, stopped) = oneshot::channel();
    let owner = tokio::spawn(serve(listener, script.clone(), stopped));
    let mut init = cli("disposable-init", &dir);
    init.arg(address.port().to_string());
    let outcome = tokio::task::spawn_blocking(move || process::output(&mut init, START, 4096))
        .await
        .unwrap()
        .unwrap();
    assert!(outcome.status.success(), "{outcome:?}");

    let blob = Blob::new(DATA);
    let action = digest(b"disposable receipt fixture action");
    let result = action_result(&[&blob], None);
    let baseline = router(&root, &dir, false);
    let client = Client::new(&baseline);
    assert_eq!(client.update(&action, &result).await.unwrap(), result);
    assert_eq!(client.action(&action).await.unwrap(), result);
    assert_eq!(
        script.lock().unwrap().visits,
        [Visit::Capabilities, Visit::Read, Visit::Read]
    );
    drop(client);
    stop(baseline);

    let enabled = router(&root, &dir, true);
    let client = Client::new(&enabled);
    for _ in 0..2 {
        let before = script.lock().unwrap().visits.len();
        assert_eq!(client.action(&action).await.unwrap(), result);
        let expected = grpc(Entry {
            digest: Sha256::digest(DATA).to_vec(),
            size: DATA.len() as u64,
        });
        assert_eq!(verify_visit(&script, Reply::Exact, before), expected.len());
        assert!(expected.len() <= 64 && expected.len() < DATA.len());
    }
    let before = script.lock().unwrap().visits.len();
    Client::new(&enabled).stream(&blob, 0, 0, Code::Ok).await;
    assert_eq!(client.update(&action, &result).await.unwrap(), result);
    assert_eq!(
        &script.lock().unwrap().visits[before..],
        [Visit::Read, Visit::Read]
    );

    for (reply, expected) in [
        (Reply::Missing, Some(Code::NotFound)),
        (Reply::Unimplemented, Some(Code::Unimplemented)),
        (Reply::RemoteUnavailable, Some(Code::Unavailable)),
        (Reply::StalePin, Some(Code::DataLoss)),
        (Reply::WrongDigest, Some(Code::DataLoss)),
        (Reply::WrongSize, Some(Code::DataLoss)),
        (Reply::MissingAfterHeaders, Some(Code::DataLoss)),
        (Reply::MissingAfterMessage, Some(Code::DataLoss)),
        (Reply::UnavailableAfterMessage, None),
        (Reply::ExtraMessage, Some(Code::DataLoss)),
        (Reply::NoTrailers, None),
    ] {
        let before = {
            let mut script = script.lock().unwrap();
            script.reply = reply;
            script.visits.len()
        };
        let error = client
            .action(&action)
            .await
            .expect_err("faulty receipt admitted");
        if let Some(code) = expected {
            assert_eq!(error.code(), code, "{reply:?}: {error}");
        } else {
            hard_failure(error);
        }
        verify_visit(&script, reply, before);
    }
    drop(client);
    stop(enabled);

    // Use a fresh HTTP/2 stream table so the independent outgoing frame
    // witness can see this request and the success headers that precede RST.
    let before = {
        let mut script = script.lock().unwrap();
        script.reply = Reply::ResetAfterHeaders;
        script.visits.len()
    };
    let reset = router(&root, &dir, true);
    hard_failure(
        Client::new(&reset)
            .action(&action)
            .await
            .expect_err("reset receipt admitted"),
    );
    assert_eq!(
        &script.lock().unwrap().visits[before..],
        [
            Visit::Verify {
                reply: Reply::ResetAfterHeaders,
                data_bytes: 0
            },
            Visit::ResetAfterFlushedHeaders
        ]
    );
    stop(reset);
    stop_owner.send(()).unwrap();
    timeout(RPC, owner).await.unwrap().unwrap();

    // A real TCP refusal on a fresh connection is absence. Reserve the
    // exact port without listening so no other test can start a peer there.
    let offline_port = bound_socket(address.port());
    offline_port.set_reuseaddr(false).unwrap();
    let error = timeout(RPC, TcpStream::connect(address))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
    let absent = router(&root, &dir, true);
    assert_eq!(
        Client::new(&absent)
            .action(&action)
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    stop(absent);
    drop(offline_port);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_local_receipts_are_fresh_exact_and_require_clean_completion() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("receipt wire fixture deadline");
}

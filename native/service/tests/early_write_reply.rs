//! A clean acknowledgement cannot stand in for an upload still blocked by HTTP/2 flow control.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use h2::server::{Connection, SendResponse};
use hyper::{HeaderMap, Method, Response, header::HeaderValue};
use prost::{Message, bytes::Bytes};
use sha2::{Digest, Sha256};
use std::{future::poll_fn, net::Ipv4Addr, time::Duration};
use support::{Service, TestRoot};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch},
    task::{JoinHandle, JoinSet},
    time::timeout,
};
use tonic::{Code, Request, transport::Endpoint};
use wire::{
    build::bazel::remote::execution::v2::ServerCapabilities,
    google::bytestream::{WriteRequest, WriteResponse, byte_stream_client::ByteStreamClient},
};

const CAPABILITIES: &str = "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities";
const WRITE: &str = "/google.bytestream.ByteStream/Write";
const PIN_HEADER: &str = "x-forge-static-replica-v1";
const PIN: &str = "4242424242424242424242424242424242424242424242424242424242424242";
const FRAME: usize = 64 << 10;
const SIZE: usize = FRAME + 17;
const WINDOW: u32 = 1024;
const DEFAULT_WINDOW: usize = 65_535;
const WAIT: Duration = Duration::from_secs(8);

type PeerConnection = Connection<TcpStream, Bytes>;

fn respond(mut response: SendResponse<Bytes>, message: impl Message, pin: Option<&'static str>) {
    let mut bytes = vec![0];
    bytes.extend(u32::try_from(message.encoded_len()).unwrap().to_be_bytes());
    message.encode(&mut bytes).unwrap();
    let mut headers = Response::builder().header("content-type", "application/grpc");
    if let Some(pin) = pin {
        headers = headers.header(PIN_HEADER, pin);
    }
    let mut stream = response
        .send_response(headers.body(()).unwrap(), false)
        .unwrap();
    stream.send_data(bytes.into(), false).unwrap();
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));
    stream.send_trailers(trailers).unwrap();
}

async fn capabilities(
    connection: &mut PeerConnection,
    mut request: h2::RecvStream,
    response: SendResponse<Bytes>,
) {
    let read = async {
        let mut envelope = Vec::new();
        while let Some(bytes) = request.data().await {
            let bytes = bytes.unwrap();
            assert!(bytes.len() <= 5 - envelope.len());
            envelope.extend_from_slice(&bytes);
        }
        assert_eq!(envelope, [0; 5]);
    };
    tokio::select! {
        () = read => respond(response, ServerCapabilities::default(), Some(PIN)),
        result = poll_fn(|cx| connection.poll_closed(cx)) => {
            panic!("enrollment connection closed before the request ended: {result:?}");
        }
    }
}

async fn blocked_prefix(connection: &mut PeerConnection, body: &mut h2::RecvStream) -> usize {
    let first_message_size = async {
        let mut header = [0; 5];
        let mut filled = 0;
        while filled < header.len() {
            let bytes = body
                .data()
                .await
                .expect("upload prefix")
                .expect("valid DATA");
            let copied = bytes.len().min(header.len() - filled);
            header[filled..filled + copied].copy_from_slice(&bytes[..copied]);
            filled += copied;
            // Deliberately retain all flow-control credit, including for
            // bytes that the fixture reads to decode the envelope.
        }
        assert_eq!(header[0], 0, "uncompressed first gRPC request");
        5 + u32::from_be_bytes(header[1..].try_into().unwrap()) as usize
    };
    tokio::select! {
        size = first_message_size => size,
        result = poll_fn(|cx| connection.poll_closed(cx)) => {
            panic!("upload connection closed before sending its prefix: {result:?}");
        }
    }
}

async fn serve(
    socket: TcpStream,
    pinned: bool,
    evidence: mpsc::Sender<usize>,
    mut release: watch::Receiver<bool>,
) {
    let mut connection = h2::server::Builder::new()
        .initial_window_size(WINDOW)
        .handshake::<_, Bytes>(socket)
        .await
        .expect("establish fixture HTTP/2 connection");
    while let Some(call) = connection.accept().await {
        let (request, response) = call.expect("valid HTTP/2 request");
        assert_eq!(request.method(), Method::POST);
        match request.uri().path() {
            CAPABILITIES if pinned => {
                assert!(!request.headers().contains_key(PIN_HEADER));
                capabilities(&mut connection, request.into_body(), response).await;
            }
            WRITE => {
                let pins = request.headers().get_all(PIN_HEADER);
                let mut pins = pins.iter();
                assert_eq!(
                    pins.next().map(HeaderValue::as_bytes),
                    pinned.then_some(PIN.as_bytes())
                );
                assert!(pins.next().is_none());
                let mut body = request.into_body();
                let first = blocked_prefix(&mut connection, &mut body).await;
                // The initial stream window can be larger before SETTINGS
                // takes effect. Even that window is too small to deliver
                // the first complete gRPC frame, let alone finish_write.
                assert!(first > DEFAULT_WINDOW);
                assert!(body.flow_control().used_capacity() < first);
                assert!(!body.is_end_stream());
                respond(
                    response,
                    WriteResponse {
                        committed_size: SIZE as i64,
                    },
                    None,
                );
                evidence
                    .try_send(first)
                    .expect("one early owner acknowledgement");

                // Keep the unread request alive until the downstream RPC
                // decides. Continue driving the connection to flush reply.
                tokio::select! {
                    result = release.changed() => { result.expect("release witness"); }
                    _ = poll_fn(|cx| connection.poll_closed(cx)) => {}
                }
                drop(body);
                return;
            }
            path => panic!("unexpected owner RPC {path}"),
        }
    }
}

struct EarlyOwner {
    port: u16,
    evidence: mpsc::Receiver<usize>,
    release: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl EarlyOwner {
    async fn start(pinned: bool) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (observed, evidence) = mpsc::channel(1);
        let (release, held) = watch::channel(false);
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            // Cluster enrollment and upload can use different channels.
            for _ in 0..if pinned { 2 } else { 1 } {
                let (socket, peer) = listener.accept().await.unwrap();
                assert!(peer.ip().is_loopback());
                connections.spawn(serve(socket, pinned, observed.clone(), held.clone()));
            }
            while let Some(result) = connections.join_next().await {
                result.expect("fixture owner task");
            }
        });
        Self {
            port,
            evidence,
            release,
            task,
        }
    }
}

impl Drop for EarlyOwner {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn assert_rejected(service: &Service, owner: &mut EarlyOwner) {
    let bytes: Vec<_> = (0..SIZE).map(|i| (i % 251) as u8).collect();
    let hash = Sha256::digest(&bytes);
    let mut request = Request::new(tokio_stream::iter([WriteRequest {
        resource_name: format!("uploads/early-reply/blobs/{hash:x}/{SIZE}"),
        data: bytes,
        write_offset: 0,
        finish_write: true,
    }]));
    request.set_timeout(WAIT);
    let mut client = ByteStreamClient::new(
        Endpoint::from_shared(format!("http://{}", service.ready.address))
            .unwrap()
            .connect_timeout(WAIT)
            .connect()
            .await
            .expect("connect to test relay"),
    );
    let (reply, first) = timeout(WAIT, async {
        tokio::join!(client.write(request), owner.evidence.recv())
    })
    .await
    .expect("early acknowledgement and relay verdict deadline");
    assert!(first.expect("owner sent the incomplete-upload witness") > DEFAULT_WINDOW);
    owner.release.send_replace(true);
    assert_eq!(
        reply
            .expect_err("relay acknowledged before the owner could receive finish_write")
            .code(),
        Code::DataLoss
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn frontend_refuses_a_clean_acknowledgement_from_a_flow_control_blocked_owner() {
    let mut peer = EarlyOwner::start(false).await;
    let root = TestRoot::new().unwrap();
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .arg("frontend")
        .arg(peer.port.to_string())
        .arg("0");
    let mut service = root.start(command, WAIT).unwrap();
    assert_rejected(&service, &mut peer).await;
    assert!(service.terminate(WAIT).unwrap().status.success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_cluster_refuses_a_clean_acknowledgement_from_a_flow_control_blocked_owner() {
    let mut peer = EarlyOwner::start(true).await;
    let root = TestRoot::new().unwrap();
    let mut owners = ["one", "two"].map(|name| {
        let dir = root.store(name).unwrap();
        root.start(root.owner(&dir, 0), WAIT).unwrap()
    });
    let [first, second] = owners.each_ref().map(|owner| owner.ready.address.port());
    let actions = root.store("actions").unwrap();
    let mut service = root
        .start(
            root.router(&actions, 0, &[[first, second, peer.port]]),
            WAIT,
        )
        .unwrap();
    assert_rejected(&service, &mut peer).await;
    assert!(service.terminate(WAIT).unwrap().status.success());
    for owner in &mut owners {
        assert!(owner.terminate(WAIT).unwrap().status.success());
    }
}

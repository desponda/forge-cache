use super::*;
use http_body_util::{BodyExt, StreamBody};
use hyper::{
    HeaderMap,
    body::{Bytes, Frame, Incoming},
    header::HeaderValue,
    server::conn::http2,
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{
    collections::VecDeque,
    convert::Infallible,
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Response, Streaming, codegen::BoxStream, transport::Server};
use wire::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadResponse, WriteRequest, WriteResponse,
    byte_stream_server::{ByteStream, ByteStreamServer},
};

const CANCEL: Duration = Duration::from_secs(3);
pub(super) const READ_PATH: &str = "/google.bytestream.ByteStream/Read";

enum Reply {
    Bytes(Vec<u8>),
    Fail(Status),
    Trailers(Vec<u8>),
    Held(Vec<u8>),
}

struct Step {
    request: ReadRequest,
    reply: Reply,
}

type Held = mpsc::Sender<Result<ReadResponse, Status>>;

#[derive(Clone)]
struct Owner {
    script: Arc<Mutex<VecDeque<Step>>>,
    held: mpsc::Sender<Held>,
}

#[tonic::async_trait]
impl ByteStream for Owner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let step = self
            .script
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected owner dispatch");
        assert_eq!(request.into_inner(), step.request);
        let (tx, rx) = mpsc::channel(2);
        let frame = |bytes| {
            Ok(ReadResponse {
                data: Bytes::from(bytes),
            })
        };
        match step.reply {
            Reply::Bytes(bytes) => tx.try_send(frame(bytes)).unwrap(),
            Reply::Fail(status) => return Err(status),
            Reply::Trailers(bytes) => {
                tx.try_send(frame(bytes)).unwrap();
                tx.try_send(Err(Status::aborted(
                    "fixture failed after sending full payload",
                )))
                .unwrap();
            }
            Reply::Held(bytes) => {
                if !bytes.is_empty() {
                    tx.try_send(frame(bytes)).unwrap();
                }
                self.held.try_send(tx).unwrap();
            }
        }
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn write(
        &self,
        _: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        Err(Status::unimplemented("write fixture"))
    }

    async fn query_write_status(
        &self,
        _: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        Err(Status::unimplemented("query fixture"))
    }
}

async fn listener() -> (TcpListener, SocketAddrV4) {
    let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let SocketAddr::V4(address) = socket.local_addr().unwrap() else {
        unreachable!()
    };
    (socket, address)
}

struct Peer {
    address: SocketAddrV4,
    script: Arc<Mutex<VecDeque<Step>>>,
    held: mpsc::Receiver<Held>,
    server: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Peer {
    async fn start() -> Self {
        let (socket, address) = listener().await;
        let (tx, held) = mpsc::channel(2);
        let script = Arc::new(Mutex::new(VecDeque::new()));
        let server = tokio::spawn(
            Server::builder()
                .add_service(ByteStreamServer::new(Owner {
                    script: Arc::clone(&script),
                    held: tx,
                }))
                .serve_with_incoming(TcpListenerStream::new(socket)),
        );
        Self {
            address,
            script,
            held,
            server,
        }
    }

    fn expect(&self, blob: &Blob, steps: impl IntoIterator<Item = (i64, Reply)>) {
        let mut script = self.script.lock().unwrap();
        assert!(
            script.is_empty(),
            "previous owner steps were never dispatched"
        );
        script.extend(steps.into_iter().map(|(limit, reply)| Step {
            request: blob.request(0, limit),
            reply,
        }));
    }

    fn remaining(&self) -> usize {
        self.script.lock().unwrap().len()
    }

    async fn entered(&mut self) -> Held {
        timeout(CANCEL, self.held.recv())
            .await
            .expect("held owner dispatch deadline")
            .unwrap()
    }

    async fn cancel(&mut self, client: &Channel, blob: &Blob, deadline: Duration) {
        let client = client.clone();
        let request = blob.request(0, 0);
        let call = tokio::spawn(async move { read(&client, request, &[], deadline).await });
        let held = self.entered().await;
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
        timeout(CANCEL, held.closed())
            .await
            .expect("owner body remained open after cancellation");
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.server.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_hit_discards_failed_fills_and_overlapping_misses_stay_independent() {
    let root = TestRoot::new().unwrap();
    let mut peer = Peer::start().await;
    let item = Blob::new(b"verified bytes");
    let good = || Reply::Bytes(item.bytes.clone());
    let mut oversized = item.bytes.clone();
    oversized.push(0);
    peer.expect(
        &item,
        [
            (0, Reply::Fail(Status::not_found("not seeded"))),
            (0, Reply::Bytes(item.bytes[1..].to_vec())),
            (0, Reply::Bytes(vec![42; item.bytes.len()])),
            (0, Reply::Bytes(oversized)),
            (0, Reply::Trailers(item.bytes.clone())),
            (0, Reply::Held(item.bytes.clone())),
            (0, Reply::Held(Vec::new())),
            (0, Reply::Held(Vec::new())),
            (0, good()),
        ],
    );
    let front = frontend(&root, peer.address.port(), Some(RAM), None);
    let client = connect(front.ready.address).await;
    for expected in [
        Code::NotFound,
        Code::DataLoss,
        Code::DataLoss,
        Code::DataLoss,
        Code::Aborted,
    ] {
        assert_eq!(read(&client, item.request(0, 0), &[], READ).await, expected);
    }
    peer.cancel(&client, &item, READ).await;
    assert_eq!(peer.remaining(), 3);

    let overlap = async {
        let first = peer.entered().await;
        let second = peer.entered().await;
        for held in [first, second] {
            held.try_send(Ok(ReadResponse {
                data: Bytes::copy_from_slice(&item.bytes),
            }))
            .unwrap();
        }
    };
    tokio::join!(
        exact(&client, &item, 0, 0, READ),
        exact(&client, &item, 0, 0, READ),
        overlap
    );
    assert_eq!(peer.remaining(), 1);
    exact(&client, &item, 1, 6, READ).await;
    assert_eq!(peer.remaining(), 1);

    let fresh = frontend(&root, peer.address.port(), Some(RAM), None);
    let other = connect(fresh.ready.address).await;
    exact(&other, &item, 0, 0, READ).await;
    assert_eq!(peer.remaining(), 0);
    drop((client, other));
    stop(fresh);
    stop(front);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn second_hit_counts_only_verified_full_reads_with_successful_trailers() {
    let root = TestRoot::new().unwrap();
    let mut peer = Peer::start().await;
    let front = frontend(&root, peer.address.port(), Some(1024), Some("second-hit"));
    let client = connect(front.ready.address).await;
    for (kind, code) in [
        ("range", Code::Ok),
        ("corrupt", Code::DataLoss),
        ("short", Code::DataLoss),
        ("missing", Code::NotFound),
        ("terminal", Code::Aborted),
        ("cancel", Code::Cancelled),
        ("terminal-after-first", Code::Aborted),
    ] {
        let item = Blob::new(format!("verified payload {kind}").into_bytes());
        let good = || Reply::Bytes(item.bytes.clone());
        let failed = match kind {
            "range" => Reply::Bytes(item.bytes[..3].to_vec()),
            "corrupt" => Reply::Bytes(vec![0; item.bytes.len()]),
            "short" => Reply::Bytes(item.bytes[1..].to_vec()),
            "missing" => Reply::Fail(Status::not_found("fixture miss")),
            "terminal" | "terminal-after-first" => Reply::Trailers(item.bytes.clone()),
            "cancel" => Reply::Held(item.bytes.clone()),
            _ => unreachable!(),
        };
        let failed_limit = if kind == "range" { 3 } else { 0 };
        let steps = if kind == "terminal-after-first" {
            [(0, good()), (0, failed), (0, good())]
        } else {
            [(failed_limit, failed), (0, good()), (0, good())]
        };
        peer.expect(&item, steps);
        if kind == "terminal-after-first" {
            exact(&client, &item, 0, 0, ADMISSION_READ).await;
        }
        match kind {
            "range" => exact(&client, &item, 0, 3, ADMISSION_READ).await,
            "cancel" => peer.cancel(&client, &item, ADMISSION_READ).await,
            _ => assert_eq!(
                read(&client, item.request(0, 0), &[], ADMISSION_READ).await,
                code,
                "{kind}"
            ),
        }
        if kind != "terminal-after-first" {
            exact(&client, &item, 0, 0, ADMISSION_READ).await;
            assert_eq!(peer.remaining(), 1, "{kind}: first verified full read");
        }
        exact(&client, &item, 0, 0, ADMISSION_READ).await;
        assert_eq!(peer.remaining(), 0, "{kind}: second verified full read");
        exact(&client, &item, 0, 3, ADMISSION_READ).await;
    }
    drop(client);
    stop(front);
}

#[derive(Clone, Copy)]
enum Completion {
    Missing,
    Conflicting,
    Success,
}

struct RawReads {
    calls: Arc<AtomicUsize>,
    server: JoinHandle<()>,
}

impl RawReads {
    fn calls(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }
}

impl Drop for RawReads {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn raw_reads(socket: TcpListener, item: &Blob, steps: &'static [Completion]) -> RawReads {
    let data = stall::envelope(&ReadResponse {
        data: Bytes::copy_from_slice(&item.bytes),
    });
    let expected = stall::envelope(&item.request(0, 0));
    let calls = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&calls);
    let server = tokio::spawn(async move {
        let (socket, _) = socket.accept().await.unwrap();
        http2::Builder::new(TokioExecutor::new())
            .serve_connection(
                TokioIo::new(socket),
                service_fn(move |request: hyper::Request<Incoming>| {
                    assert_eq!(request.uri().path(), READ_PATH);
                    let step = steps[count.fetch_add(1, Ordering::Relaxed)];
                    let data = data.clone();
                    let expected = expected.clone();
                    async move {
                        assert_eq!(
                            request.into_body().collect().await.unwrap().to_bytes(),
                            expected
                        );
                        let mut response =
                            hyper::Response::builder().header("content-type", "application/grpc");
                        let mut frames = vec![Ok::<_, Infallible>(Frame::data(data))];
                        let terminal = match step {
                            Completion::Missing => None,
                            Completion::Conflicting => {
                                response = response.header("grpc-status", "0");
                                Some("15")
                            }
                            Completion::Success => Some("0"),
                        };
                        if let Some(status) = terminal {
                            let mut trailers = HeaderMap::new();
                            trailers.insert("grpc-status", HeaderValue::from_static(status));
                            frames.push(Ok(Frame::trailers(trailers)));
                        }
                        Ok::<_, Infallible>(
                            response
                                .body(StreamBody::new(tokio_stream::iter(frames)))
                                .unwrap(),
                        )
                    }
                }),
            )
            .await
            .expect("serve raw owner replies");
    });
    RawReads { calls, server }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn complete_payload_without_grpc_status_never_publishes() {
    let root = TestRoot::new().unwrap();
    let (socket, address) = listener().await;
    let item = Blob::new(b"complete payload without a status");
    let raw = raw_reads(socket, &item, &[Completion::Missing; 2]);
    let front = frontend(&root, address.port(), Some(RAM), None);
    let client = connect(front.ready.address).await;
    for _ in 0..2 {
        assert_eq!(
            read(&client, item.request(0, 0), &[], READ).await,
            Code::Unknown
        );
    }
    assert_eq!(raw.calls(), 2);
    drop(client);
    stop(front);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conflicting_completion_never_counts_toward_second_hit() {
    let root = TestRoot::new().unwrap();
    let (socket, address) = listener().await;
    let item = Blob::new(b"verified payload with contradictory gRPC completion");
    let raw = raw_reads(
        socket,
        &item,
        &[
            Completion::Conflicting,
            Completion::Success,
            Completion::Success,
        ],
    );
    let front = frontend(&root, address.port(), Some(RAM), Some("second-hit"));
    let client = connect(front.ready.address).await;
    assert_eq!(
        read(&client, item.request(0, 0), &[], READ).await,
        Code::DataLoss
    );
    assert_eq!(raw.calls(), 1);

    // Both clean observations must reach the owner. Only the second clean
    // response may promote this key and serve the following range locally.
    for calls in [2, 3] {
        exact(&client, &item, 0, 0, READ).await;
        assert_eq!(raw.calls(), calls);
    }
    exact(&client, &item, 1, 3, READ).await;
    assert_eq!(raw.calls(), 3);
    drop(client);
    stop(front);
}

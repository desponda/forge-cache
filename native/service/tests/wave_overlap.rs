#![cfg(target_os = "linux")]
//! Exercise opt-in write overlap and strict trailer handling over real gRPC.

#[allow(dead_code)]
#[path = "telemetry/http.rs"]
mod http;
#[allow(dead_code)] // Only the router lifecycle is used here.
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Generated upstream bindings.
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use http_body_util::{BodyStream, StreamBody};
use hyper::{
    HeaderMap, Response as HttpResponse,
    body::{Body as HttpBody, Frame},
    header::HeaderValue,
};
use prost::{Message, bytes::Bytes};
use sha2::{Digest, Sha256};
use std::{
    net::Ipv4Addr,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, ready},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::{JoinSet, spawn_blocking},
    time::timeout,
};
use tokio_stream::{StreamExt, wrappers::TcpListenerStream};
use tonic::{
    Code, Request, Response, Status, Streaming,
    body::Body,
    codegen::BoxStream,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint, Server},
};
use tower::util::MapResponseLayer;
use wire::{
    build::bazel::remote::execution::v2::{
        BatchReadBlobsRequest, BatchReadBlobsResponse, Digest as BlobDigest,
        GetCapabilitiesRequest, ServerCapabilities,
        batch_read_blobs_response::Response as ReadItem,
        capabilities_server::{Capabilities, CapabilitiesServer},
        content_addressable_storage_client::ContentAddressableStorageClient,
        content_addressable_storage_server::{
            ContentAddressableStorage, ContentAddressableStorageServer,
        },
    },
    google::bytestream::{
        ReadRequest, ReadResponse, WriteRequest, WriteResponse,
        byte_stream_client::ByteStreamClient,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};

const PIN: &str = "x-forge-static-replica-v1";
const SIZE: usize = 128 * 1024 + 17;
const ARRIVAL_LIMIT: Duration = Duration::from_secs(2);
const CLIENT_LIMIT: Duration = Duration::from_secs(8);
const PEER_LIMIT: Duration = Duration::from_secs(5);
const CLEANUP_LIMIT: Duration = Duration::from_secs(2);
const STILL_PENDING: Duration = Duration::from_millis(100);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sent {
    Message,
    Trailer,
}

#[derive(Debug)]
enum Trailer {
    Ok,
    DataLoss,
}

struct Call {
    replica: usize,
    send_message: oneshot::Sender<()>,
    send_trailer: oneshot::Sender<Trailer>,
    sent: mpsc::Receiver<Sent>,
}

struct Gate {
    trailer: oneshot::Receiver<Trailer>,
    sent: mpsc::Sender<Sent>,
}

// HTTP extensions require Clone. The response body takes this one-shot gate
// once, after Tonic has encoded its normal response message and OK trailer.
#[derive(Clone)]
struct TrailerGate(Arc<Mutex<Option<Gate>>>);

fn gate_trailer(mut reply: HttpResponse<Body>) -> HttpResponse<Body> {
    if let Some(fault) = reply.extensions_mut().remove::<MalformedRead>() {
        match fault.kind {
            ReadFault::InitialSuccess => {
                assert!(
                    !reply.body().is_end_stream(),
                    "initial status must precede a body"
                );
                assert!(
                    reply
                        .headers_mut()
                        .insert("grpc-status", HeaderValue::from_static("0"))
                        .is_none()
                );
                fault.control.emitted.fetch_add(1, Ordering::Relaxed);
                return reply;
            }
            ReadFault::NoMessage => {
                let mut trailers = HeaderMap::new();
                trailers.insert("grpc-status", HeaderValue::from_static("0"));
                fault.control.emitted.fetch_add(1, Ordering::Relaxed);
                return reply.map(|_| {
                    Body::new(StreamBody::new(tokio_stream::once(Ok::<_, Status>(
                        Frame::trailers(trailers),
                    ))))
                });
            }
            _ => {}
        }
        return reply.map(|upstream| {
            Body::new(ReadBody {
                upstream,
                fault,
                tail: None,
            })
        });
    }
    let Some(gate) = reply.extensions_mut().remove::<TrailerGate>() else {
        return reply;
    };
    let Gate { trailer, sent } = gate.0.lock().unwrap().take().expect("one trailer gate");
    let mut trailer = Some(trailer);
    reply.map(|body| {
        let frames = BodyStream::new(body).then(move |frame| {
            let permit = if frame.as_ref().is_ok_and(Frame::is_trailers) {
                trailer.take()
            } else {
                None
            };
            let sent = sent.clone();
            async move {
                let frame = frame?;
                if frame.is_data() {
                    sent.try_send(Sent::Message)
                        .map_err(|_| Status::cancelled("fixture message observer closed"))?;
                    return Ok(frame);
                }
                let mut trailers = frame
                    .into_trailers()
                    .map_err(|_| Status::internal("expected gRPC trailers"))?;
                let permit =
                    permit.ok_or_else(|| Status::internal("missing fixture trailer gate"))?;
                let status = timeout(PEER_LIMIT, permit)
                    .await
                    .map_err(|_| Status::deadline_exceeded("fixture trailer gate timed out"))?
                    .map_err(|_| Status::cancelled("fixture trailer gate closed"))?;
                assert_eq!(trailers.get("grpc-status").unwrap(), "0");
                if matches!(status, Trailer::DataLoss) {
                    trailers.insert("grpc-status", HeaderValue::from_static("15"));
                }
                sent.try_send(Sent::Trailer)
                    .map_err(|_| Status::cancelled("fixture trailer observer closed"))?;
                Ok::<_, Status>(Frame::trailers(trailers))
            }
        });
        Body::new(StreamBody::new(frames))
    })
}

#[derive(Clone, Copy)]
enum ReadFault {
    ConflictingStatus,
    ExtraUnaryMessage,
    InitialSuccess,
    NoMessage,
    LateNotFound,
}

struct ReadControl {
    fault: Mutex<Option<ReadFault>>,
    emitted: AtomicUsize,
}

#[derive(Clone)]
struct MalformedRead {
    control: Arc<ReadControl>,
    kind: ReadFault,
    extra: Option<Bytes>,
}

struct ReadBody {
    upstream: Body,
    fault: MalformedRead,
    tail: Option<Frame<Bytes>>,
}

impl HttpBody for ReadBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        if let Some(tail) = self.tail.take() {
            return Poll::Ready(Some(Ok(tail)));
        }
        let frame = match ready!(Pin::new(&mut self.upstream).poll_frame(cx)) {
            Some(Ok(frame)) if frame.is_trailers() => frame,
            other => return Poll::Ready(other),
        };
        let mut trailers = frame.into_trailers().unwrap();
        assert_eq!(trailers.get("grpc-status").unwrap(), "0");
        self.fault.control.emitted.fetch_add(1, Ordering::Relaxed);
        let frame = match self.fault.kind {
            ReadFault::ExtraUnaryMessage => {
                self.tail = Some(Frame::trailers(trailers));
                Frame::data(
                    self.fault
                        .extra
                        .take()
                        .expect("encoded extra unary message"),
                )
            }
            ReadFault::ConflictingStatus => {
                trailers.append("grpc-status", HeaderValue::from_static("15"));
                assert!(
                    trailers
                        .get_all("grpc-status")
                        .iter()
                        .map(|v| v.as_bytes())
                        .eq([&b"0"[..], &b"15"[..]])
                );
                Frame::trailers(trailers)
            }
            ReadFault::LateNotFound => {
                trailers.insert("grpc-status", HeaderValue::from_static("5"));
                Frame::trailers(trailers)
            }
            ReadFault::InitialSuccess | ReadFault::NoMessage => {
                unreachable!("handled before body polling")
            }
        };
        Poll::Ready(Some(Ok(frame)))
    }
}

fn blob_resource(upload: &str) -> &str {
    upload.strip_prefix("uploads/wave-wire/").unwrap()
}

fn blob_digest(upload: &str) -> BlobDigest {
    let (path, size) = blob_resource(upload).rsplit_once('/').unwrap();
    BlobDigest {
        hash: path.strip_prefix("blobs/").unwrap().to_owned(),
        size_bytes: size.parse().unwrap(),
    }
}

#[derive(Clone)]
struct Peer {
    replica: usize,
    identity: MetadataValue<Ascii>,
    resource: Arc<str>,
    payload: Bytes,
    calls: mpsc::Sender<Call>,
    read_control: Arc<ReadControl>,
}

#[tonic::async_trait]
impl Capabilities for Peer {
    async fn get_capabilities(
        &self,
        _: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        let mut reply = Response::new(ServerCapabilities::default());
        reply.metadata_mut().insert(PIN, self.identity.clone());
        Ok(reply)
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Peer {
    async fn batch_read_blobs(
        &self,
        request: Request<BatchReadBlobsRequest>,
    ) -> Result<Response<BatchReadBlobsResponse>, Status> {
        assert_eq!(request.metadata().get(PIN), Some(&self.identity));
        let request = request.into_inner();
        let digest = blob_digest(&self.resource);
        assert_eq!(request.digests, std::slice::from_ref(&digest));
        assert_eq!(request.digest_function, 1);
        assert!(request.instance_name.is_empty());
        let mut reply = Response::new(BatchReadBlobsResponse {
            responses: vec![ReadItem {
                digest: Some(digest),
                data: self.payload.clone(),
                ..Default::default()
            }],
        });
        if let Some(fault) = *self.read_control.fault.lock().unwrap() {
            let extra = match fault {
                ReadFault::ExtraUnaryMessage => {
                    let message = reply.get_ref();
                    let len = u32::try_from(message.encoded_len()).unwrap();
                    let mut data = Vec::with_capacity(5 + len as usize);
                    data.push(0);
                    data.extend_from_slice(&len.to_be_bytes());
                    message.encode(&mut data).unwrap();
                    Some(Bytes::from(data))
                }
                _ => None,
            };
            reply.extensions_mut().insert(MalformedRead {
                control: self.read_control.clone(),
                kind: fault,
                extra,
            });
        }
        Ok(reply)
    }
}

#[tonic::async_trait]
impl ByteStream for Peer {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        assert_eq!(request.metadata().get(PIN), Some(&self.identity));
        let request = request.into_inner();
        assert_eq!(request.resource_name, blob_resource(&self.resource));
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        let payload = self.payload.clone();
        let frames = (0..payload.len()).step_by(32 << 10).map(move |offset| {
            Ok(ReadResponse {
                data: payload.slice(offset..(offset + (32 << 10)).min(payload.len())),
            })
        });
        let mut reply =
            Response::new(Box::pin(tokio_stream::iter(frames)) as BoxStream<ReadResponse>);
        if let Some(kind) = *self.read_control.fault.lock().unwrap() {
            assert!(matches!(
                kind,
                ReadFault::ConflictingStatus | ReadFault::InitialSuccess
            ));
            reply.extensions_mut().insert(MalformedRead {
                control: self.read_control.clone(),
                kind,
                extra: None,
            });
        }
        Ok(reply)
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        if request.metadata().get(PIN) != Some(&self.identity) {
            return Err(Status::failed_precondition("wrong fixture replica pin"));
        }
        let mut body = request.into_inner();
        timeout(PEER_LIMIT, async {
            let mut received = 0;
            let mut finished = false;
            while let Some(frame) = body.message().await? {
                let end = received + frame.data.len();
                let expected_name = if received == 0 { &*self.resource } else { "" };
                if finished
                    || frame.resource_name != expected_name
                    || frame.write_offset != received as i64
                    || end == received
                    || end > self.payload.len()
                    || frame.finish_write != (end == self.payload.len())
                    || frame.data != self.payload[received..end]
                {
                    return Err(Status::data_loss("unexpected upstream write frame"));
                }
                received = end;
                finished = frame.finish_write;
            }
            if finished && received == self.payload.len() {
                Ok(())
            } else {
                Err(Status::data_loss("short upstream upload"))
            }
        })
        .await
        .map_err(|_| Status::deadline_exceeded("fixture upload body timed out"))??;

        let (send_message, permit) = oneshot::channel();
        let (send_trailer, trailer) = oneshot::channel();
        let (sent, events) = mpsc::channel(2);
        self.calls
            .try_send(Call {
                replica: self.replica,
                send_message,
                send_trailer,
                sent: events,
            })
            .map_err(|_| Status::resource_exhausted("fixture call ledger full"))?;
        timeout(PEER_LIMIT, permit)
            .await
            .map_err(|_| Status::deadline_exceeded("fixture message gate timed out"))?
            .map_err(|_| Status::cancelled("fixture message gate closed"))?;
        let mut response = Response::new(WriteResponse {
            committed_size: self.payload.len() as i64,
        });
        response
            .extensions_mut()
            .insert(TrailerGate(Arc::new(Mutex::new(Some(Gate {
                trailer,
                sent,
            })))));
        Ok(response)
    }
}

struct Fixture {
    router: Service,
    servers: JoinSet<()>,
    client: ByteStreamClient<Channel>,
    cas: ContentAddressableStorageClient<Channel>,
    calls: mpsc::Receiver<Call>,
    resource: Arc<str>,
    payload: Bytes,
    read_control: Arc<ReadControl>,
}

impl Fixture {
    async fn start(read_fault: Option<ReadFault>) -> Self {
        let mut state = 42u32;
        let payload = Bytes::from(
            (0..SIZE)
                .map(|_| {
                    state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                    (state >> 24) as u8
                })
                .collect::<Vec<_>>(),
        );
        let resource: Arc<str> = format!(
            "uploads/wave-wire/blobs/{:x}/{SIZE}",
            Sha256::digest(&payload)
        )
        .into();
        let mut ports = [0; 3];
        let (events, calls) = mpsc::channel(3);
        let read_control = Arc::new(ReadControl {
            fault: Mutex::new(read_fault),
            emitted: AtomicUsize::new(0),
        });
        let mut servers = JoinSet::new();
        for (replica, port) in ports.iter_mut().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
                .await
                .expect("bind fixture replica on IPv4 loopback");
            *port = listener.local_addr().unwrap().port();
            let peer = Peer {
                replica,
                identity: format!("{:064x}", replica + 1).parse().unwrap(),
                resource: Arc::clone(&resource),
                payload: payload.clone(),
                calls: events.clone(),
                read_control: read_control.clone(),
            };
            servers.spawn(async move {
                Server::builder()
                    .layer(MapResponseLayer::new(gate_trailer))
                    .add_service(CapabilitiesServer::new(peer.clone()))
                    .add_service(ContentAddressableStorageServer::new(peer.clone()))
                    .add_service(ByteStreamServer::new(peer))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .expect("serve fixture replica");
            });
        }
        drop(events);
        // The router bootstraps identities through peers on this runtime.
        let router = spawn_blocking(move || {
            let root = TestRoot::new().expect("create fixture root");
            let dir = root.store("router").expect("create action directory");
            let mut command = root.router(&dir, 0, &[ports]);
            command
                .env("FORGE_CLUSTER_PARALLEL", "1")
                .env("FORGE_MIRROR_ACKS", "3");
            if read_fault.is_some() {
                command
                    .env("FORGE_FRONTEND_RAM_BYTES", SIZE.to_string())
                    .env("FORGE_FRONTEND_RAM_ADMISSION", "second-hit")
                    .env("FORGE_INVENTORY_PORT", "0");
            }
            root.start(command, Duration::from_secs(10))
                .expect("start fixture router")
        })
        .await
        .expect("router startup task");
        let channel = Endpoint::from_shared(format!("http://{}", router.ready.address))
            .unwrap()
            .connect_timeout(CLEANUP_LIMIT)
            .connect()
            .await
            .expect("connect to fixture router");
        Self {
            router,
            servers,
            cas: ContentAddressableStorageClient::new(channel.clone()),
            client: ByteStreamClient::new(channel),
            calls,
            resource,
            payload,
            read_control,
        }
    }

    async fn wave(
        &mut self,
        last_replica: usize,
        final_trailer: Trailer,
    ) -> Result<WriteResponse, Status> {
        let mut name = self.resource.to_string();
        let frames: Vec<_> = self
            .payload
            .chunks(32 * 1024)
            .scan(0, |offset, data| {
                let start = *offset;
                *offset += data.len();
                Some(WriteRequest {
                    resource_name: std::mem::take(&mut name),
                    write_offset: start as i64,
                    data: data.to_vec(),
                    finish_write: *offset == SIZE,
                })
            })
            .collect();
        let mut request = Request::new(tokio_stream::iter(frames));
        request.set_timeout(CLIENT_LIMIT);
        let upload = self.client.write(request);
        tokio::pin!(upload);

        let mut waiting = Vec::with_capacity(3);
        let mut seen = [false; 3];
        // Each peer reports only after its complete, exact body and clean EOF.
        // Do not grant the first response message until all three report.
        timeout(ARRIVAL_LIMIT, async {
            for _ in 0..3 {
                let call = tokio::select! {
                    result = &mut upload => panic!("upload completed before all three replicas arrived: {result:?}"),
                    call = self.calls.recv() => call.expect("fixture replicas are live"),
                };
                assert!(!std::mem::replace(&mut seen[call.replica], true), "duplicate peer dispatch");
                waiting.push(call);
            }
        }).await.expect("three full upstream writes must overlap before acknowledgement");

        waiting.sort_unstable_by_key(|call| call.replica);
        waiting.swap(last_replica, 2);
        let mut replies = Vec::with_capacity(3);
        for call in waiting {
            call.send_message
                .send(())
                .expect("release replica response message");
            replies.push((call.send_trailer, call.sent));
        }
        let [(first, mut one), (second, mut two), (last, mut three)] =
            replies.try_into().ok().unwrap();
        tokio::select! {
            result = &mut upload => panic!("upload completed before any upstream trailers: {result:?}"),
            () = wait_for([&mut one, &mut two, &mut three], Sent::Message) => {}
        }
        first.send(Trailer::Ok).expect("release first trailer");
        second.send(Trailer::Ok).expect("release second trailer");
        tokio::select! {
            result = &mut upload => panic!("upload completed before the last upstream trailer: {result:?}"),
            () = wait_for([&mut one, &mut two], Sent::Trailer) => {}
        }
        assert!(
            timeout(STILL_PENDING, &mut upload).await.is_err(),
            "strict upload completed with only two OK trailers"
        );
        last.send(final_trailer).expect("release last trailer");
        let result = timeout(CLIENT_LIMIT, &mut upload)
            .await
            .expect("fixture client deadline");
        wait_for([&mut three], Sent::Trailer).await;
        assert!(
            matches!(self.calls.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
            "unexpected extra upstream write"
        );
        result.map(Response::into_inner)
    }

    async fn read(&mut self, protocol: ReadProtocol) -> Result<(), Status> {
        match protocol {
            ReadProtocol::Batch => {
                let digest = blob_digest(&self.resource);
                let mut request = Request::new(BatchReadBlobsRequest {
                    digest_function: 1,
                    digests: vec![digest.clone()],
                    ..Default::default()
                });
                request.set_timeout(CLIENT_LIMIT);
                let reply = self.cas.batch_read_blobs(request).await?.into_inner();
                let [item] = reply.responses.as_slice() else {
                    panic!("expected one batch item")
                };
                assert_eq!(item.digest.as_ref(), Some(&digest));
                assert_eq!(item.compressor, 0);
                let code = item
                    .status
                    .as_ref()
                    .map_or(Code::Ok, |s| Code::from_i32(s.code));
                if code != Code::Ok {
                    assert!(item.data.is_empty(), "failed batch item exposed bytes");
                    return Err(Status::new(code, "batch item failed"));
                }
                assert_eq!(item.data, self.payload);
            }
            ReadProtocol::Stream => {
                let mut request = Request::new(ReadRequest {
                    resource_name: blob_resource(&self.resource).to_owned(),
                    ..Default::default()
                });
                request.set_timeout(CLIENT_LIMIT);
                let mut stream = self.client.read(request).await?.into_inner();
                let mut remaining = self.payload.as_ref();
                loop {
                    match stream.message().await {
                        Ok(Some(frame)) => {
                            assert!(!frame.data.is_empty());
                            remaining = remaining
                                .strip_prefix(frame.data.as_ref())
                                .expect("wrong stream bytes");
                        }
                        Ok(None) => {
                            assert!(remaining.is_empty(), "short successful stream");
                            break;
                        }
                        Err(error) => {
                            assert_eq!(remaining.len(), SIZE, "failed stream exposed bytes");
                            return Err(error);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn assert_ram(&self, fills: u64, keys: u64) {
        let report = http::scrape_while_busy(self.router.ready.inventory.unwrap()).await;
        for (name, count) in [
            ("verified_fills_total", fills),
            ("resident_keys", keys),
            ("resident_bytes", keys * SIZE as u64),
        ] {
            let prefix = format!("forge_cache_frontend_ram_{name} ");
            let mut values = report.lines().filter_map(|line| line.strip_prefix(&prefix));
            assert_eq!(
                values.next().unwrap().parse::<u64>().unwrap(),
                count,
                "{name}"
            );
            assert!(values.next().is_none(), "duplicate metric {name}");
        }
    }

    async fn finish(mut self) {
        drop(self.client);
        drop(self.cas);
        // Let the async runtime process HTTP/2 shutdown while the supervisor waits.
        let exit = tokio::task::spawn_blocking(move || self.router.terminate(CLEANUP_LIMIT))
            .await
            .expect("join router cleanup")
            .expect("terminate and reap fixture router");
        assert!(exit.status.success(), "{exit:?}");
        timeout(CLEANUP_LIMIT, self.servers.shutdown())
            .await
            .expect("fixture peer shutdown");
    }
}

#[derive(Clone, Copy)]
enum ReadProtocol {
    Batch,
    Stream,
}

async fn verify_read_completion(protocol: ReadProtocol, fault: ReadFault) {
    let mut fixture = Fixture::start(Some(fault)).await;
    for _ in 0..2 {
        let before = fixture.read_control.emitted.load(Ordering::Relaxed);
        let error = timeout(CLIENT_LIMIT, fixture.read(protocol))
            .await
            .expect("malformed RPC must finish")
            .expect_err("malformed owner completion accepted");
        assert_eq!(error.code(), Code::DataLoss, "{error}");
        assert!(
            fixture.read_control.emitted.load(Ordering::Relaxed) > before,
            "fault never reached the router's outbound read"
        );
        fixture.assert_ram(0, 0).await;
    }
    *fixture.read_control.fault.lock().unwrap() = None;
    // The first clean read must still be probationary. The second one publishes.
    for (fills, keys) in [(1, 0), (2, 1)] {
        timeout(CLIENT_LIMIT, fixture.read(protocol))
            .await
            .expect("clean RPC must finish")
            .expect("clean control returns the exact payload");
        fixture.assert_ram(fills, keys).await;
    }
    fixture.finish().await;
}

#[tokio::test]
async fn batch_ram_rejects_conflicting_status_trailers() {
    verify_read_completion(ReadProtocol::Batch, ReadFault::ConflictingStatus).await;
}

#[tokio::test]
async fn bytestream_ram_rejects_conflicting_status_trailers() {
    verify_read_completion(ReadProtocol::Stream, ReadFault::ConflictingStatus).await;
}

#[tokio::test]
async fn batch_ram_rejects_an_extra_unary_message() {
    verify_read_completion(ReadProtocol::Batch, ReadFault::ExtraUnaryMessage).await;
}

#[tokio::test]
async fn batch_ram_rejects_initial_success_before_owner_data() {
    verify_read_completion(ReadProtocol::Batch, ReadFault::InitialSuccess).await;
}

#[tokio::test]
async fn bytestream_ram_rejects_initial_success_before_owner_data() {
    verify_read_completion(ReadProtocol::Stream, ReadFault::InitialSuccess).await;
}

#[tokio::test]
async fn batch_ram_rejects_clean_eof_without_a_unary_message() {
    verify_read_completion(ReadProtocol::Batch, ReadFault::NoMessage).await;
}

#[tokio::test]
async fn batch_ram_treats_not_found_after_data_as_data_loss() {
    verify_read_completion(ReadProtocol::Batch, ReadFault::LateNotFound).await;
}

async fn wait_for<const N: usize>(calls: [&mut mpsc::Receiver<Sent>; N], event: Sent) {
    timeout(ARRIVAL_LIMIT, async {
        for call in calls {
            assert_eq!(call.recv().await, Some(event));
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for replica {event:?}"));
}

#[tokio::test]
async fn parallel_strict_writes_overlap_and_require_all_three_trailers() {
    let mut fixture = Fixture::start(None).await;
    let reply = fixture
        .wave(2, Trailer::Ok)
        .await
        .expect("all three replicas acknowledged");
    assert_eq!(reply.committed_size, SIZE as i64);

    // The same correct response messages arrive in these waves. Every peer
    // must be able to veto success with a late error, even as the final trailer.
    for replica in 0..3 {
        let error = fixture
            .wave(replica, Trailer::DataLoss)
            .await
            .expect_err("strict router accepted a bad final trailer");
        assert_eq!(error.code(), Code::DataLoss, "final replica {replica}");
    }
    fixture.finish().await;
}

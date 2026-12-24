#![cfg(target_os = "linux")]
//! Exercise opt-in write overlap and strict trailer handling over real gRPC.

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
use hyper::{Response as HttpResponse, body::Frame, header::HeaderValue};
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{
    net::Ipv4Addr,
    sync::{Arc, Mutex},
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
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint, Server},
};
use tower::util::MapResponseLayer;
use wire::{
    build::bazel::remote::execution::v2::{
        GetCapabilitiesRequest, ServerCapabilities,
        capabilities_server::{Capabilities, CapabilitiesServer},
    },
    google::bytestream::{
        WriteRequest, WriteResponse,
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

#[derive(Clone)]
struct Peer {
    replica: usize,
    identity: MetadataValue<Ascii>,
    resource: Arc<str>,
    payload: Bytes,
    calls: mpsc::Sender<Call>,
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
impl ByteStream for Peer {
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
    calls: mpsc::Receiver<Call>,
    resource: Arc<str>,
    payload: Bytes,
}

impl Fixture {
    async fn start() -> Self {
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
            };
            servers.spawn(async move {
                Server::builder()
                    .layer(MapResponseLayer::new(gate_trailer))
                    .add_service(CapabilitiesServer::new(peer.clone()))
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
            client: ByteStreamClient::new(channel),
            calls,
            resource,
            payload,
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

    async fn finish(mut self) {
        drop(self.client);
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
    let mut fixture = Fixture::start().await;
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

use super::{Authority, Cache, Cluster, Placement, api, connect, rotation};
use crate::{
    Store,
    cas_dir::Dir,
    incoming::{AdmissionLayer, bounded, member_header, preserve_request_errors},
    wire::google::bytestream::{
        QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
    },
};
use prost::{Message, bytes::Bytes};
use sha2::{Digest, Sha256};
use std::{net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Semaphore, oneshot},
    task::JoinHandle,
    time::timeout,
};
use tonic::{
    Code, Status,
    transport::{Channel, Endpoint, Server},
};

fn server() -> Server<tower::layer::util::Identity> {
    Server::builder()
        .max_concurrent_streams(8)
        .concurrency_limit_per_connection(8)
        .initial_stream_window_size(128 * 1024)
        .initial_connection_window_size(1024 * 1024)
        .timeout(Duration::from_secs(8))
}

struct Service {
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl Service {
    async fn stop(&mut self) {
        self.stop
            .take()
            .unwrap()
            .send(())
            .expect("listener running");
        (&mut self.task).await.expect("listener drained");
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Default)]
struct Fixture {
    services: Vec<Service>,
    volumes: Vec<Dir>,
}

impl Fixture {
    async fn listen(&mut self, routes: tonic::service::Routes, limits: AdmissionLayer) -> u16 {
        let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = socket.local_addr().unwrap().port();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            server()
                .layer(limits)
                .layer(tower::util::MapRequestLayer::new(preserve_request_errors))
                .add_routes(routes)
                .serve_with_incoming_shutdown(bounded(socket), async {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
        });
        self.services.push(Service {
            stop: Some(stop),
            task,
        });
        port
    }

    async fn triple(&mut self) -> ([u16; 3], [hyper::header::HeaderValue; 3], Cache) {
        let mut ports = [0; 3];
        let mut pins = Vec::new();
        for port in &mut ports {
            let dir = Dir::new();
            let mut store = Store::open(&dir.0, 1 << 20, 16, 32).unwrap();
            let pin = member_header(&store.ensure_member_id().unwrap());
            pins.push(pin.clone());
            *port = self
                .listen(
                    crate::owner_routes(Cache::new(store)).routes(),
                    AdmissionLayer::new(Some(pin)),
                )
                .await;
            self.volumes.push(dir);
        }
        let dir = Dir::new();
        let actions = Cache::new(Store::open(&dir.0, 1 << 20, 16, 32).unwrap());
        self.volumes.push(dir);
        (ports, pins.try_into().unwrap(), actions)
    }

    async fn finish(mut self) {
        // Stop ingress before its owners, after the test has dropped clients.
        for service in self.services.iter_mut().rev() {
            if service.stop.is_some() {
                timeout(Duration::from_secs(3), service.stop())
                    .await
                    .expect("bounded server drain");
            }
        }
    }
}

fn cluster(triple: [super::Frontend; 3], actions: Cache) -> Cluster {
    Cluster {
        shards: Arc::new(vec![triple]),
        actions: Authority::Local(actions),
        staging: None,
        ledger_generation: None,
        debt: None,
        tolerate_one: false,
        early_fallback: false,
        local_verify: false,
        spool: None,
        ram: None,
        proofs: Arc::default(),
        waves: None,
        rotation: Arc::new(rotation::Rotation::new(1)),
        placement: Arc::new(Placement::initial(1).unwrap()),
        metrics: None,
    }
}

async fn channel(port: u16) -> Channel {
    Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .timeout(Duration::from_secs(7))
        .connect()
        .await
        .unwrap()
}

async fn wait_slots(pool: &Semaphore, available: usize) {
    timeout(Duration::from_secs(3), async {
        while pool.available_permits() != available {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("transfer charge transition");
}

async fn split_write(client: &mut ByteStreamClient<Channel>, prefix: &str, bytes: &'static [u8]) {
    let mut first = frame(prefix, bytes);
    let tail = first.data.split_off(1);
    let name = first.resource_name.clone();
    first.finish_write = false;
    let finish = WriteRequest {
        resource_name: String::new(),
        write_offset: 1,
        data: tail,
        finish_write: true,
    };
    let reply = client
        .write(tokio_stream::iter([first, finish]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.committed_size, bytes.len() as i64);
    let reply = client
        .query_write_status(QueryWriteStatusRequest {
            resource_name: name,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(reply.complete);
    assert_eq!(reply.committed_size, bytes.len() as i64);
}
fn digest(data: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

fn frame(prefix: &str, bytes: &'static [u8]) -> WriteRequest {
    let digest = digest(bytes);
    WriteRequest {
        resource_name: format!(
            "{prefix}uploads/fixed/blobs/{}/{}",
            digest.hash, digest.size_bytes
        ),
        write_offset: 0,
        finish_write: true,
        data: bytes.to_vec(),
    }
}

fn read_request(prefix: &str, bytes: &[u8]) -> ReadRequest {
    let digest = digest(bytes);
    ReadRequest {
        resource_name: format!("{prefix}blobs/{}/{}", digest.hash, digest.size_bytes),
        ..Default::default()
    }
}

async fn exact(client: &mut ByteStreamClient<Channel>, prefix: &str, bytes: &[u8]) {
    let mut output = client
        .read(read_request(prefix, bytes))
        .await
        .unwrap()
        .into_inner();
    let mut actual = Vec::new();
    while let Some(part) = output.message().await.unwrap() {
        actual.extend_from_slice(&part.data);
        assert!(actual.len() <= bytes.len());
    }
    assert_eq!(actual, bytes);
}

async fn absent(client: &mut ByteStreamClient<Channel>, prefix: &str, bytes: &'static [u8]) {
    let read = client.read(read_request(prefix, bytes)).await.unwrap_err();
    assert_eq!(read.code(), Code::NotFound);
    let status = client
        .query_write_status(QueryWriteStatusRequest {
            resource_name: frame(prefix, bytes).resource_name,
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::NotFound);
}

struct Raw {
    response: h2::client::ResponseFuture,
    body: h2::SendStream<Bytes>,
    task: Driver,
}

struct Driver(JoinHandle<()>);

impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Driver {
    async fn close(mut self) {
        self.0.abort();
        if let Err(error) = (&mut self.0).await {
            assert!(error.is_cancelled());
        }
    }
}
async fn raw_request(port: u16) -> Raw {
    let socket = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .await
        .unwrap();
    let (client, connection) = h2::client::handshake(socket).await.unwrap();
    let task = Driver(tokio::spawn(async move {
        let _ = connection.await;
    }));
    let request = tonic::codegen::http::Request::post(format!(
        "http://127.0.0.1:{port}/google.bytestream.ByteStream/Write"
    ))
    .header("content-type", "application/grpc")
    .header("te", "trailers")
    .body(())
    .unwrap();
    let (response, body) = client
        .ready()
        .await
        .unwrap()
        .send_request(request, false)
        .unwrap();
    Raw {
        response,
        body,
        task,
    }
}

use tonic::codegen::http::{HeaderMap, StatusCode};

const DECODE_MESSAGE: &str = "failed to decode Protobuf message: invalid varint";

fn verify_no_ack(
    http: StatusCode,
    headers: &HeaderMap,
    trailers: &HeaderMap,
    nonempty_data: bool,
) -> Result<Status, &'static str> {
    if http != StatusCode::OK || nonempty_data {
        return Err("expected HTTP 200 without acknowledgement data");
    }
    let fields = |map: &HeaderMap, name: &'static str| map.get_all(name).iter().count();
    if fields(headers, "grpc-status") + fields(trailers, "grpc-status") != 1 {
        return Err("expected exactly one terminal gRPC status");
    }
    let (terminal, other) = if headers.contains_key("grpc-status") {
        (headers, trailers)
    } else {
        (trailers, headers)
    };
    if fields(terminal, "grpc-message") != 1 || fields(other, "grpc-message") != 0 {
        return Err("expected exactly one diagnostic with the terminal status");
    }
    let status = Status::from_header_map(terminal).ok_or("invalid gRPC status")?;
    if status.code() != Code::Internal || status.message() != DECODE_MESSAGE {
        return Err("unexpected decoder status or diagnostic");
    }
    Ok(status)
}

async fn malformed_tail(port: u16, first: WriteRequest) -> Status {
    let Raw {
        response,
        mut body,
        task,
    } = raw_request(port).await;
    let payload = first.encode_to_vec();
    let mut wire = Vec::new();
    wire.push(0);
    wire.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    wire.extend_from_slice(&payload);
    wire.extend_from_slice(&[0, 0, 0, 0, 1, 0xff]);
    body.send_data(Bytes::from(wire), true).unwrap();
    let (parts, mut body) = response.await.unwrap().into_parts();
    let mut frames = 0;
    let mut nonempty_data = false;
    while let Some(data) = body.data().await {
        frames += 1;
        assert!(frames <= 8, "too many response frames");
        let data = data.unwrap();
        nonempty_data |= !data.is_empty();
        if nonempty_data {
            break;
        }
    }
    assert!(!nonempty_data, "failed upload emitted acknowledgement data");
    let trailers = body.trailers().await.unwrap().unwrap_or_default();
    task.close().await;
    verify_no_ack(parts.status, &parts.headers, &trailers, nonempty_data).unwrap()
}

#[tokio::test]
async fn legacy_cluster_write_requires_clean_eof_and_recovers_after_cancel() {
    timeout(Duration::from_secs(25), async {
        let mut fixture = Fixture::default();
        let (ports, pins, actions) = fixture.triple().await;
        let mut peers = connect(vec![ports]).unwrap().remove(0);
        for (peer, pin) in peers.iter_mut().zip(pins) {
            peer.replica = Some(pin);
        }
        let active = peers[0].transfers.clone();
        let port = fixture
            .listen(
                crate::owner_routes(cluster(peers, actions)).routes(),
                AdmissionLayer::new(None),
            )
            .await;
        let mut client = ByteStreamClient::new(channel(port).await);
        let bytes = b"exact split result";
        split_write(&mut client, "", bytes).await;
        exact(&mut client, "", bytes).await;

        let rejected = b"cannot publish on a malformed tail";
        let failure = malformed_tail(port, frame("", rejected)).await;
        assert_eq!(failure.code(), Code::Internal);
        absent(&mut client, "", rejected).await;
        for owner in ports {
            absent(
                &mut ByteStreamClient::new(channel(owner).await),
                "",
                rejected,
            )
            .await;
        }

        // Verify real ingress charges before the first message. A fifth
        // writer refuses rather than allocating another staging buffer.
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(raw_request(port).await);
        }
        wait_slots(&active, 0).await;
        let busy = client
            .write(tokio_stream::iter([frame("", rejected)]))
            .await
            .unwrap_err();
        assert_eq!(
            (busy.code(), busy.message()),
            (Code::ResourceExhausted, "transfer capacity exhausted")
        );
        for Raw { mut body, task, .. } in held {
            body.send_reset(h2::Reason::CANCEL);
            task.close().await;
        }
        wait_slots(&active, 4).await;
        split_write(&mut client, "", rejected).await;
        exact(&mut client, "", rejected).await;
        for owner in ports {
            exact(
                &mut ByteStreamClient::new(channel(owner).await),
                "",
                rejected,
            )
            .await;
        }
        drop(client);
        fixture.finish().await;
    })
    .await
    .expect("legacy intake test deadline");
}

#[path = "namespace_compact.rs"]
mod namespace_compact;

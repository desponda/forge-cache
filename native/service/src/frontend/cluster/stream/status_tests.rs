//! Wire fixtures for forwarded recovery observations.
use super::*;
use crate::{
    Cache, Store,
    cas_dir::Dir,
    frontend::{
        cluster::{Authority, Placement, rotation},
        owner::Owner,
    },
    incoming::{REPLICA, member_header},
};
use http_body_util::{BodyExt, Limited, StreamBody};
use hyper::{
    HeaderMap, Method, Request as HttpRequest, Response as HttpResponse, body::Frame,
    server::conn::http2, service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message;
use std::{
    convert::Infallible,
    net::Ipv4Addr,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};
use tonic::{body::Body, transport::Endpoint};

const PATH: &str = "/google.bytestream.ByteStream/QueryWriteStatus";
const SIZE: i64 = 24;
const WAIT: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, Debug)]
enum Wire {
    Complete,
    Partial,
    Missing,
    Unavailable,
    ExtraPartial,
    LateNotFound,
    LateUnavailable,
    ConflictingTrailers,
}

fn query() -> QueryWriteStatusRequest {
    QueryWriteStatusRequest {
        resource_name: format!("uploads/recovery-proof/blobs/{}/{SIZE}", "a3".repeat(32)),
    }
}

fn frame(complete: bool) -> Frame<Bytes> {
    let payload = QueryWriteStatusResponse {
        committed_size: if complete { SIZE } else { 7 },
        complete,
    }
    .encode_to_vec();
    let mut bytes = vec![0];
    bytes.extend(u32::try_from(payload.len()).unwrap().to_be_bytes());
    bytes.extend(payload);
    Frame::data(bytes.into())
}

fn reply(wire: Wire) -> HttpResponse<Body> {
    match wire {
        Wire::Missing => return Status::not_found("owner has no upload").into_http(),
        Wire::Unavailable => return Status::unavailable("fixture owner unavailable").into_http(),
        _ => {}
    }
    let mut frames = vec![Ok::<_, Infallible>(frame(!matches!(wire, Wire::Partial)))];
    if matches!(wire, Wire::ExtraPartial) {
        frames.push(Ok(frame(false)));
    }
    let mut trailers = HeaderMap::new();
    let status = match wire {
        Wire::LateNotFound => "5",
        Wire::LateUnavailable => "14",
        _ => "0",
    };
    trailers.insert("grpc-status", status.parse().unwrap());
    if matches!(wire, Wire::ConflictingTrailers) {
        trailers.append("grpc-status", "5".parse().unwrap());
    }
    frames.push(Ok(Frame::trailers(trailers)));
    HttpResponse::builder()
        .header("content-type", "application/grpc")
        .body(Body::new(StreamBody::new(tokio_stream::iter(frames))))
        .unwrap()
}

struct Peer {
    frontend: Frontend,
    calls: Arc<AtomicUsize>,
    server: JoinHandle<()>,
}

impl Peer {
    async fn start(id: u8, wire: Wire) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let pin = member_header(&[id; 32]);
        let expected = pin.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let _ = http2::Builder::new(TokioExecutor::new())
                .serve_connection(
                    TokioIo::new(socket),
                    service_fn(move |request: HttpRequest<hyper::body::Incoming>| {
                        let observed = observed.clone();
                        let expected = expected.clone();
                        async move {
                            assert_eq!(request.method(), Method::POST);
                            assert_eq!(request.uri().path(), PATH);
                            let values = request.headers().get_all(REPLICA);
                            let mut pins = values.iter();
                            assert_eq!(pins.next(), Some(&expected));
                            assert!(pins.next().is_none());
                            let raw = Limited::new(request.into_body(), 256)
                                .collect()
                                .await
                                .unwrap()
                                .to_bytes();
                            let (header, payload) = raw.split_at(5);
                            assert_eq!(header[0], 0);
                            assert_eq!(
                                u32::from_be_bytes(header[1..].try_into().unwrap()) as usize,
                                payload.len()
                            );
                            assert_eq!(QueryWriteStatusRequest::decode(payload).unwrap(), query());
                            assert_eq!(observed.fetch_add(1, Relaxed), 0);
                            Ok::<_, Infallible>(reply(wire))
                        }
                    }),
                )
                .await;
        });
        let endpoint = Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_timeout(WAIT);
        let mut frontend = Frontend::new(Owner::new(endpoint, address.port()), false);
        frontend.replica = Some(pin);
        Self {
            frontend,
            calls,
            server,
        }
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.server.abort();
    }
}

const MALFORMED: [Wire; 4] = [
    Wire::ExtraPartial,
    Wire::LateNotFound,
    Wire::LateUnavailable,
    Wire::ConflictingTrailers,
];

#[tokio::test]
async fn frontend_query_rejects_a_contradicted_owner_observation() {
    for wire in MALFORMED
        .into_iter()
        .chain([Wire::Complete, Wire::Partial, Wire::Missing])
    {
        let peer = Peer::start(1, wire).await;
        let reply = timeout(
            WAIT,
            peer.frontend.query_write_status(Request::new(query())),
        )
        .await
        .expect("frontend status deadline");
        assert_eq!(peer.calls.load(Relaxed), 1);
        match wire {
            Wire::Complete | Wire::Partial => {
                let status = reply.unwrap().into_inner();
                assert_eq!(status.complete, matches!(wire, Wire::Complete));
                assert_eq!(
                    status.committed_size,
                    if status.complete { SIZE } else { 7 }
                );
            }
            Wire::Missing => {
                let status = reply.unwrap_err();
                assert_eq!(status.code(), Code::NotFound);
                assert_eq!(status.message(), "owner has no upload");
            }
            _ => assert_eq!(reply.unwrap_err().code(), Code::DataLoss, "{wire:?}"),
        }
    }
}

#[tokio::test]
async fn cluster_recovery_never_omits_or_accepts_a_contradicted_status() {
    let dir = Dir::new();
    let actions = Authority::Local(Cache::new(Store::open(&dir.0, 4096, 8, 16).unwrap()));
    for serial in [true, false] {
        for wire in MALFORMED.into_iter().chain([
            Wire::Complete,
            Wire::Partial,
            Wire::Missing,
            Wire::Unavailable,
        ]) {
            let peers = [
                Peer::start(1, wire).await,
                Peer::start(2, Wire::Complete).await,
                Peer::start(3, Wire::Complete).await,
            ];
            let cluster = Cluster {
                staging: None,
                spool: None,
                shards: Arc::new(vec![peers.each_ref().map(|peer| peer.frontend.clone())]),
                actions: actions.clone(),
                debt: None,
                tolerate_one: true,
                early_fallback: false,
                local_verify: false,
                ram: None,
                proofs: Arc::default(),
                waves: Some(Arc::default()),
                rotation: Arc::new(rotation::Rotation::new(1)),
                placement: Arc::new(Placement::initial(1).unwrap()),
                metrics: None,
            };
            let result = timeout(
                WAIT,
                cluster.upload_status_omitted(0, query(), SIZE as u64, serial),
            )
            .await
            .expect("cluster status deadline");
            assert_eq!(peers[0].calls.load(Relaxed), 1);
            match wire {
                Wire::Complete => assert!(!result.unwrap()),
                Wire::Partial => {
                    let status = result.unwrap_err();
                    assert_eq!(status.code(), Code::NotFound);
                    assert_eq!(status.message(), "incomplete replica");
                }
                Wire::Missing => assert_eq!(result.unwrap_err().code(), Code::NotFound),
                Wire::Unavailable => assert!(result.unwrap()),
                _ => assert_eq!(
                    result.unwrap_err().code(),
                    Code::DataLoss,
                    "{wire:?} serial={serial}",
                ),
            }
        }
    }
}

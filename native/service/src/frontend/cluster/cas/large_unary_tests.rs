use super::*;
use crate::{
    Cache, Store,
    cas_dir::Dir,
    frontend::{
        cluster::{Authority, Placement, connect, rotation},
        spool_lease::SpoolLease,
    },
    incoming::{REPLICA, large_member_pin, member_header},
};
use http_body_util::{BodyExt, Limited, StreamBody};
use hyper::{
    Request as HttpRequest, Response as HttpResponse,
    body::{Frame, Incoming},
    header::{HeaderMap, HeaderValue},
    server::conn::http2,
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{convert::Infallible, net::Ipv4Addr, sync::Arc};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tonic::body::Body;

const DATA: &[u8] = b"large profile buffered write";
const WAIT: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, Debug)]
enum Wire {
    Complete,
    Refused,
    Offline,
    ItemRefused,
    ExtraReply,
    LateUnavailable,
    ConflictingTrailers,
}

fn pin(slot: usize) -> HeaderValue {
    large_member_pin(&member_header(&[slot as u8 + 1; 32]))
}

fn digest() -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(DATA)),
        size_bytes: DATA.len() as i64,
    }
}

fn lookup() -> api::FindMissingBlobsRequest {
    api::FindMissingBlobsRequest {
        blob_digests: vec![digest()],
        digest_function: 1,
        ..Default::default()
    }
}

fn update() -> api::BatchUpdateBlobsRequest {
    api::BatchUpdateBlobsRequest {
        requests: vec![api::batch_update_blobs_request::Request {
            digest: Some(digest()),
            data: DATA.to_vec(),
            ..Default::default()
        }],
        digest_function: 1,
        ..Default::default()
    }
}

fn message(body: impl Message) -> Bytes {
    let payload = body.encode_to_vec();
    let mut wire = vec![0];
    wire.extend(u32::try_from(payload.len()).unwrap().to_be_bytes());
    wire.extend(payload);
    wire.into()
}

async fn respond(
    request: HttpRequest<Incoming>,
    pin: HeaderValue,
    wire: Wire,
) -> HttpResponse<Body> {
    let mut pins = request.headers().get_all(REPLICA).iter();
    assert_eq!(pins.next(), Some(&pin));
    assert!(pins.next().is_none());
    let (parts, body) = request.into_parts();
    let body = Limited::new(body, 1024).collect().await.unwrap().to_bytes();
    let (reply, contradiction) = match parts.uri.path() {
        "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs" => {
            assert_eq!(body, message(lookup()));
            (
                message(api::FindMissingBlobsResponse::default()),
                message(api::FindMissingBlobsResponse {
                    missing_blob_digests: vec![digest()],
                }),
            )
        }
        "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs" => {
            assert_eq!(body, message(update()));
            let ack = |status| {
                message(api::BatchUpdateBlobsResponse {
                    responses: vec![WriteItem {
                        digest: Some(digest()),
                        status,
                    }],
                })
            };
            let refused = || failure(Code::ResourceExhausted);
            (
                ack(if matches!(wire, Wire::ItemRefused) {
                    refused()
                } else {
                    None
                }),
                ack(refused()),
            )
        }
        method => panic!("unexpected owner method {method}"),
    };
    if matches!(wire, Wire::Refused) {
        return Status::unavailable("owner unavailable before reply").into_http();
    }
    let mut frames = vec![Ok::<_, Infallible>(Frame::data(reply))];
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));
    match wire {
        Wire::LateUnavailable => {
            trailers.insert("grpc-status", HeaderValue::from_static("14"));
        }
        Wire::ConflictingTrailers => {
            trailers.append("grpc-status", HeaderValue::from_static("15"));
        }
        Wire::ExtraReply => frames.push(Ok(Frame::data(contradiction))),
        _ => (),
    }
    frames.push(Ok(Frame::trailers(trailers)));
    HttpResponse::builder()
        .header("content-type", "application/grpc")
        .body(Body::new(StreamBody::new(tokio_stream::iter(frames))))
        .unwrap()
}

struct Lab {
    route: Cluster,
    _servers: JoinSet<()>,
    _offline: Vec<tokio::net::TcpSocket>,
    _dir: Dir,
}

impl Lab {
    async fn new(wire: [Wire; 3], parallel: bool) -> Self {
        let dir = Dir::new();
        let scratch = dir.0.join("scratch");
        std::fs::create_dir(&scratch).unwrap();
        let mut servers = JoinSet::new();
        let mut ports = [0; 3];
        let mut offline = Vec::new();
        for (slot, (port, wire)) in ports.iter_mut().zip(wire).enumerate() {
            if matches!(wire, Wire::Offline) {
                let socket = tokio::net::TcpSocket::new_v4().unwrap();
                socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
                *port = socket.local_addr().unwrap().port();
                offline.push(socket);
                continue;
            }
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let pin = pin(slot);
            servers.spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let _ = http2::Builder::new(TokioExecutor::new())
                    .serve_connection(
                        TokioIo::new(socket),
                        service_fn(move |request| {
                            let pin = pin.clone();
                            async move { Ok::<_, Infallible>(respond(request, pin, wire).await) }
                        }),
                    )
                    .await;
            });
        }
        let mut shards = connect(vec![ports]).unwrap();
        for (slot, peer) in shards[0].iter_mut().enumerate() {
            peer.replica = Some(pin(slot));
        }
        let mut store = Store::open_large_authority(&dir.0, 1 << 20, 16, 32, false).unwrap();
        store.accept_placement(1, [7; 32]).unwrap();
        let route = Cluster {
            shards: Arc::new(shards),
            actions: Authority::Local(Cache::new(store)),
            staging: None,
            ledger_generation: Some(1),
            debt: None,
            tolerate_one: true,
            early_fallback: false,
            local_verify: false,
            spool: Some(SpoolLease::open(&scratch, 2, 256 << 20).unwrap()),
            ram: None,
            proofs: Arc::default(),
            waves: parallel.then(Arc::default),
            rotation: Arc::new(rotation::Rotation::new(1)),
            placement: Arc::new(Placement::initial(1).unwrap()),
            metrics: None,
        };
        Self {
            route,
            _servers: servers,
            _offline: offline,
            _dir: dir,
        }
    }

    async fn write(&self) -> Result<Vec<WriteItem>, Status> {
        timeout(WAIT, self.route.batch_update_blobs(Request::new(update())))
            .await
            .expect("test update deadline")
            .map(|reply| reply.into_inner().responses)
    }

    async fn missing(&self) -> Result<Vec<api::Digest>, Status> {
        timeout(WAIT, self.route.find_missing_blobs(Request::new(lookup())))
            .await
            .expect("test lookup deadline")
            .map(|reply| reply.into_inner().missing_blob_digests)
    }

    async fn has_debt(&self) -> bool {
        let (key, size) = parse(&digest()).unwrap();
        timeout(WAIT, self.route.repair_pending(key, size))
            .await
            .expect("test ledger deadline")
            .unwrap()
    }
}

#[tokio::test]
async fn contradictory_owner_reply_cannot_supply_presence_or_debt_evidence() {
    for wire in [
        Wire::ExtraReply,
        Wire::LateUnavailable,
        Wire::ConflictingTrailers,
    ] {
        // An extra reply could make two apparent acknowledgements alongside
        // a genuine omission. A late failure after data cannot itself be
        // treated as a genuine omission alongside two clean replies.
        let first = if matches!(wire, Wire::ExtraReply) {
            Wire::Offline
        } else {
            Wire::Complete
        };
        for parallel in [false, true] {
            let lab = Lab::new([first, Wire::Complete, wire], parallel).await;
            assert_eq!(
                lab.write().await.unwrap_err().code(),
                Code::DataLoss,
                "{wire:?}"
            );
            assert!(!lab.has_debt().await, "{wire:?}");

            // An existing ticket must not rescue a contradicted presence reply.
            timeout(WAIT, lab.route.record(vec![parse(&digest()).unwrap()]))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                lab.missing().await.unwrap_err().code(),
                Code::DataLoss,
                "{wire:?}"
            );
        }
    }
}

#[tokio::test]
async fn remote_unavailable_is_not_a_local_disconnect() {
    for parallel in [true, false] {
        let lab = Lab::new([Wire::Refused, Wire::Complete, Wire::Complete], parallel).await;
        assert_eq!(lab.write().await.unwrap_err().code(), Code::Unavailable);
        assert_eq!(lab.missing().await.unwrap_err().code(), Code::Unavailable);
        assert!(!lab.has_debt().await);
    }
}

#[tokio::test]
async fn clean_omission_and_item_refusal_keep_their_existing_meaning() {
    let healthy = Lab::new([Wire::Offline, Wire::Complete, Wire::Complete], false).await;
    assert_eq!(healthy.missing().await.unwrap(), [digest()]);
    let acks = healthy.write().await.unwrap();
    assert_eq!(acks.len(), 1);
    assert_eq!(acks[0].digest, Some(digest()));
    assert_eq!(code(acks[0].status.as_ref()), Code::Ok);
    assert!(healthy.has_debt().await);
    assert!(healthy.missing().await.unwrap().is_empty());

    let refused = Lab::new([Wire::Offline, Wire::Complete, Wire::ItemRefused], false).await;
    let acks = refused.write().await.unwrap();
    assert_eq!(acks.len(), 1);
    assert_eq!(acks[0].digest, Some(digest()));
    assert_eq!(code(acks[0].status.as_ref()), Code::ResourceExhausted);
    assert!(!refused.has_debt().await);
}

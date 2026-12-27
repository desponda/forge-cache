use super::*;
use crate::{
    Cache, Store,
    cas_dir::Dir,
    frontend::cluster::Placement,
    frontend::owner::Owner,
    incoming::{REPLICA, member_header},
};
use http_body_util::{BodyExt, Limited, StreamBody};
use hyper::{
    HeaderMap, Request as HttpRequest, Response as HttpResponse, body::Frame, header::HeaderValue,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message;
use std::{
    convert::Infallible,
    net::Ipv4Addr,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::{net::TcpListener, sync::Semaphore, task::JoinHandle, time::timeout};
use tokio_stream::StreamExt as _;
use tonic::{Code, body::Body, transport::Endpoint};

const PAYLOAD: &[u8] = b"0123456789";
const ID: [u8; 32] = [7; 32];

#[derive(Clone, Copy)]
enum Reply {
    Exact,
    Empty,
    Missing,
    GatewayMissing,
    GatewayHit,
    WrongMember,
    Unavailable,
    CorruptTail,
    Truncated,
    LateMissing,
    LateMissingWithoutData,
    ConflictingTrailers,
}

fn data_frame(bytes: &[u8]) -> Frame<Bytes> {
    let message = ReadResponse {
        data: Bytes::copy_from_slice(bytes),
    }
    .encode_to_vec();
    let mut encoded = vec![0];
    encoded.extend_from_slice(&(message.len() as u32).to_be_bytes());
    encoded.extend_from_slice(&message);
    Frame::data(encoded.into())
}

async fn reply(
    request: HttpRequest<hyper::body::Incoming>,
    wire: Reply,
    pin: HeaderValue,
) -> Result<HttpResponse<Body>, Infallible> {
    assert_eq!(request.uri().path(), "/google.bytestream.ByteStream/Read");
    assert_eq!(request.headers()[REPLICA], pin);
    let body = Limited::new(request.into_body(), 1024)
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(body[0], 0);
    assert_eq!(
        body.len(),
        5 + u32::from_be_bytes(body[1..5].try_into().unwrap()) as usize
    );
    let read = ReadRequest::decode(body.slice(5..)).unwrap();
    assert_eq!((read.read_offset, read.read_limit), (0, 0));
    let data = if matches!(wire, Reply::Empty) {
        &[][..]
    } else {
        PAYLOAD
    };
    assert_eq!(
        read.resource_name,
        format!("blobs/{:x}/{}", Sha256::digest(data), data.len())
    );

    let frames = match wire {
        Reply::Missing => return Ok(Status::not_found("missing blob").into_http()),
        Reply::GatewayMissing => {
            let mut response = Status::not_found("upstream absent").into_http();
            *response.status_mut() = hyper::StatusCode::BAD_GATEWAY;
            return Ok(response);
        }
        Reply::WrongMember => {
            return Ok(Status::unavailable(crate::incoming::WRONG_MEMBER).into_http());
        }
        Reply::Unavailable => return Ok(Status::unavailable("owner unavailable").into_http()),
        Reply::Exact | Reply::GatewayHit | Reply::LateMissing | Reply::ConflictingTrailers => {
            vec![data_frame(&data[..3]), data_frame(&data[3..])]
        }
        Reply::Truncated => vec![data_frame(&data[..3])],
        Reply::CorruptTail => vec![data_frame(b"012345678X")],
        Reply::Empty | Reply::LateMissingWithoutData => Vec::new(),
    };
    let mut trailers = HeaderMap::new();
    let status = if matches!(wire, Reply::LateMissing | Reply::LateMissingWithoutData) {
        "5"
    } else {
        "0"
    };
    trailers.insert("grpc-status", status.parse().unwrap());
    if matches!(wire, Reply::ConflictingTrailers) {
        trailers.append("grpc-status", "5".parse().unwrap());
    }
    let frames = frames
        .into_iter()
        .chain([Frame::trailers(trailers)])
        .map(Ok::<_, Infallible>);
    Ok(HttpResponse::builder()
        .status(if matches!(wire, Reply::GatewayHit) {
            hyper::StatusCode::BAD_GATEWAY
        } else {
            hyper::StatusCode::OK
        })
        .header("content-type", "application/grpc")
        .body(Body::new(StreamBody::new(tokio_stream::iter(frames))))
        .unwrap())
}

fn peer(port: u16) -> Frontend {
    let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}")).unwrap();
    let mut peer = Frontend::new(Owner::new(endpoint, port), false);
    peer.replica = Some(member_header(&ID));
    peer
}

async fn owner(wire: Reply) -> (Frontend, JoinHandle<()>) {
    let (peer, _, task) = observed_owner(wire, member_header(&ID)).await;
    (peer, task)
}

async fn observed_owner(
    wire: Reply,
    pin: HeaderValue,
) -> (Frontend, Arc<AtomicUsize>, JoinHandle<()>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let mut peer = peer(listener.local_addr().unwrap().port());
    peer.replica = Some(pin.clone());
    let requests = Arc::new(AtomicUsize::new(0));
    let seen = requests.clone();
    let task = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let handler = hyper::service::service_fn(move |request| {
            seen.fetch_add(1, Ordering::Relaxed);
            reply(request, wire, pin.clone())
        });
        hyper::server::conn::http2::Builder::new(TokioExecutor::new())
            .serve_connection(TokioIo::new(socket), handler)
            .await
            .unwrap();
    });
    (peer, requests, task)
}

fn router(peer: Frontend, dir: &Dir) -> Disposable {
    Disposable {
        ram: None,
        growth: None,
        local_verify: false,
        spool: None,
        owners: Arc::from([peer]),
        placement: Arc::new(Placement::initial(1).unwrap()),
        actions: super::super::records::Records::Local(Cache::new(
            Store::open(&dir.0, 4096, 8, 16).unwrap(),
        )),
        handoff: None,
    }
}

fn read_request(data: &[u8], offset: i64, limit: i64) -> Request<ReadRequest> {
    Request::new(ReadRequest {
        resource_name: format!("blobs/{:x}/{}", Sha256::digest(data), data.len()),
        read_offset: offset,
        read_limit: limit,
    })
}

#[tokio::test]
async fn rf1_reads_verify_full_bytes_and_terminal_status_before_slicing() {
    let dir = Dir::new();
    for (wire, expected) in [
        (Reply::Missing, Code::NotFound),
        (Reply::WrongMember, Code::Unavailable),
        (Reply::Unavailable, Code::Unavailable),
        (Reply::CorruptTail, Code::DataLoss),
        (Reply::Truncated, Code::DataLoss),
        (Reply::LateMissing, Code::DataLoss),
        (Reply::LateMissingWithoutData, Code::DataLoss),
        (Reply::ConflictingTrailers, Code::DataLoss),
    ] {
        let (peer, task) = owner(wire).await;
        let router = router(peer, &dir);
        let result = router.read(read_request(PAYLOAD, 1, 2)).await;
        match result {
            Err(error) => assert_eq!(error.code(), expected, "{error:?}"),
            Ok(_) => panic!("an invalid owner proof opened a downstream stream"),
        }
        task.abort();
    }

    for (wire, data, offset, limit, expected) in [
        (Reply::Exact, PAYLOAD, 1, 2, &PAYLOAD[1..3]),
        (Reply::Exact, PAYLOAD, PAYLOAD.len() as i64, 0, &[][..]),
        (Reply::Empty, &[][..], 0, 0, &[][..]),
    ] {
        let (peer, task) = owner(wire).await;
        let router = router(peer, &dir);
        let mut body = router
            .read(read_request(data, offset, limit))
            .await
            .unwrap()
            .into_inner();
        if !expected.is_empty() {
            assert_eq!(body.next().await.unwrap().unwrap().data.as_ref(), expected);
        }
        assert!(body.next().await.is_none());
        task.abort();
    }
}

#[tokio::test]
async fn rf1_write_status_uses_fresh_pinned_proof_and_preserves_hard_errors() {
    let dir = Dir::new();
    for (wire, expected) in [
        (Reply::Exact, None),
        (Reply::Missing, Some(Code::NotFound)),
        (Reply::WrongMember, Some(Code::Unavailable)),
        (Reply::CorruptTail, Some(Code::DataLoss)),
    ] {
        let (peer, task) = owner(wire).await;
        let router = router(peer, &dir);
        let mut request = read_request(PAYLOAD, 0, 0).into_inner().resource_name;
        request.insert_str(0, "uploads/status/");
        let status = router
            .query_write_status(Request::new(QueryWriteStatusRequest {
                resource_name: request,
            }))
            .await;
        match expected {
            Some(code) => assert_eq!(status.unwrap_err().code(), code),
            None => {
                let status = status.unwrap().into_inner();
                assert!(status.complete);
                assert_eq!(status.committed_size, PAYLOAD.len() as i64);
            }
        }
        task.abort();
    }
}

#[tokio::test]
async fn rf1_response_keeps_its_transfer_slot_until_the_last_slice_drops() {
    let slots = Arc::new(Semaphore::new(1));
    let permit = slots.clone().try_acquire_owned().unwrap();
    let mut frames = response_frames(
        Bytes::from(vec![42; FRAME + 1]),
        permit,
        Instant::now() + Duration::from_secs(1),
    );
    let prefix = frames.next().await.unwrap().unwrap();
    assert_eq!(prefix.data.len(), FRAME);
    drop(frames);
    assert_eq!(slots.available_permits(), 0);
    drop(prefix);
    assert_eq!(slots.available_permits(), 1);
}

#[tokio::test]
async fn rf1_handoff_range_keeps_the_original_byte_lease_without_copying() {
    struct HandoffBytes {
        data: Vec<u8>,
        _keep: Arc<()>,
    }
    impl AsRef<[u8]> for HandoffBytes {
        fn as_ref(&self) -> &[u8] {
            &self.data
        }
    }

    let keep = Arc::new(());
    let full = Bytes::from_owner(HandoffBytes {
        data: vec![7; FRAME + 8],
        _keep: keep.clone(),
    });
    let range = full.slice(3..FRAME + 5);
    let start = range.as_ptr();
    let slots = Arc::new(Semaphore::new(1));
    let permit = slots.clone().try_acquire_owned().unwrap();
    let mut frames = response_frames(range, permit, Instant::now() + Duration::from_secs(1));
    let first = frames.next().await.unwrap().unwrap().data;
    let last = frames.next().await.unwrap().unwrap().data;
    assert!(frames.next().await.is_none());
    assert_eq!(first.len(), FRAME);
    assert_eq!(first.as_ptr(), start);
    assert_eq!(last.as_ref(), &[7; 2]);
    assert_eq!(last.as_ptr(), start.wrapping_add(FRAME));

    drop(full);
    drop(first);
    drop(frames);
    assert_eq!(Arc::strong_count(&keep), 2);
    assert_eq!(slots.available_permits(), 0);
    drop(last);
    assert_eq!(Arc::strong_count(&keep), 1);
    assert_eq!(slots.available_permits(), 1);
}

#[tokio::test]
async fn rf1_transport_refusal_is_a_read_miss() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let peer = peer(listener.local_addr().unwrap().port());
    drop(listener);
    let key = Sha256::digest(PAYLOAD).into();
    let plan = Plan::whole(key, PAYLOAD.len() as u64);
    let failure = timeout(Duration::from_secs(6), read_verified(&peer, &plan))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(failure.code(), Code::NotFound, "{failure:?}");
}

#[tokio::test]
async fn hot_joined_read_survives_driver_cancellation_and_releases_both_slots() {
    use crate::frontend::ram;
    use std::{future::poll_fn, task::Poll};

    let dir = Dir::new();
    let (peer, task) = owner(Reply::Exact).await;
    let mut router = router(peer, &dir);
    let cache = ram::Cache::with_policy(4096, ram::Admission::FirstHit, true, true)
        .unwrap()
        .unwrap();
    router.ram = Some(cache.clone());
    let slots = &router.transport().transfers;
    let available = slots.available_permits();
    // On the current-thread executor the fake owner cannot respond until
    // both cold client futures have reached the first I/O suspension.
    let mut driver = Box::pin(router.read(read_request(PAYLOAD, 0, 0)));
    let mut joined = Box::pin(router.read(read_request(PAYLOAD, 0, 0)));
    poll_fn(|cx| {
        assert!(driver.as_mut().poll(cx).is_pending());
        assert!(joined.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert_eq!(slots.available_permits(), available - 2);
    assert_eq!(cache.snapshot().unwrap().counts.coalesced_joins, 1);
    drop(driver);
    assert_eq!(slots.available_permits(), available - 1);
    let mut reply = timeout(Duration::from_secs(6), joined)
        .await
        .unwrap()
        .unwrap()
        .into_inner();
    let data = reply.next().await.unwrap().unwrap().data;
    assert_eq!(data.as_ref(), PAYLOAD);
    assert!(reply.next().await.is_none());
    assert_eq!(slots.available_permits(), available - 1);
    drop(data);
    assert_eq!(slots.available_permits(), available);
    let snapshot = cache.snapshot().unwrap();
    assert_eq!(snapshot.counts.verified_fills, 1);
    assert_eq!(snapshot.resident_bytes, PAYLOAD.len());
    task.abort();
}

mod hot;

mod eviction;

#[tokio::test]
async fn historical_homes_stop_on_the_first_hit_or_definitive_error() {
    let key = Sha256::digest(PAYLOAD).into();
    let plan = Plan::whole(key, PAYLOAD.len() as u64);
    for (wire, terminal) in [
        (Reply::Missing, None),
        (Reply::Exact, None),
        (Reply::WrongMember, Some(Code::Unavailable)),
        (Reply::Unavailable, Some(Code::Unavailable)),
        (Reply::CorruptTail, Some(Code::DataLoss)),
        (Reply::LateMissingWithoutData, Some(Code::DataLoss)),
        (Reply::GatewayMissing, Some(Code::DataLoss)),
    ] {
        let (primary, first, a) = observed_owner(Reply::Missing, member_header(&ID)).await;
        let (middle, second, b) = observed_owner(wire, member_header(&[8; 32])).await;
        let (oldest, third, c) = observed_owner(Reply::Exact, member_header(&[9; 32])).await;
        let result = read_verified_sources(
            &primary,
            [&middle, &oldest],
            &plan,
            Instant::now() + Duration::from_secs(6),
        )
        .await;
        match terminal {
            Some(code) => assert_eq!(result.unwrap_err().code(), code),
            None => assert_eq!(result.unwrap(), PAYLOAD),
        }
        assert_eq!(first.load(Ordering::Relaxed), 1);
        assert_eq!(second.load(Ordering::Relaxed), 1);
        assert_eq!(
            third.load(Ordering::Relaxed),
            usize::from(matches!(wire, Reply::Missing))
        );
        for task in [a, b, c] {
            task.abort();
        }
    }
}

#[tokio::test]
async fn rf1_gateway_status_cannot_prove_a_hit_or_trigger_fallback() {
    let key = Sha256::digest(PAYLOAD).into();
    let plan = Plan::whole(key, PAYLOAD.len() as u64);
    for (wire, expect_fallback) in [
        (Reply::GatewayMissing, false),
        (Reply::GatewayHit, false),
        (Reply::Missing, true),
    ] {
        let (primary, primary_requests, primary_task) =
            observed_owner(wire, member_header(&ID)).await;
        let (secondary, secondary_requests, secondary_task) =
            observed_owner(Reply::Exact, member_header(&[8; 32])).await;
        let result = read_verified_sources(
            &primary,
            Some(&secondary),
            &plan,
            Instant::now() + Duration::from_secs(6),
        )
        .await;
        if expect_fallback {
            assert_eq!(result.unwrap(), PAYLOAD);
        } else {
            assert_eq!(result.unwrap_err().code(), Code::DataLoss);
        }
        assert_eq!(primary_requests.load(Ordering::Relaxed), 1);
        assert_eq!(
            secondary_requests.load(Ordering::Relaxed),
            usize::from(expect_fallback)
        );
        primary_task.abort();
        secondary_task.abort();
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn small_payload_and_action_proofs_on_large_edges_require_valid_http_status() {
    use crate::{
        api::{ActionResult, Digest, UpdateActionResultRequest, action_cache_server::ActionCache},
        frontend::spool_lease::SpoolLease,
    };
    for wire in [Reply::GatewayMissing, Reply::GatewayHit] {
        let pin = crate::incoming::large_member_pin(&member_header(&ID));
        let (peer, requests, task) = observed_owner(wire, pin).await;
        let data = Dir::new();
        let scratch = Dir::new();
        let mut edge = router(peer, &data);
        edge.spool = Some(SpoolLease::open(&scratch.0, 2, 256 << 20).unwrap());
        let read = edge.read(read_request(PAYLOAD, 1, 2)).await.err();
        let name = read_request(PAYLOAD, 0, 0).into_inner().resource_name;
        let status = edge
            .query_write_status(Request::new(QueryWriteStatusRequest {
                resource_name: format!("uploads/id/{name}"),
            }))
            .await
            .err();
        let dependency = Digest {
            hash: format!("{:x}", Sha256::digest(PAYLOAD)),
            size_bytes: PAYLOAD.len() as i64,
        };
        let action = edge
            .update_action_result(Request::new(UpdateActionResultRequest {
                action_digest: Some(Digest {
                    hash: "22".repeat(32),
                    size_bytes: 1,
                }),
                action_result: Some(ActionResult {
                    stdout_digest: Some(dependency),
                    ..Default::default()
                }),
                ..Default::default()
            }))
            .await
            .err();
        task.abort();
        let outcomes = [read, status, action].map(|err| err.map(|s| s.code()));
        assert_eq!(outcomes, [Some(Code::DataLoss); 3]);
        assert_eq!(requests.load(Ordering::Relaxed), 3);
    }
}

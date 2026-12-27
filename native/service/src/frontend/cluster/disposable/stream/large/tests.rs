use super::*;
use crate::{
    bytestream::FRAME,
    cas_dir::Dir,
    frontend::owner::Owner,
    incoming::{REPLICA, large_member_pin, member_header},
    wire::google::bytestream::ReadRequest,
};
use forge_service::store::OBJECT_LIMIT;
use http_body_util::{BodyExt, Limited, StreamBody};
use hyper::{HeaderMap, Response as HttpResponse, StatusCode, body::Frame};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::{Message, bytes::Bytes};
use sha2::{Digest, Sha256};
use std::{
    convert::Infallible,
    net::Ipv4Addr,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::{net::TcpListener, sync::Semaphore, task::JoinHandle, time::timeout};
use tokio_stream::StreamExt as _;
use tonic::{Code, body::Body, transport::Endpoint};

const SIZE: u64 = OBJECT_LIMIT as u64 + 1;
const WAIT: Duration = Duration::from_secs(6);

#[derive(Clone, Copy)]
enum Reply {
    Opening(Code),
    ContradictoryHttp,
    LateMiss,
    Truncated,
    Exact,
}

fn block() -> Bytes {
    (0..FRAME)
        .map(|i| (i % 251) as u8)
        .collect::<Vec<_>>()
        .into()
}

fn key() -> [u8; 32] {
    let block = block();
    let mut hash = Sha256::new();
    for _ in 0..SIZE / FRAME as u64 {
        hash.update(&block);
    }
    hash.update(&block[..SIZE as usize % FRAME]);
    hash.finalize().into()
}

fn data(data: Bytes) -> Frame<Bytes> {
    let message = ReadResponse { data };
    let mut frame = vec![0];
    frame.extend_from_slice(&(message.encoded_len() as u32).to_be_bytes());
    message.encode(&mut frame).unwrap();
    Frame::data(frame.into())
}

fn reply(kind: Reply) -> HttpResponse<Body> {
    let (len, terminal) = match kind {
        Reply::Opening(code) => return Status::new(code, "owner refusal").into_http(),
        Reply::ContradictoryHttp => {
            let mut response = Status::not_found("missing blob").into_http();
            *response.status_mut() = StatusCode::BAD_GATEWAY;
            return response;
        }
        Reply::LateMiss => (0, "5"),
        Reply::Truncated => (1, "0"),
        Reply::Exact => (SIZE as usize, "0"),
    };
    let block = block();
    let data = (0..len)
        .step_by(FRAME)
        .map(move |offset| data(block.slice(..(len - offset).min(FRAME))));
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", terminal.parse().unwrap());
    let frames = data
        .chain([Frame::trailers(trailers)])
        .map(Ok::<_, Infallible>);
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

impl Drop for Peer {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn owner(id: u8, kind: Reply, key: [u8; 32]) -> Peer {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
    let mut frontend = Frontend::new(Owner::new(endpoint, address.port()), false);
    let pin = large_member_pin(&member_header(&[id; 32]));
    frontend.replica = Some(pin.clone());
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let handler = hyper::service::service_fn(move |request: hyper::Request<_>| {
            assert_eq!(request.uri().path(), "/google.bytestream.ByteStream/Read");
            assert_eq!(request.headers()[REPLICA], pin);
            let observed = observed.clone();
            async move {
                let body = Limited::new(request.into_body(), 256)
                    .collect()
                    .await
                    .unwrap()
                    .to_bytes();
                let read = ReadRequest::decode(&body[5..]).unwrap();
                assert_eq!((read.read_offset, read.read_limit), (0, 0));
                assert_eq!(
                    read.resource_name,
                    format!("blobs/{}/{SIZE}", encode_key(key))
                );
                observed.fetch_add(1, Ordering::Relaxed);
                Ok::<_, Infallible>(reply(kind))
            }
        });
        let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
            .serve_connection(TokioIo::new(socket), handler)
            .await;
    });
    Peer {
        frontend,
        calls,
        server,
    }
}

fn encode_key(key: [u8; 32]) -> String {
    key.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[tokio::test]
async fn large_handoff_keeps_reservation_across_opening_miss_and_rejects_late_miss() {
    let dir = Dir::new();
    let lease = SpoolLease::open(&dir.0, 2, 2 * SIZE).unwrap();
    let reserve = || {
        let entry = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
        Some(lease.reserve_handoff(SIZE, entry).unwrap())
    };
    let transfer = Arc::new(Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap());
    let key = key();
    let until = Instant::now() + WAIT;
    let missing = owner(1, Reply::Opening(Code::NotFound), key).await;
    let mut reservation = reserve();
    let missing = replay_fetch::handoff(
        &missing.frontend,
        key,
        SIZE,
        &mut reservation,
        &transfer,
        until,
    )
    .await;
    assert_eq!(missing.err().unwrap().code(), Code::NotFound);
    assert!(reservation.is_some());

    let late = owner(2, Reply::LateMiss, key).await;
    let broken = replay_fetch::handoff(
        &late.frontend,
        key,
        SIZE,
        &mut reservation,
        &transfer,
        until,
    )
    .await;
    assert_eq!(broken.err().unwrap().code(), Code::DataLoss);
    assert!(reservation.is_none());
    assert!(reserve().is_some(), "late failure released scratch");
}

#[tokio::test]
async fn large_append_only_falls_back_after_valid_opening_absence() {
    let dir = Dir::new();
    let lease = SpoolLease::open(&dir.0, 1, SIZE).unwrap();
    for end in [1, SIZE] {
        for (kind, expected) in [
            (Reply::LateMiss, Code::DataLoss),
            (Reply::Truncated, Code::DataLoss),
            (Reply::ContradictoryHttp, Code::DataLoss),
            (Reply::Opening(Code::Unavailable), Code::Unavailable),
            (
                Reply::Opening(Code::DeadlineExceeded),
                Code::DeadlineExceeded,
            ),
        ] {
            let primary = owner(7, kind, [3; 32]).await;
            let alternate = owner(8, Reply::Exact, [3; 32]).await;
            let pool = Arc::new(Semaphore::new(1));
            let permit = pool.clone().try_acquire_owned().unwrap();
            let range = ReadRange {
                key: [3; 32],
                size: SIZE,
                start: 0,
                end,
            };
            let result = read(
                &primary.frontend,
                Some(&alternate.frontend),
                range,
                permit,
                &lease,
                Instant::now() + WAIT,
            )
            .await;
            let Err(error) = result else {
                panic!("invalid owner reply opened a downstream response");
            };
            assert_eq!(error.code(), expected, "{error}");
            assert_eq!(primary.calls.load(Ordering::Relaxed), 1);
            assert_eq!(alternate.calls.load(Ordering::Relaxed), 0);
            assert_eq!(pool.available_permits(), 1);
            assert!(lease.reserve(SIZE).is_ok());
        }
    }
}

#[tokio::test]
async fn large_append_reuses_one_spool_slot_and_transfer_after_a_clean_miss() {
    let dir = Dir::new();
    let lease = SpoolLease::open(&dir.0, 1, SIZE).unwrap();
    let key = key();
    let pool = Arc::new(Semaphore::new(1));
    for (start, end) in [(FRAME as u64 - 1, FRAME as u64 + 2), (0, SIZE)] {
        let primary = owner(7, Reply::Opening(Code::NotFound), key).await;
        let alternate = owner(8, Reply::Exact, key).await;
        let permit = pool.clone().try_acquire_owned().unwrap();
        let mut response = read(
            &primary.frontend,
            Some(&alternate.frontend),
            ReadRange {
                key,
                size: SIZE,
                start,
                end,
            },
            permit,
            &lease,
            Instant::now() + WAIT,
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(primary.calls.load(Ordering::Relaxed), 1);
        assert_eq!(alternate.calls.load(Ordering::Relaxed), 1);
        assert_eq!(pool.available_permits(), 0);
        assert!(lease.reserve(SIZE).is_err());

        let slab = block();
        timeout(WAIT, async {
            let mut at = start;
            while let Some(frame) = response.next().await {
                let data = frame.unwrap().data;
                let offset = at as usize % FRAME;
                assert!(!data.is_empty());
                assert_eq!(&data[..], &slab[offset..offset + data.len()]);
                at += data.len() as u64;
            }
            assert_eq!(at, end);
        })
        .await
        .expect("verified replay deadline");
        drop(response);
        assert_eq!(pool.available_permits(), 1);
        assert!(lease.reserve(SIZE).is_ok());
    }
}

#[tokio::test]
async fn large_append_stops_after_the_alternate_or_the_deadline() {
    let dir = Dir::new();
    let lease = SpoolLease::open(&dir.0, 1, SIZE).unwrap();
    let key = [3; 32];
    let primary = owner(7, Reply::Opening(Code::NotFound), key).await;
    let alternate = owner(8, Reply::Opening(Code::NotFound), key).await;
    let pool = Arc::new(Semaphore::new(1));

    for (peer, budget, expected, counts) in [
        (None, WAIT, Code::NotFound, [1, 0]),
        (Some(&alternate.frontend), WAIT, Code::NotFound, [2, 1]),
        (
            Some(&alternate.frontend),
            Duration::ZERO,
            Code::DeadlineExceeded,
            [2, 1],
        ),
    ] {
        let permit = pool.clone().try_acquire_owned().unwrap();
        let result = read(
            &primary.frontend,
            peer,
            ReadRange {
                key,
                size: SIZE,
                start: 0,
                end: 1,
            },
            permit,
            &lease,
            Instant::now() + budget,
        )
        .await;
        match result {
            Err(error) => assert_eq!(error.code(), expected),
            Ok(_) => panic!("missing owners returned a successful read"),
        }
        assert_eq!(
            [
                primary.calls.load(Ordering::Relaxed),
                alternate.calls.load(Ordering::Relaxed)
            ],
            counts,
        );
        assert_eq!(pool.available_permits(), 1);
        assert!(lease.reserve(SIZE).is_ok());
    }
}

#[tokio::test]
async fn second_large_append_stops_on_terminal_middle_owner_error() {
    let dir = Dir::new();
    let lease = SpoolLease::open(&dir.0, 1, SIZE).unwrap();
    let key = key();
    let pool = Arc::new(Semaphore::new(1));

    for (failure, expected) in [
        (Reply::LateMiss, Code::DataLoss),
        (Reply::Opening(Code::Unavailable), Code::Unavailable),
    ] {
        let newest = owner(9, Reply::Opening(Code::NotFound), key).await;
        let middle = owner(8, failure, key).await;
        let oldest = owner(7, Reply::Exact, key).await;
        let result = read(
            &newest.frontend,
            [&middle.frontend, &oldest.frontend],
            ReadRange {
                key,
                size: SIZE,
                start: 0,
                end: 1,
            },
            pool.clone().try_acquire_owned().unwrap(),
            &lease,
            Instant::now() + WAIT,
        )
        .await;
        let Err(error) = result else {
            panic!("terminal middle-owner error was masked by a historical read");
        };
        assert_eq!(error.code(), expected, "{error}");
        assert_eq!(newest.calls.load(Ordering::Relaxed), 1);
        assert_eq!(middle.calls.load(Ordering::Relaxed), 1);
        assert_eq!(oldest.calls.load(Ordering::Relaxed), 0);
        assert_eq!(pool.available_permits(), 1);
        assert!(lease.reserve(SIZE).is_ok());
    }
}

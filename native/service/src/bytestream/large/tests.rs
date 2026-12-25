use super::*;
use crate::{
    Store,
    bytestream::{Budget, OBJECT_LIMIT},
    cas_dir::Dir,
    incoming::preserve_request_errors,
    wire::google::bytestream::{WriteRequest, byte_stream_server::ByteStreamServer},
};
use http_body_util::StreamBody;
use hyper::body::Frame;
use prost::{Message, bytes::BufMut};
use sha2::{Digest, Sha256};
use std::{
    fs::OpenOptions,
    future::poll_fn,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
};
use tokio::{runtime, sync::oneshot, time::timeout};
use tokio_stream::{StreamExt, iter};
use tonic::{Code, body::Body, service::Routes};
use tower::ServiceExt;

const SIZE: usize = OBJECT_LIMIT + 1;
const DEADLINE: Duration = Duration::from_secs(15);

fn zero_digest() -> sha2::digest::Output<Sha256> {
    let mut digest = Sha256::new();
    let frame = [0; FRAME];
    for offset in (0..SIZE).step_by(FRAME) {
        digest.update(&frame[..FRAME.min(SIZE - offset)]);
    }
    digest.finalize()
}

fn store(dir: &Dir) -> Store {
    Store::open_large(&dir.0, 64 << 20, 8, 256, false).unwrap()
}

#[test]
fn cancelled_read_body_holds_transfer_permit_while_a_chunk_job_is_pending() {
    let dir = Dir::new();
    let key = zero_digest().into();
    let mut store = store(&dir);
    let scratch = dir.0.join("fixture.sparse");
    let seed = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(scratch)
        .unwrap();
    seed.set_len(SIZE as u64).unwrap();
    store.put_large(key, SIZE as u64, seed).unwrap();
    let cache = Cache::new(store);

    runtime::Builder::new_current_thread()
        .enable_time()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            let transfers = cache.transfers.clone();
            let capacity = transfers.available_permits();
            let permit = transfers.clone().try_acquire_owned().unwrap();
            let mut body = read(&cache, key, SIZE as u64, 0..1, permit)
                .await
                .unwrap()
                .into_inner();
            assert_eq!(transfers.available_permits(), capacity - 1);

            // Hold the only worker after headers and before polling the body.
            let (started, ready) = oneshot::channel();
            let (release, wait) = mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv_timeout(DEADLINE).unwrap();
            });
            timeout(DEADLINE, ready).await.unwrap().unwrap();
            poll_fn(|cx| {
                assert!(body.as_mut().poll_next(cx).is_pending());
                Poll::Ready(())
            })
            .await;

            drop(body);
            assert_eq!(transfers.available_permits(), capacity - 1);
            release.send(()).unwrap();
            blocker.await.unwrap();
            let permits = timeout(DEADLINE, transfers.acquire_many(capacity as u32))
                .await
                .expect("cancelled read worker kept the permit after exit")
                .unwrap();
            drop(permits);
        });
}

fn grpc_frame(request: WriteRequest) -> Frame<Bytes> {
    let mut wire = Vec::with_capacity(5 + request.encoded_len());
    wire.put_u8(0);
    wire.put_u32(request.encoded_len() as u32);
    request.encode(&mut wire).unwrap();
    Frame::data(wire.into())
}

fn upload_frames(name: String) -> impl Iterator<Item = Result<Frame<Bytes>, Status>> {
    (0..SIZE).step_by(FRAME).map(move |offset| {
        let len = FRAME.min(SIZE - offset);
        Ok(grpc_frame(WriteRequest {
            resource_name: if offset == 0 {
                name.clone()
            } else {
                String::new()
            },
            write_offset: offset as i64,
            finish_write: offset + len == SIZE,
            data: vec![0; len],
        }))
    })
}

fn request(
    frames: impl Stream<Item = Result<Frame<Bytes>, Status>> + Send + 'static,
) -> hyper::Request<Body> {
    hyper::Request::post("/google.bytestream.ByteStream/Write")
        .header("content-type", "application/grpc")
        .body(Body::new(StreamBody::new(frames)))
        .unwrap()
}

#[test]
fn cancelled_staged_upload_holds_transfer_permit_until_scratch_job_exits() {
    let dir = Dir::new();
    let mut cache = Cache::new(store(&dir));
    let budget = Budget::open_with_floor(&dir.0, 0).unwrap();
    cache.staging = Some(budget.clone());
    let transfers = cache.transfers.clone();
    let capacity = transfers.available_permits();
    let other = budget.reserve([0; 32], SIZE as u64).unwrap();
    let routes = Routes::new(ByteStreamServer::new(cache));
    let first = grpc_frame(WriteRequest {
        resource_name: format!("uploads/blocked/blobs/{:064x}/{SIZE}", 0),
        data: vec![0],
        ..Default::default()
    });

    runtime::Builder::new_current_thread()
        .enable_time()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            let (started, ready) = oneshot::channel();
            let (release, wait) = mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                let _ = wait.recv_timeout(DEADLINE);
            });
            timeout(DEADLINE, ready).await.unwrap().unwrap();

            // The first frame queues scratch open behind the only worker.
            // A live reservation confirms the job was dispatched.
            let input = iter([Ok(first)]).chain(tokio_stream::pending());
            let mut call = Box::pin(routes.oneshot(request(input)));
            poll_fn(|cx| {
                assert!(call.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            assert!(matches!(budget.reserve([0; 32], SIZE as u64), Err(error)
                if error.kind() == io::ErrorKind::WouldBlock));
            assert_eq!(transfers.available_permits(), capacity - 1);

            drop(call);
            assert_eq!(transfers.available_permits(), capacity - 1);
            release.send(()).unwrap();
            blocker.await.unwrap();
            let permits = timeout(DEADLINE, transfers.acquire_many(capacity as u32))
                .await
                .expect("scratch worker kept its transfer permit after exit")
                .unwrap();
            assert!(budget.reserve([0; 32], SIZE as u64).is_ok());
            drop((permits, other));
        });
}

#[tokio::test]
async fn queued_write_leaves_body_unpolled_and_name_limits_count_bytes() {
    let dir = Dir::new();
    let mut cache = Cache::new(store(&dir));
    cache.staging = Some(Budget::open_with_floor(&dir.0, 0).unwrap());
    let routes = Routes::new(ByteStreamServer::new(cache.clone()));
    let occupied = cache.transfers.available_permits();
    let active = cache.transfers.try_acquire_many(occupied as u32).unwrap();
    let waiting = cache.transfer_waiters.available_permits();
    let first_poll = Arc::new(AtomicBool::new(false));
    let observed = first_poll.clone();
    let large_name = format!("uploads/{}/blobs/{:064x}/{SIZE}", "é".repeat(2500), 0);
    let invalid = WriteRequest {
        resource_name: large_name,
        ..Default::default()
    };
    let body = iter(
        std::iter::once(Ok(grpc_frame(invalid.clone()))).inspect(move |_| {
            observed.store(true, Ordering::Relaxed);
        }),
    );
    let mut queued = Box::pin(routes.clone().oneshot(request(body)));
    poll_fn(|cx| {
        assert!(queued.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert_eq!(cache.transfer_waiters.available_permits(), waiting - 1);
    assert!(!first_poll.load(Ordering::Relaxed));
    drop(queued);
    assert_eq!(cache.transfer_waiters.available_permits(), waiting);
    drop(active);

    let response = timeout(
        DEADLINE,
        routes.oneshot(request(iter([Ok(grpc_frame(invalid))]))),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        Status::from_header_map(response.headers()).unwrap().code(),
        Code::ResourceExhausted
    );
    assert_eq!(cache.transfers.available_permits(), occupied);
}

#[tokio::test]
async fn finished_staged_upload_does_not_publish_on_transport_reset() {
    let dir = Dir::new();
    let mut cache = Cache::new(store(&dir));
    let budget = Budget::open_with_floor(&dir.0, 0).unwrap();
    cache.staging = Some(budget.clone());
    let routes =
        Routes::new(ByteStreamServer::new(cache.clone())).map_request(preserve_request_errors);
    let digest = zero_digest();
    let name = format!("uploads/test/blobs/{digest:x}/{SIZE}");
    let key = digest.into();

    // A final write message is followed by a transport error, not clean EOF.
    let failed = iter(upload_frames(name.clone())).chain(iter([Err(Status::cancelled("reset"))]));
    let response = timeout(DEADLINE, routes.clone().oneshot(request(failed)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        Status::from_header_map(response.headers()).unwrap().code(),
        Code::Aborted
    );
    assert!(
        !cache
            .store
            .read()
            .unwrap()
            .verify(key, SIZE as u64)
            .unwrap()
    );
    assert_eq!(dir.0.join("payload.v1.seg").metadata().unwrap().len(), 0);
    let other = budget.reserve(key, SIZE as u64).unwrap();
    let released = budget
        .reserve(key, SIZE as u64)
        .expect("reset leaked its scratch slot");
    drop(released);

    let response = timeout(DEADLINE, routes.oneshot(request(iter(upload_frames(name)))))
        .await
        .unwrap()
        .unwrap();
    use http_body_util::BodyExt;
    let body = response.into_body().collect().await.unwrap();
    assert_eq!(
        Status::from_header_map(body.trailers().unwrap())
            .unwrap()
            .code(),
        Code::Ok
    );
    assert!(
        cache
            .store
            .read()
            .unwrap()
            .verify(key, SIZE as u64)
            .unwrap()
    );
    drop(other);
}

use super::*;
use crate::{
    Store,
    bytestream::{Budget, OBJECT_LIMIT},
    cas_dir::Dir,
    incoming::preserve_request_errors,
    wire::google::bytestream::{
        ReadRequest, WriteRequest,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use http_body_util::StreamBody;
use hyper::body::Frame;
use prost::{Message, bytes::BufMut};
use sha2::{Digest, Sha256};
use std::{
    cell::RefCell,
    fs::OpenOptions,
    future::poll_fn,
    os::unix::fs::FileExt,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
};
use tokio::{runtime, sync::oneshot, time::timeout};
use tokio_stream::{StreamExt, iter};
use tonic::{Code, Request, body::Body, service::Routes};
use tower::ServiceExt;

const SIZE: usize = OBJECT_LIMIT + 1;
const DEADLINE: Duration = Duration::from_secs(15);

type VerificationSignals = (oneshot::Sender<()>, oneshot::Sender<()>);

thread_local! {
    // One observation, scoped to the test's current-thread runtime.
    pub(super) static VERIFY_PROBE: RefCell<Option<VerificationSignals>> =
        const { RefCell::new(None) };
}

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

fn seeded_store(dir: &Dir) -> (Store, [u8; 32]) {
    let key = zero_digest().into();
    let mut store = store(dir);
    let seed = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(dir.0.join("fixture.sparse"))
        .unwrap();
    seed.set_len(SIZE as u64).unwrap();
    store.put_large(key, SIZE as u64, seed).unwrap();
    (store, key)
}

#[test]
fn cancelled_verification_waiting_on_store_lock_skips_payload_scan() {
    let dir = Dir::new();
    let (store, key) = seeded_store(&dir);
    let cache = Cache::new(store);
    let runtime = runtime::Builder::new_current_thread()
        .enable_time()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let transfers = cache.transfers.available_permits() as u32;
    let storage = cache.slots.available_permits() as u32;
    let store_lock = cache.store.write().unwrap();
    let (verify, verifying) = oneshot::channel();
    runtime.block_on(async {
        let (started, ready) = oneshot::channel();
        assert!(VERIFY_PROBE.with(|probe| probe.replace(Some((started, verify))).is_none()));
        let permit = cache.transfers.clone().try_acquire_owned().unwrap();
        let mut call = Box::pin(read(&cache, key, SIZE as u64, 0..1, permit));
        poll_fn(|cx| {
            assert!(call.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        // The worker entered the closure, but the writer still excludes
        // verification. Dropping the call models the router's read abort.
        timeout(DEADLINE, ready).await.unwrap().unwrap();
        assert_eq!(cache.transfers.available_permits() as u32, transfers - 1);
        assert_eq!(cache.slots.available_permits() as u32, storage - 1);
        drop(call);
    });
    drop(store_lock);
    runtime.block_on(async {
        let began_scan = timeout(DEADLINE, verifying).await.unwrap().is_ok();
        timeout(DEADLINE, async {
            let _transfers = cache.transfers.acquire_many(transfers).await.unwrap();
            let _storage = cache.slots.acquire_many(storage).await.unwrap();
        })
        .await
        .unwrap();
        assert!(
            !began_scan,
            "verification began after its reader was cancelled"
        );
    });
}

#[test]
fn cancelled_queued_verification_returns_slots_before_the_store_unlocks() {
    let dir = Dir::new();
    let cache = Cache::new(store(&dir));
    let runtime = runtime::Builder::new_current_thread()
        .enable_time()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let store_lock = cache.store.write().unwrap();
    let recovered = runtime.block_on(async {
        let (started, ready) = oneshot::channel();
        let (release, gate) = mpsc::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            gate.recv_timeout(DEADLINE).unwrap();
        });
        timeout(DEADLINE, ready).await.unwrap().unwrap();

        let transfers = cache.transfers.available_permits() as u32;
        let storage = cache.slots.available_permits() as u32;
        let permit = cache.transfers.clone().try_acquire_owned().unwrap();
        let mut call = Box::pin(read(&cache, [1; 32], SIZE as u64, 0..1, permit));
        poll_fn(|cx| {
            assert!(call.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert_eq!(cache.transfers.available_permits() as u32, transfers - 1);
        assert_eq!(cache.slots.available_permits() as u32, storage - 1);
        drop(call);
        release.send(()).unwrap();
        timeout(DEADLINE, blocker).await.unwrap().unwrap();

        // A verification job that runs must wait for the store lock. Both
        // admissions must recover while it is still exclusively held.
        timeout(Duration::from_secs(3), async {
            let _transfers = cache.transfers.acquire_many(transfers).await.unwrap();
            let _storage = cache.slots.acquire_many(storage).await.unwrap();
        })
        .await
        .is_ok()
    });
    drop(store_lock);
    assert!(
        recovered,
        "cancelled verification waited for the store lock"
    );
}

#[test]
fn expired_chunk_skips_queued_work_and_dropped_running_chunk_stays_charged() {
    runtime::Builder::new_current_thread()
        .enable_time()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            let running_pool = Arc::new(tokio::sync::Semaphore::new(1));
            let queued_pool = Arc::new(tokio::sync::Semaphore::new(1));
            let running = Arc::new(running_pool.clone().try_acquire_owned().unwrap());
            let queued = Arc::new(queued_pool.clone().try_acquire_owned().unwrap());
            let (started, ready) = oneshot::channel();
            let (release, gate) = mpsc::channel();
            let running_charge = Arc::clone(&running);
            let worker = tokio::task::spawn_blocking(move || {
                let _transfer = running_charge;
                started.send(()).unwrap();
                gate.recv_timeout(DEADLINE).unwrap();
                Err(io::Error::other("running fixture finished"))
            });
            let running_frames = Frames {
                state: State::<LargeRead>::Pending(AbortQueued(worker)),
                data: Bytes::new(),
                permit: running,
            };
            timeout(DEADLINE, ready).await.unwrap().unwrap();

            let (started, late_start) = oneshot::channel();
            let queued_charge = Arc::clone(&queued);
            let worker = tokio::task::spawn_blocking(move || {
                let _transfer = queued_charge;
                started.send(()).unwrap();
                Err(io::Error::other("queued fixture ran"))
            });
            let queued_frames = Frames {
                state: State::<LargeRead>::Pending(AbortQueued(worker)),
                data: Bytes::new(),
                permit: Arc::clone(&queued),
            };
            let mut body = timed(Box::pin(queued_frames), queued, tokio::time::Instant::now());
            let error = timeout(DEADLINE, body.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
            assert_eq!(error.code(), Code::DeadlineExceeded);
            drop(running_frames);
            assert_eq!(running_pool.available_permits(), 0);

            release.send(()).unwrap();
            let _running = timeout(DEADLINE, running_pool.acquire())
                .await
                .unwrap()
                .unwrap();
            let _queued = timeout(DEADLINE, queued_pool.acquire())
                .await
                .unwrap()
                .unwrap();
            assert!(
                timeout(DEADLINE, late_start).await.unwrap().is_err(),
                "queued chunk started after its response expired"
            );
        });
}

#[test]
fn cancelled_read_body_holds_transfer_permit_while_a_chunk_job_is_pending() {
    let dir = Dir::new();
    let (store, key) = seeded_store(&dir);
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
            let mut body = read(
                &cache,
                key,
                SIZE as u64,
                0..LARGE_READ_BUFFER_LIMIT + 1,
                permit,
            )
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

#[tokio::test]
async fn four_buffered_large_ranges_return_one_slot_after_the_last_slice_drops() {
    let dir = Dir::new();
    let (store, key) = seeded_store(&dir);
    let mut cache = Cache::new(store);
    cache.staging = Some(Budget::open_with_floor(&dir.0, 0).unwrap());
    let transfers = &cache.transfers;
    let waiters = &cache.transfer_waiters;
    let wait_capacity = waiters.available_permits();
    assert_eq!(transfers.available_permits(), 4);
    let resource = format!(
        "blobs/{:x}/{SIZE}",
        sha2::digest::Output::<Sha256>::from(key)
    );
    let start = |offset| {
        ByteStream::read(
            &cache,
            Request::new(ReadRequest {
                resource_name: resource.clone(),
                read_offset: offset as i64,
                read_limit: LARGE_READ_BUFFER_LIMIT as i64,
            }),
        )
    };
    let tail = SIZE - LARGE_READ_BUFFER_LIMIT;
    let (one, two, three, four) = timeout(DEADLINE, async {
        tokio::try_join!(start(0), start(tail), start(0), start(tail))
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(transfers.available_permits(), 0);

    let mut body = one.into_inner();
    let first = timeout(DEADLINE, body.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first.data.len(), FRAME);
    assert!(first.data.iter().all(|&byte| byte == 0));
    let slice = first.data.slice(..1);
    drop(first);
    drop(body);
    assert_eq!(transfers.available_permits(), 0);
    assert_eq!(&slice[..], &[0]);

    let mut waiting = std::pin::pin!(start(tail + 1));
    poll_fn(|cx| {
        assert!(waiting.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert_eq!(waiters.available_permits(), wait_capacity - 1);
    drop(slice);
    let mut recovered = timeout(DEADLINE, waiting)
        .await
        .unwrap()
        .unwrap()
        .into_inner();
    assert_eq!(
        transfers.available_permits(),
        0,
        "three siblings are still parked"
    );
    assert_eq!(waiters.available_permits(), wait_capacity);

    let mut verified = 0;
    timeout(DEADLINE, async {
        while let Some(frame) = recovered.next().await {
            let frame = frame.unwrap();
            assert!(!frame.data.is_empty());
            assert_eq!(
                frame.data.len(),
                FRAME.min(LARGE_READ_BUFFER_LIMIT - 1 - verified)
            );
            assert!(frame.data.iter().all(|&byte| byte == 0));
            verified += frame.data.len();
        }
    })
    .await
    .unwrap();
    assert_eq!(verified, LARGE_READ_BUFFER_LIMIT - 1);
    assert_eq!(transfers.available_permits(), 1);
    drop((two, three, four));
    assert_eq!(transfers.available_permits(), 4);
    let mut empty = timeout(DEADLINE, start(SIZE))
        .await
        .unwrap()
        .unwrap()
        .into_inner();
    assert!(timeout(DEADLINE, empty.next()).await.unwrap().is_none());
    assert_eq!(transfers.available_permits(), 4);
}

#[tokio::test]
async fn buffered_large_range_refuses_headers_when_the_unrequested_tail_is_corrupt() {
    let dir = Dir::new();
    let (store, key) = seeded_store(&dir);
    let cache = Cache::new(store);
    let segment = OpenOptions::new()
        .write(true)
        .open(dir.0.join("payload.v1.seg"))
        .unwrap();
    let tail = segment.metadata().unwrap().len() - 1;
    for (corrupt_at, range) in [
        (tail, 0..LARGE_READ_BUFFER_LIMIT),
        (0, SIZE - LARGE_READ_BUFFER_LIMIT..SIZE),
    ] {
        segment.write_all_at(&[1], corrupt_at).unwrap();
        let permit = cache.transfers.clone().try_acquire_owned().unwrap();
        let error = timeout(DEADLINE, read(&cache, key, SIZE as u64, range, permit))
            .await
            .unwrap()
            .err()
            .expect("owner opened a response before authenticating the full object");
        assert_eq!(error.code(), Code::DataLoss);
        assert_eq!(cache.transfers.available_permits(), 4);
        segment.write_all_at(&[0], corrupt_at).unwrap();
    }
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

#[tokio::test]
async fn two_repeat_admissions_share_backpressure_with_cold_large_reads() {
    let dir = Dir::new();
    let (store, key) = seeded_store(&dir);
    let path = dir.0.join(forge_service::store::STORE_SEGMENT_FILE);
    let before = std::fs::metadata(&path).unwrap().len();
    let mut cache = Cache::new(store);
    let budget = Budget::open_with_floor(&dir.0, 0).unwrap();
    cache.staging = Some(budget.clone());

    let repeat = || {
        let mut upload = budget.reserve(key, SIZE as u64).unwrap().repeat().unwrap();
        let data = [0; FRAME];
        for offset in (0..SIZE).step_by(FRAME) {
            upload = upload
                .append(offset as u64, &data[..FRAME.min(SIZE - offset)])
                .unwrap();
        }
        upload.prepare().unwrap()
    };
    let (first, second) = (repeat(), repeat());
    let transfers = &cache.transfers;
    let waiters = &cache.transfer_waiters;
    let (entered, holding) = oneshot::channel();
    let (release, gate) = mpsc::channel();
    let budget_for_first = budget.clone();
    let first_permit = transfers.clone().try_acquire_owned().unwrap();
    let one = cache
        .start_work(move |db| {
            let _permit = first_permit;
            budget_for_first.admit(db, |owner| {
                entered.send(()).unwrap();
                gate.recv_timeout(DEADLINE)
                    .expect("first repeat was not released");
                first.admit(owner).map_err(storage_error)
            })
        })
        .unwrap();
    timeout(DEADLINE, holding).await.unwrap().unwrap();

    let (entered, queued) = oneshot::channel();
    let budget_for_second = budget.clone();
    let second_permit = transfers.clone().try_acquire_owned().unwrap();
    let two = cache
        .start_work(move |db| {
            let _permit = second_permit;
            entered.send(()).unwrap();
            budget_for_second.admit(db, |owner| second.admit(owner).map_err(storage_error))
        })
        .unwrap();
    timeout(DEADLINE, queued).await.unwrap().unwrap();
    assert!(matches!(
        budget.reserve(key, SIZE as u64),
        Err(error) if error.kind() == io::ErrorKind::WouldBlock
    ));

    let resource = format!(
        "blobs/{:x}/{SIZE}",
        sha2::digest::Output::<Sha256>::from(key)
    );
    let start = |len| {
        ByteStream::read(
            &cache,
            Request::new(ReadRequest {
                resource_name: resource.clone(),
                read_offset: 0,
                read_limit: len as i64,
            }),
        )
    };
    // These reads have to authenticate a resident large manifest while one
    // repeat holds the backend and a second waits for admission.
    let (streamed, buffered) = timeout(DEADLINE, async {
        tokio::try_join!(start(LARGE_READ_BUFFER_LIMIT + 1), start(1))
    })
    .await
    .expect("cold reads blocked behind the repeat")
    .unwrap();
    assert_eq!(transfers.available_permits(), 0);

    let waiting_before = waiters.available_permits();
    let mut fifth = std::pin::pin!(start(1));
    poll_fn(|cx| {
        assert!(fifth.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert_eq!(waiters.available_permits(), waiting_before - 1);

    let mut streamed = streamed.into_inner();
    let first_frame = timeout(DEADLINE, streamed.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!((1..=FRAME).contains(&first_frame.data.len()));
    assert!(first_frame.data.iter().all(|&byte| byte == 0));
    drop((first_frame, streamed));
    let mut admitted = timeout(DEADLINE, fifth)
        .await
        .unwrap()
        .unwrap()
        .into_inner();
    assert_eq!(waiters.available_permits(), waiting_before);
    assert_eq!(transfers.available_permits(), 0);
    let byte = timeout(DEADLINE, admitted.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(&byte.data[..], &[0]);
    drop((byte, admitted, buffered));

    release.send(()).unwrap();
    for result in [one, two] {
        assert_eq!(
            timeout(DEADLINE, result).await.unwrap().unwrap().unwrap(),
            SIZE as u64
        );
    }
    assert_eq!(transfers.available_permits(), 4);
    let first = budget.reserve(key, SIZE as u64).unwrap();
    let second = budget.reserve(key, SIZE as u64).unwrap();
    drop((first, second));
    assert_eq!(std::fs::metadata(path).unwrap().len(), before);
}

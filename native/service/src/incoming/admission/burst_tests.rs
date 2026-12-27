//! Exercise public read admission before tonic can pull request data.
use super::*;
use http_body_util::Full;
use std::{
    convert::Infallible,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    task::Waker,
    time::Duration,
};
use tokio::time::timeout;
use tower::service_fn;

const READ: &str = "/google.bytestream.ByteStream/Read";
const BATCH_READ: &str =
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";
const ACTIVE: u32 = 8;
const ACTIVE_BATCH: u32 = 3;
const WATCHDOG: Duration = Duration::from_secs(1);

struct RequestBody {
    polls: Arc<AtomicUsize>,
    sent: bool,
}

impl HttpBody for RequestBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        self.polls.fetch_add(1, Relaxed);
        let frame = (!self.sent).then(|| Ok(Frame::data(Bytes::from_static(b"body"))));
        self.sent = true;
        Poll::Ready(frame)
    }
}

fn request(path: &str, polls: &Arc<AtomicUsize>) -> Request<Body> {
    Request::builder()
        .uri(path)
        .body(Body::new(RequestBody {
            polls: polls.clone(),
            sent: false,
        }))
        .unwrap()
}

fn probe(
    calls: Arc<AtomicUsize>,
) -> impl Service<Request<Body>, Response = Response<Body>, Error = Infallible, Future: Send + 'static>
+ Clone
+ Send
+ 'static {
    service_fn(move |request: Request<Body>| {
        calls.fetch_add(1, Relaxed);
        async move {
            let body = request.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(body.as_ref(), b"body");
            Ok(Response::new(Body::new(Full::new(body))))
        }
    })
}

fn refused(result: Poll<Result<Response<Body>, Infallible>>) {
    let Poll::Ready(Ok(response)) = result else {
        panic!("expected immediate refusal");
    };
    assert_eq!(response.headers()["grpc-status"], "8");
}

#[tokio::test(start_paused = true)]
async fn public_reads_bound_pending_work_and_reuse_cancelled_slots() {
    for (path, active, waiters) in [(READ, ACTIVE, 8), (BATCH_READ, ACTIVE_BATCH, 13)] {
        let layer = AdmissionLayer::public_reads();
        let pool = if path == READ {
            &layer.reads
        } else {
            &layer.backlog.as_ref().unwrap().batch_active
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let polls = Arc::new(AtomicUsize::new(0));
        let mut service = layer.layer(probe(calls.clone()));
        let _rest = pool.clone().try_acquire_many_owned(active - 1).unwrap();
        let last = pool.clone().try_acquire_owned().unwrap();
        let mut cx = Context::from_waker(Waker::noop());

        let mut queued: Vec<_> = (0..waiters)
            .map(|_| service.call(request(path, &polls)))
            .collect();
        for waiter in &mut queued {
            assert!(waiter.as_mut().poll(&mut cx).is_pending(), "{path}");
        }
        refused(service.call(request(path, &polls)).as_mut().poll(&mut cx));
        assert_eq!(calls.load(Relaxed), 0);
        assert_eq!(polls.load(Relaxed), 0);

        drop(queued.remove(1));
        let mut replacement = service.call(request(path, &polls));
        assert!(replacement.as_mut().poll(&mut cx).is_pending(), "{path}");
        refused(service.call(request(path, &polls)).as_mut().poll(&mut cx));
        assert_eq!(calls.load(Relaxed), 0);
        assert_eq!(polls.load(Relaxed), 0);

        drop(last);
        let response = timeout(WATCHDOG, queued.remove(0)).await.unwrap().unwrap();
        assert!(!response.headers().contains_key("grpc-status"));
        assert_eq!(calls.load(Relaxed), 1);
        assert!(polls.load(Relaxed) > 0);
        assert_eq!(pool.available_permits(), 0);
        assert!(queued[0].as_mut().poll(&mut cx).is_pending(), "{path}");

        drop(response);
        let next = timeout(WATCHDOG, queued.remove(0)).await.unwrap().unwrap();
        assert!(!next.headers().contains_key("grpc-status"));
        assert_eq!(calls.load(Relaxed), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn public_read_wait_times_out_without_dispatching_or_decoding() {
    let layer = AdmissionLayer::public_reads();
    let _reads = layer.reads.clone().try_acquire_many_owned(ACTIVE).unwrap();
    let _batch = layer
        .backlog
        .as_ref()
        .unwrap()
        .batch_active
        .clone()
        .try_acquire_many_owned(ACTIVE_BATCH)
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let polls = Arc::new(AtomicUsize::new(0));
    let mut service = layer.layer(probe(calls.clone()));
    let mut cx = Context::from_waker(Waker::noop());
    let mut queued = Vec::new();
    for (path, waiters) in [(READ, 8), (BATCH_READ, 13)] {
        for _ in 0..waiters {
            let mut waiter = service.call(request(path, &polls));
            assert!(waiter.as_mut().poll(&mut cx).is_pending(), "{path}");
            queued.push(waiter);
        }
    }
    timeout(WATCHDOG, async {
        for waiter in queued {
            let response = waiter.await.unwrap();
            assert_eq!(response.headers()["grpc-status"], "8");
        }
    })
    .await
    .expect("queued reads must time out while all active slots stay occupied");
    assert_eq!(calls.load(Relaxed), 0);
    assert_eq!(polls.load(Relaxed), 0);
}

#[tokio::test(start_paused = true)]
async fn unrelated_methods_and_standard_layers_keep_their_admission() {
    let layer = AdmissionLayer::public_reads();
    let _reads = layer.reads.clone().try_acquire_many_owned(ACTIVE).unwrap();
    let _unary = layer.unary.clone().try_acquire_many_owned(5).unwrap();
    let _batch = layer
        .backlog
        .as_ref()
        .unwrap()
        .batch_active
        .clone()
        .try_acquire_many_owned(ACTIVE_BATCH)
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let polls = Arc::new(AtomicUsize::new(0));
    let mut service = layer.layer(probe(calls.clone()));
    let mut cx = Context::from_waker(Waker::noop());
    for path in [
        GET_ACTION,
        UPDATE_ACTION,
        "/google.bytestream.ByteStream/QueryWriteStatus",
        FIND,
        UPDATE,
    ] {
        refused(service.call(request(path, &polls)).as_mut().poll(&mut cx));
    }
    for layer in [
        AdmissionLayer::default(),
        AdmissionLayer::new(Some(HeaderValue::from_static("owner"))),
    ] {
        let _reads = layer.reads.clone().try_acquire_many_owned(ACTIVE).unwrap();
        let _unary = layer.unary.clone().try_acquire_many_owned(ACTIVE).unwrap();
        let mut standard = layer.layer(probe(calls.clone()));
        for path in [READ, BATCH_READ] {
            refused(standard.call(request(path, &polls)).as_mut().poll(&mut cx));
        }
    }
    assert_eq!(calls.load(Relaxed), 0);
    assert_eq!(polls.load(Relaxed), 0);

    for path in ["/google.bytestream.ByteStream/Write", REGISTER] {
        let result = service.call(request(path, &polls)).as_mut().poll(&mut cx);
        let Poll::Ready(Ok(response)) = result else {
            panic!("existing bypass must dispatch: {path}");
        };
        assert!(!response.headers().contains_key("grpc-status"), "{path}");
    }
    assert_eq!(calls.load(Relaxed), 2);
}

const UPDATE: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs";
const FIND: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs";

fn accepted(result: Poll<Result<Response<Body>, Infallible>>, method: &str) -> Response<Body> {
    let Poll::Ready(Ok(response)) = result else {
        panic!("expected immediate dispatch for {method}");
    };
    assert!(!response.headers().contains_key("grpc-status"), "{method}");
    response
}

#[tokio::test(start_paused = true)]
async fn full_batch_backlog_does_not_consume_progress_for_writes_or_lookups() {
    let layer = AdmissionLayer::public_reads();
    let polls = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut service = layer.layer(probe(calls.clone()));
    let mut cx = Context::from_waker(Waker::noop());
    let mut active = Vec::new();
    let mut pending = std::collections::VecDeque::new();
    for _ in 0..16 {
        let mut call = service.call(request(BATCH_READ, &polls));
        match call.as_mut().poll(&mut cx) {
            Poll::Pending => pending.push_back(call),
            result => active.push(accepted(result, BATCH_READ)),
        }
    }
    assert!(!active.is_empty() && !pending.is_empty());
    for _ in 0..16 {
        // Exercise semaphore handoff on every turn with the queue replenished.
        drop(active.pop().unwrap());
        let mut next = pending.pop_front().unwrap();
        active.push(accepted(next.as_mut().poll(&mut cx), BATCH_READ));
        let mut replacement = service.call(request(BATCH_READ, &polls));
        assert!(replacement.as_mut().poll(&mut cx).is_pending());
        pending.push_back(replacement);
        refused(
            service
                .call(request(BATCH_READ, &polls))
                .as_mut()
                .poll(&mut cx),
        );

        let _mixed = [UPDATE, FIND, GET_ACTION, UPDATE_ACTION, FIND].map(|path| {
            accepted(
                service.call(request(path, &polls)).as_mut().poll(&mut cx),
                path,
            )
        });
        refused(service.call(request(UPDATE, &polls)).as_mut().poll(&mut cx));
    }
    assert_eq!(active.len(), 3);
    assert_eq!(pending.len(), 13);
    assert_eq!(calls.load(Relaxed), 3 + 16 * 6);

    drop(active);
    drop(pending);
    let _all = std::array::from_fn::<_, 8, _>(|_| {
        accepted(
            service.call(request(UPDATE, &polls)).as_mut().poll(&mut cx),
            UPDATE,
        )
    });
    refused(service.call(request(UPDATE, &polls)).as_mut().poll(&mut cx));
}

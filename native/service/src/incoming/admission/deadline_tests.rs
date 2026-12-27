use super::{Admission, AdmissionLayer};
use hyper::{Request, Response};
use std::{
    convert::Infallible,
    future::{Future, Ready, ready},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
};
use tokio::{
    sync::OwnedSemaphorePermit,
    time::{Duration, Instant, sleep_until, timeout},
};
use tonic::body::Body;
use tower::{Layer, Service};

const READ: &str = "/google.bytestream.ByteStream/Read";
const BATCH: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";
const WAIT: Duration = Duration::from_millis(50);
const WATCHDOG: Duration = Duration::from_secs(2);
const ACTIVE: u32 = 8;

#[derive(Clone, Default)]
struct Probe(Arc<AtomicUsize>);

impl Probe {
    fn count(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

impl Service<Request<Body>> for Probe {
    type Response = Response<Body>;
    type Error = Infallible;
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: Request<Body>) -> Self::Future {
        self.0.fetch_add(1, Ordering::Relaxed);
        ready(Ok(Response::new(Body::empty())))
    }
}

fn fixture(layer: &AdmissionLayer) -> (Admission<Probe>, Probe) {
    let probe = Probe::default();
    (layer.layer(probe.clone()), probe)
}

fn request(path: &str) -> Request<Body> {
    Request::post(path)
        .header("content-type", "application/grpc")
        .body(Body::empty())
        .unwrap()
}

fn hold(layer: &AdmissionLayer, path: &str) -> OwnedSemaphorePermit {
    let (pool, active) = match (path, &layer.backlog) {
        (READ, _) => (&layer.reads, ACTIVE),
        (BATCH, Some(queue)) => (&queue.batch_active, 3),
        (BATCH, None) => (&layer.unary, ACTIVE),
        _ => panic!("unknown fixture pool"),
    };
    pool.clone().try_acquire_many_owned(active).unwrap()
}

fn poll<F: Future + ?Sized>(call: Pin<&mut F>) -> Poll<F::Output> {
    call.poll(&mut Context::from_waker(Waker::noop()))
}

fn refused(response: Response<Body>) {
    assert_eq!(response.headers()["grpc-status"], "8");
}

fn immediately_refused<F>(call: F, path: &str)
where
    F: Future<Output = Result<Response<Body>, Infallible>>,
{
    let mut call = std::pin::pin!(call);
    match poll(call.as_mut()) {
        Poll::Ready(Ok(response)) => refused(response),
        other => panic!("{path} should fail on its first poll, got {other:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn public_read_backlogs_are_independent() {
    let layer = AdmissionLayer::public_reads();
    let reads = hold(&layer, READ);
    let _unary = hold(&layer, BATCH);
    let (mut service, probe) = fixture(&layer);
    let mut queued: [_; 2] = std::array::from_fn(|_| Vec::new());
    for (path, queue) in [READ, BATCH].into_iter().zip(&mut queued) {
        for _ in 0..if path == READ { 8 } else { 13 } {
            let mut call = service.call(request(path));
            assert!(poll(call.as_mut()).is_pending(), "{path}");
            queue.push(call);
        }
        immediately_refused(service.call(request(path)), path);
    }
    assert_eq!(probe.count(), 0);

    for (path, queue) in [READ, BATCH].into_iter().zip(&mut queued) {
        drop(queue.pop().unwrap());
        let mut replacement = service.call(request(path));
        assert!(poll(replacement.as_mut()).is_pending(), "{path}");
        queue.push(replacement);
        immediately_refused(service.call(request(path)), path);
    }
    assert_eq!(probe.count(), 0);

    drop(reads);
    let response = timeout(WATCHDOG, queued[0].remove(0))
        .await
        .expect("read did not acquire freed capacity")
        .unwrap();
    assert!(!response.headers().contains_key("grpc-status"));
    assert_eq!(probe.count(), 1);
    assert!(poll(queued[1][0].as_mut()).is_pending());
}

#[tokio::test(start_paused = true)]
async fn saturated_public_reads_time_out_without_dispatch() {
    for path in [READ, BATCH] {
        let layer = AdmissionLayer::public_reads();
        let _held = hold(&layer, path);
        let (mut service, probe) = fixture(&layer);
        let began = Instant::now();
        let response = timeout(WATCHDOG, service.call(request(path)))
            .await
            .expect("an occupied pool must not wait indefinitely")
            .unwrap();
        assert!(began.elapsed() >= WAIT, "{path} failed early");
        refused(response);
        assert_eq!(probe.count(), 0, "{path}");
    }
}

#[tokio::test(start_paused = true)]
async fn expired_public_reads_cannot_dispatch_into_a_newly_free_slot() {
    for path in [READ, BATCH] {
        for first_poll_before_expiry in [true, false] {
            let layer = AdmissionLayer::public_reads();
            let held = hold(&layer, path);
            let (mut service, probe) = fixture(&layer);
            let mut call = service.call(request(path));
            if first_poll_before_expiry {
                assert!(poll(call.as_mut()).is_pending(), "{path}");
            }
            // Keep the pool saturated for the entire deadline. Release it
            // before the next poll so the semaphore is ready alongside expiry.
            sleep_until(Instant::now() + 2 * WAIT).await;
            assert_eq!(probe.count(), 0, "{path}");
            drop(held);
            immediately_refused(call, path);
            assert_eq!(probe.count(), 0, "{path}");

            let response = timeout(WATCHDOG, service.call(request(path)))
                .await
                .expect("fresh request did not acquire available capacity")
                .unwrap();
            assert!(!response.headers().contains_key("grpc-status"));
            assert_eq!(probe.count(), 1);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn default_reads_and_unrelated_public_calls_keep_existing_admission() {
    let default = AdmissionLayer::default();
    let _default_read = hold(&default, READ);
    let _default_unary = hold(&default, BATCH);
    let (mut service, probe) = fixture(&default);
    for path in [READ, BATCH] {
        immediately_refused(service.call(request(path)), path);
    }
    assert_eq!(probe.count(), 0);

    let public = AdmissionLayer::public_reads();
    let _public_read = hold(&public, READ);
    let _public_batch = hold(&public, BATCH);
    let _public_unary = public.unary.clone().try_acquire_many_owned(5).unwrap();
    let (mut service, probe) = fixture(&public);
    for path in [
        "/google.bytestream.ByteStream/QueryWriteStatus",
        "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs",
        "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
        super::GET_ACTION,
        super::UPDATE_ACTION,
    ] {
        immediately_refused(service.call(request(path)), path);
    }
    assert_eq!(probe.count(), 0);

    // Streaming writes and mapping registration have their own admission.
    for path in ["/google.bytestream.ByteStream/Write", super::REGISTER] {
        let mut call = service.call(request(path));
        let Poll::Ready(Ok(response)) = poll(call.as_mut()) else {
            panic!("{path} should bypass these pools");
        };
        assert!(!response.headers().contains_key("grpc-status"));
    }
    assert_eq!(probe.count(), 2);
}

use super::*;
use std::{
    future::Future,
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context, Poll, Wake, Waker},
};
use tonic::Code;

pub(super) fn blob(id: u8) -> Blob {
    ([id; 32], u64::from(id) + 1)
}

pub(super) fn poll<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

pub(super) fn ready<F: Future>(future: Pin<&mut F>) -> F::Output {
    match poll(future) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("expected admission or result on this poll"),
    }
}

pub(super) fn queued<F: Future>(future: F) -> Pin<Box<F>> {
    let mut caller = Box::pin(future);
    assert!(poll(caller.as_mut()).is_pending(), "caller did not queue");
    caller
}

pub(super) fn leader(result: Result<Admission<'_>, Status>) -> Flight<'_> {
    match result.expect("admitted caller") {
        Admission::Leader(flight) => flight,
        Admission::Direct => panic!("expected leader, got direct admission"),
        Admission::Completed(_) => panic!("expected leader, got completed caller"),
    }
}

pub(super) fn idle<'a>(gather: &'a Gather, revision: i64, items: &[Blob]) -> Flight<'a> {
    fn send<F: Future + Send>(future: F) -> F {
        future
    }
    leader(ready(
        Box::pin(send(gather.enter(revision, items))).as_mut(),
    ))
}

pub(super) fn completed(result: Result<Admission<'_>, Status>) -> bool {
    match result.expect("successful member outcome") {
        Admission::Completed(committed) => committed,
        _ => panic!("an already dispatched member was admitted again"),
    }
}

pub(super) fn error(result: Result<Admission<'_>, Status>) -> Status {
    match result {
        Err(status) => status,
        Ok(_) => panic!("expected a failed member outcome"),
    }
}

#[derive(Default)]
pub(super) struct WakeFlag(AtomicBool);

impl Wake for WakeFlag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

impl WakeFlag {
    pub(super) fn observed(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

#[tokio::test]
async fn unsupported_shapes_use_direct_admission_without_queueing() {
    let gather = Gather::default();
    for (revision, items) in [
        (0, vec![blob(1)]),
        (1, vec![]),
        (1, vec![([0; 32], 0)]),
        (1, vec![blob(1), blob(1)]),
        (1, (0..17).map(blob).collect()),
    ] {
        assert!(matches!(
            ready(Box::pin(gather.enter(revision, &items)).as_mut()),
            Ok(Admission::Direct)
        ));
    }
    assert!(gather.state.lock().unwrap().waiting.is_empty());
}

#[tokio::test]
async fn degraded_calls_form_exclusive_barriers_between_full_ack_groups() {
    let gather = Gather::default();
    let first = idle(&gather, 3, &[blob(1)]);
    let full_items = [blob(2)];
    let last_items = [blob(3)];
    let mut full = queued(gather.enter(3, &full_items));
    let mut repair_a = queued(gather.enqueue(None, &[]));
    let mut repair_b = queued(gather.enqueue(None, &[]));
    let mut last = queued(gather.enter(3, &last_items));
    drop(first);
    let head = leader(ready(full.as_mut()));
    assert_eq!(head.batches(), &[full_items.to_vec()]);
    drop(head);
    let a = leader(ready(repair_a.as_mut()));
    assert_eq!(a.batches(), &[Vec::<Blob>::new()]);
    assert!(poll(repair_b.as_mut()).is_pending());
    assert!(poll(last.as_mut()).is_pending());
    drop(a);
    let b = leader(ready(repair_b.as_mut()));
    assert_eq!(b.batches(), &[Vec::<Blob>::new()]);
    assert!(poll(last.as_mut()).is_pending());
    drop(b);
    assert_eq!(
        leader(ready(last.as_mut())).batches(),
        &[last_items.to_vec()]
    );
}

#[tokio::test]
async fn cancelling_an_idle_queue_head_wakes_its_successor() {
    let gather = Gather::default();
    let first = idle(&gather, 1, &[blob(0)]);
    let cancelled_items = [blob(1)];
    let next_items = [blob(2)];
    let follower_items = [blob(3)];
    let cancelled = queued(gather.enter(1, &cancelled_items));
    let mut next = queued(gather.enter(1, &next_items));
    let mut follower = queued(gather.enter(1, &follower_items));
    drop(first);

    let wake = Arc::new(WakeFlag::default());
    let waker = Waker::from(wake.clone());
    assert!(
        next.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(cancelled);
    assert!(wake.observed(), "cancelling the head lost a wakeup");
    let flight = leader(ready(next.as_mut()));
    assert_eq!(
        flight.batches(),
        &[next_items.to_vec(), follower_items.to_vec()]
    );
    flight.finish(vec![Ok(true); 2]).unwrap();
    assert!(completed(ready(follower.as_mut())));
}

#[tokio::test]
async fn an_expired_head_is_skipped_before_its_timer_is_polled() {
    let gather = Gather::default();
    let first = idle(&gather, 1, &[blob(0)]);
    let expired_items = [blob(1)];
    let next_items = [blob(2)];
    let mut expired = queued(gather.enter(1, &expired_items));
    let mut next = queued(gather.enter(1, &next_items));
    gather
        .state
        .lock()
        .unwrap()
        .waiting
        .front_mut()
        .unwrap()
        .deadline = Instant::now();
    drop(first);

    let flight = leader(ready(next.as_mut()));
    assert_eq!(flight.batches(), &[next_items.to_vec()]);
    let status = error(ready(expired.as_mut()));
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert_eq!(status.message(), "catalog publication wait expired");
}

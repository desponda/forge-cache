//! Verify terminal replies and queued inputs when an elected turn unwinds.
use super::{Backend, BatchInput, Job, Kind, Queue, Reply, Turn};
use crate::{Store, cas_dir::Dir};
use sha2::{Digest, Sha256};
use std::{sync::RwLock, thread};
use tokio::sync::oneshot;
use tonic::Code;

fn stream_job(bytes: &[u8]) -> (Job, oneshot::Receiver<()>, oneshot::Receiver<Reply>) {
    let mut input = BatchInput::new(Sha256::digest(bytes).into(), bytes.to_vec());
    input.prevalidate();
    let (cancel, alive) = oneshot::channel();
    let (notify, reply) = oneshot::channel();
    (
        Job {
            kind: Kind::Stream,
            enqueued: None,
            items: vec![input],
            cancel,
            notify,
        },
        alive,
        reply,
    )
}

#[test]
fn poisoned_election_releases_unscheduled_jobs_and_preserves_completed_receipts() {
    const CAPACITY: u64 = 4096;
    const ACKED: &[u8] = b"completed before the dispatcher fault";
    const QUEUED: &[u8] = b"pending when the dispatcher faults";
    let dir = Dir::new();
    let store = RwLock::new(Backend::from(Store::open(&dir.0, CAPACITY, 4, 4).unwrap()));
    let queue = Queue::default();
    let (completed, _completed_alive, mut completed_reply) = stream_job(ACKED);
    let (pending, _pending_alive, mut pending_reply) = stream_job(QUEUED);
    queue.dispatch(&mut store.write().unwrap(), vec![completed]);
    queue.pending.lock().unwrap().jobs.push_back(pending);

    // Model a panic after election and before detaching the selected prefix.
    // Neither recipient has entered wait, so no scheduler race is needed.
    thread::scope(|scope| {
        let dispatcher = scope.spawn(|| {
            let _turn = {
                let mut state = queue.pending.lock().unwrap();
                assert!(!state.draining);
                state.draining = true;
                Turn(&queue)
            };
            let _writer = store.write().unwrap();
            let _pending = queue.pending.lock().unwrap();
            panic!("injected unwind while selecting the next FIFO prefix");
        });
        assert!(dispatcher.join().is_err());
    });
    assert!(store.is_poisoned());
    assert!(queue.pending.is_poisoned());
    let completed_result = queue.wait(&store, &mut completed_reply);
    let pending_result = queue.wait(&store, &mut pending_reply);
    let (draining, retained) = {
        let state = queue.pending.lock().unwrap_or_else(|err| err.into_inner());
        (state.draining, state.jobs.len())
    };
    let pending_sender_closed = matches!(
        pending_reply.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    );
    drop(store);

    let reopened = Store::open_existing(&dir.0, CAPACITY, 4, 4).unwrap();
    assert_eq!(
        reopened
            .get(Sha256::digest(ACKED).into(), ACKED.len() as u64)
            .unwrap()
            .as_deref(),
        Some(ACKED)
    );
    assert!(
        reopened
            .get(Sha256::digest(QUEUED).into(), QUEUED.len() as u64)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        (
            matches!(completed_result, Ok(items) if matches!(items.as_slice(), [Ok(())])),
            pending_result.unwrap_err().code(),
            pending_sender_closed,
            draining,
            retained
        ),
        (true, Code::Internal, true, false, 0)
    );
}

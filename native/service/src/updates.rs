mod mixed;

use crate::metrics::Uploads;
use crate::{BATCH, Backend, storage_error};
use forge_service::store::BatchInput;
use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::Instant;
use tokio::sync::oneshot;
use tonic::Status;

type Reply = Result<Vec<io::Result<()>>, Status>;
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Batch,
    SingletonBatch,
    Stream,
    StreamFallback,
}

impl Kind {
    fn homogeneous(self) -> Self {
        match self {
            Self::SingletonBatch => Self::Batch,
            other => other,
        }
    }
}

struct Job {
    kind: Kind,
    enqueued: Option<Instant>,
    items: Vec<BatchInput>,
    cancel: oneshot::Sender<()>,
    notify: oneshot::Sender<Reply>,
}

impl Job {
    fn finish(self, reply: Reply) {
        // A woken caller can immediately return both its worker and transfer
        // permits. Release the input they cover before publishing the reply.
        drop(self.items);
        drop(self.cancel);
        let _ = self.notify.send(reply);
    }
}

#[derive(Default)]
struct Pending {
    jobs: VecDeque<Job>,
    draining: bool,
}

#[derive(Default)]
pub(crate) struct Queue {
    pending: Mutex<Pending>,
    changed: Condvar,
    metrics: Option<Arc<Uploads>>,
    #[cfg(test)]
    groups: std::sync::atomic::AtomicUsize,
}

// Give the next FIFO prefix a dispatcher even if the previous writer
// panicked. A poisoned store will then reject all remaining work.
struct Turn<'a>(&'a Queue);

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut pending = self.0.pending.lock().unwrap_or_else(|err| {
            // No caller can drain a poisoned queue. Disconnect every
            // unscheduled reply and release its input buffer now.
            let mut state = err.into_inner();
            state.jobs.clear();
            state
        });
        pending.draining = false;
        drop(pending);
        self.0.changed.notify_all();
    }
}

fn cancelled() -> Status {
    Status::cancelled("client disconnected")
}
fn unavailable() -> Status {
    Status::internal("store unavailable")
}

fn check_reply(result: io::Result<Vec<io::Result<()>>>, count: usize) -> Reply {
    let outcomes = result.map_err(storage_error)?;
    if outcomes.len() != count {
        return Err(Status::internal("incomplete batch result"));
    }
    Ok(outcomes)
}

impl Queue {
    pub fn observed(metrics: Arc<Uploads>) -> Self {
        Self {
            metrics: Some(metrics),
            ..Self::default()
        }
    }

    fn flush<'a>(
        &self,
        db: &mut Backend,
        inputs: impl Iterator<Item = &'a BatchInput>,
        jobs: &[Job],
    ) -> Reply {
        if let Backend::Standard(store) = db {
            let inputs: Vec<_> = inputs.collect();
            self.observe_flush(jobs, inputs.len(), || store.put_batch_inputs(&inputs))
        } else {
            let parts: Vec<_> = inputs.map(BatchInput::as_pair).collect();
            self.observe_flush(jobs, parts.len(), || db.put_batch(&parts))
        }
    }

    // One duration per storage flush, one wait per participating queued
    // RPC. A direct call never enters the FIFO and has no queue wait.
    fn observe_flush(
        &self,
        jobs: &[Job],
        count: usize,
        write: impl FnOnce() -> io::Result<Vec<io::Result<()>>>,
    ) -> Reply {
        let Some(metrics) = &self.metrics else {
            return check_reply(write(), count);
        };
        let start = Instant::now();
        let result = check_reply(write(), count);
        Self::record_flush(metrics, jobs, start, &result);
        result
    }

    fn record_flush(metrics: &Uploads, jobs: &[Job], start: Instant, result: &Reply) {
        let service = start.elapsed().as_nanos() as u64;
        // Preserve the documented batch-only queue count and wait time.
        // A mixed attempt can also commit streams, which have their own count.
        let mut wait = 0u64;
        let mut batches = 0u64;
        for job in jobs.iter().filter(|j| j.kind.homogeneous() == Kind::Batch) {
            batches += 1;
            if let Some(enqueued) = job.enqueued {
                wait = wait.wrapping_add(start.duration_since(enqueued).as_nanos() as u64);
            }
        }
        metrics.observe(
            batches,
            jobs.len() as u64 - batches,
            wait,
            service,
            result.is_err(),
        );
    }

    // Cache::run retains one of eight slots for each caller until its reply.
    pub fn submit(
        &self,
        store: &RwLock<Backend>,
        items: Vec<BatchInput>,
        cancel: oneshot::Sender<()>,
    ) -> Reply {
        self.submit_job(store, items, cancel, Kind::Batch)
    }

    // Use this only when the original BatchUpdateBlobs had one item,
    // before malformed item replies are split out at the protocol boundary.
    pub(crate) fn submit_singleton_batch(
        &self,
        store: &RwLock<Backend>,
        items: Vec<BatchInput>,
        cancel: oneshot::Sender<()>,
    ) -> Reply {
        debug_assert_eq!(items.len(), 1);
        self.submit_job(store, items, cancel, Kind::SingletonBatch)
    }

    pub(crate) fn submit_stream(
        &self,
        store: &RwLock<Backend>,
        item: BatchInput,
        cancel: oneshot::Sender<()>,
    ) -> Result<(), Status> {
        let mut outcomes = self.submit_job(store, vec![item], cancel, Kind::Stream)?;
        outcomes
            .pop()
            .ok_or_else(unavailable)?
            .map_err(storage_error)
    }

    fn submit_job(
        &self,
        store: &RwLock<Backend>,
        items: Vec<BatchInput>,
        cancel: oneshot::Sender<()>,
        kind: Kind,
    ) -> Reply {
        let mut pending = self.pending.lock().map_err(|_| unavailable())?;
        if pending.jobs.is_empty()
            && let Ok(mut db) = store.try_write()
        {
            drop(pending);
            if cancel.is_closed() {
                return Err(cancelled());
            }
            if kind == Kind::Stream {
                return Self::one_stream(&mut db, &items);
            }
            return self.flush(&mut db, items.iter(), &[]);
        }
        let (notify, mut answer) = oneshot::channel();
        pending.jobs.push_back(Job {
            kind,
            enqueued: self.metrics.as_ref().map(|_| Instant::now()),
            items,
            cancel,
            notify,
        });
        drop(pending);
        self.wait(store, &mut answer)
    }

    // Only one blocking caller competes for the writer on the queue's behalf.
    // Peers can collect a completed reply without ever waiting for an
    // unrelated writer. The same mutex protects election and sleep, so a
    // dispatcher cannot relinquish its turn between a check and a wait.
    fn wait(&self, store: &RwLock<Backend>, answer: &mut oneshot::Receiver<Reply>) -> Reply {
        loop {
            let _turn = {
                let mut state = self.pending.lock();
                loop {
                    // Even a poisoned queue cannot revoke a receipt already
                    // delivered by a previous turn.
                    match answer.try_recv() {
                        Ok(reply) => return reply,
                        Err(oneshot::error::TryRecvError::Closed) => return Err(unavailable()),
                        Err(oneshot::error::TryRecvError::Empty) => {}
                    }
                    let mut pending = state.map_err(|_| unavailable())?;
                    if !pending.draining {
                        pending.draining = true;
                        break Turn(self);
                    }
                    #[cfg(test)]
                    fallback_commit_replies::before_follower_wait();
                    state = self.changed.wait(pending);
                }
            };
            let Ok(mut db) = store.write() else {
                self.pending.lock().map_err(|_| unavailable())?.jobs.clear();
                return Err(unavailable());
            };
            self.dispatch_waiting(&mut db)?;
            if let Ok(reply) = answer.try_recv() {
                return reply;
            }
        }
    }

    fn dispatch_waiting(&self, db: &mut Backend) -> Result<(), Status> {
        let mut pending = self.pending.lock().map_err(|_| unavailable())?;
        let waiting = pending.jobs.len();
        if let Backend::Standard(owner) = db
            && let Some(count) = mixed::prefix_len(&pending.jobs)
        {
            let jobs = pending.jobs.drain(..count).collect();
            drop(pending);
            let Some(unstarted) = self.try_mixed(owner, jobs) else {
                return Ok(());
            };
            pending = self.pending.lock().map_err(|_| unavailable())?;
            // Run the same homogeneous turn that would have run before the
            // read-only mixed preflight. Arrivals during that preflight stay
            // behind the jobs that were already waiting.
            for job in unstarted.into_iter().rev() {
                pending.jobs.push_front(job);
            }
        }

        let queue = &mut pending.jobs;
        let first = queue.pop_front().ok_or_else(unavailable)?;
        let kind = first.kind.homogeneous();
        let mut jobs = vec![first];
        if kind != Kind::StreamFallback
            && let [input] = jobs[0].items.as_slice()
        {
            // A client batch remains indivisible. Only limit optional
            // grouping of independent calls, never the first request.
            let budget = match db {
                Backend::Standard(_) => BATCH,
                Backend::Retaining(db, _) => BATCH.min(db.grouping_budget()),
            };
            let mut remaining = (budget as usize).saturating_sub(input.as_pair().1.len());
            while jobs.len() < waiting {
                let Some(job) = queue.front() else { break };
                if job.kind.homogeneous() != kind {
                    break;
                }
                let [input] = job.items.as_slice() else {
                    break;
                };
                let len = input.as_pair().1.len();
                if len > remaining {
                    break;
                }
                remaining -= len;
                jobs.push(queue.pop_front().unwrap());
            }
        }
        drop(pending);
        self.dispatch(db, jobs);
        Ok(())
    }

    #[cfg(test)]
    fn stream_groups(&self) -> usize {
        self.groups.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn one_stream(db: &mut Backend, inputs: &[BatchInput]) -> Reply {
        let (Backend::Standard(owner), [input]) = (db, inputs) else {
            return Err(unavailable());
        };
        #[cfg(test)]
        fallback_commit_replies::before_singleton(input);
        Ok(vec![owner.put_input(input)])
    }

    // The homogeneous stream path retains its original admission and
    // fallback rules. Buffering and transfer permits stay per call.
    fn streams(&self, db: &mut Backend, jobs: Vec<Job>) {
        let result = match db {
            Backend::Standard(owner) if jobs.len() > 1 => {
                let items = jobs.iter().map(|job| &job.items[0]).collect::<Vec<_>>();
                owner.try_group_fresh(&items)
            }
            _ => Ok(None),
        };
        let reply = match result {
            Ok(None) => {
                // A fallback has independent commit points. Return the
                // unstarted suffix to the front before doing any I/O so
                // each turn can release its caller at its own commit.
                // Keep singleton mode even if cancellation or later
                // arrivals would make the new prefix eligible to group.
                let mut jobs = jobs.into_iter();
                let job = jobs.next().expect("nonempty stream prefix");
                if !jobs.as_slice().is_empty() {
                    let Ok(mut pending) = self.pending.lock() else {
                        return;
                    };
                    for mut request in jobs.rev() {
                        request.kind = Kind::StreamFallback;
                        pending.jobs.push_front(request);
                    }
                }
                let result = if job.cancel.is_closed() {
                    Err(cancelled())
                } else {
                    Self::one_stream(db, &job.items)
                };
                job.finish(result);
                return;
            }
            Ok(Some(values)) => {
                #[cfg(test)]
                self.groups
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                check_reply(Ok(values), jobs.len())
            }
            Err(error) => Err(storage_error(error)),
        };
        Self::deliver(jobs, reply);
    }

    fn dispatch(&self, db: &mut Backend, jobs: Vec<Job>) {
        let jobs: Vec<_> = jobs
            .into_iter()
            .filter_map(|job| {
                if job.cancel.is_closed() {
                    job.finish(Err(cancelled()));
                    None
                } else {
                    Some(job)
                }
            })
            .collect();
        let Some(first) = jobs.first() else {
            return;
        };
        if first.kind.homogeneous() != Kind::Batch {
            return self.streams(db, jobs);
        }
        let inputs = jobs.iter().flat_map(|job| &job.items);
        let result = self.flush(db, inputs, &jobs);
        Self::deliver(jobs, result);
    }

    fn deliver(jobs: Vec<Job>, result: Reply) {
        let mut results = result.map(Vec::into_iter);
        for job in jobs {
            let reply = match &mut results {
                Ok(values) => Ok(values.by_ref().take(job.items.len()).collect()),
                Err(status) => Err(status.clone()),
            };
            job.finish(reply);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Store;
    use sha2::{Digest, Sha256};
    use tonic::Code;

    type Item = ([u8; 32], Vec<u8>);

    fn raw((key, data): Item) -> BatchInput {
        BatchInput::new(key, data)
    }

    fn item(n: u8) -> Item {
        (Sha256::digest([n]).into(), vec![n])
    }

    #[test]
    fn release_queued_input_before_waking_the_completed_caller() {
        use std::task::{Context, Wake, Waker};

        // Job owns its input before the cancellation sender. Observe that
        // sender's destruction synchronously at the first possible wakeup.
        struct Observer(Mutex<oneshot::Receiver<()>>);
        impl Wake for Observer {
            fn wake(self: Arc<Self>) {
                assert_eq!(
                    self.0.lock().unwrap().try_recv(),
                    Err(oneshot::error::TryRecvError::Closed),
                    "the caller could release its permit before the job was dropped"
                );
            }
        }

        let queue = Queue::default();
        let (alive, mut answer) = enqueue(&queue, vec![item(1)]);
        let waker = Waker::from(Arc::new(Observer(Mutex::new(alive))));
        let mut context = Context::from_waker(&waker);
        assert!(
            std::pin::Pin::new(&mut answer)
                .poll(&mut context)
                .is_pending()
        );
        let job = queue.pending.lock().unwrap().jobs.pop_front().unwrap();
        Queue::deliver(vec![job], Ok(vec![Ok(())]));
        assert!(answer.try_recv().unwrap().unwrap()[0].is_ok());
    }

    fn enqueue(
        queue: &Queue,
        items: Vec<Item>,
    ) -> (oneshot::Receiver<()>, oneshot::Receiver<Reply>) {
        let (cancel, alive) = oneshot::channel();
        let (notify, answer) = oneshot::channel();
        queue.pending.lock().unwrap().jobs.push_back(Job {
            kind: Kind::Batch,
            enqueued: queue.metrics.as_ref().map(|_| Instant::now()),
            items: items.into_iter().map(raw).collect(),
            cancel,
            notify,
        });
        (alive, answer)
    }

    #[test]
    fn cancelled_head_and_item_errors_preserve_order_and_quota() {
        let dir = crate::cas_dir::Dir::new();
        let db = RwLock::new(Backend::from(Store::open(&dir.0, 1, 1, 1).unwrap()));
        let metrics = Arc::new(Uploads::default());
        let q = Queue::observed(metrics.clone());
        let (abort, mut a) = enqueue(&q, vec![item(1)]);
        drop(abort);
        let (_b, mut b) = enqueue(&q, vec![item(2)]);
        let (_c, mut c) = enqueue(&q, vec![item(3)]);
        assert_eq!(
            q.wait(&db, &mut c).unwrap()[0].as_ref().unwrap_err().kind(),
            io::ErrorKind::StorageFull
        );
        assert_eq!(q.wait(&db, &mut a).unwrap_err().code(), Code::Cancelled);
        assert!(q.wait(&db, &mut b).unwrap()[0].is_ok());
        assert_eq!(db.read().unwrap().get(item(2).0, 1).unwrap(), Some(vec![2]));
        let counts = metrics.snapshot();
        assert_eq!(
            (
                counts.direct,
                counts.queued,
                counts.flushes,
                counts.failures
            ),
            (0, 2, 1, 0)
        );
    }

    #[test]
    fn nonfit_prefix_and_multi_item_rpc_cannot_be_overtaken() {
        let dir = crate::cas_dir::Dir::new();
        let db = RwLock::new(Backend::from(Store::open(&dir.0, 2, 2, 2).unwrap()));
        let q = Queue::default();
        let (_a, mut a) = enqueue(&q, vec![item(1)]);
        let (_b, mut b) = enqueue(&q, vec![([0; 32], vec![0; BATCH as usize])]);
        let (_c, mut c) = enqueue(&q, vec![item(2), item(3)]);
        let (cancel, _guard) = oneshot::channel();
        assert_eq!(
            q.submit(&db, vec![raw(item(4))], cancel).unwrap()[0]
                .as_ref()
                .unwrap_err()
                .kind(),
            io::ErrorKind::StorageFull
        );
        assert!(q.wait(&db, &mut a).unwrap()[0].is_ok());
        assert_eq!(
            q.wait(&db, &mut b).unwrap()[0].as_ref().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        let values = q.wait(&db, &mut c).unwrap();
        assert!(values[0].is_ok() && values[1].is_err());
    }

    #[test]
    fn corrupt_duplicate_aborts_a_valid_sibling_in_the_same_group() {
        use std::io::Write;
        let dir = crate::cas_dir::Dir::new();
        let mut db = Store::open(&dir.0, 2, 2, 2).unwrap();
        db.put(item(0).0, &[0]).unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(dir.0.join("payload.v1.seg"))
            .unwrap()
            .write_all(&[2])
            .unwrap();
        let db = RwLock::new(Backend::from(db));
        let metrics = Arc::new(Uploads::default());
        let q = Queue::observed(metrics.clone());
        let (_a, mut a) = enqueue(&q, vec![item(1)]);
        let (_b, mut b) = enqueue(&q, vec![item(0)]);
        assert_eq!(q.wait(&db, &mut a).unwrap_err().code(), Code::DataLoss);
        assert_eq!(q.wait(&db, &mut b).unwrap_err().code(), Code::DataLoss);
        assert!(!db.read().unwrap().contains(item(1).0, 1).unwrap());
        let counts = metrics.snapshot();
        assert_eq!((counts.queued, counts.flushes, counts.failures), (2, 1, 1));
    }

    #[test]
    fn poisoned_writer_fails_closed_without_retaining_more_jobs() {
        let dir = crate::cas_dir::Dir::new();
        let db = RwLock::new(Backend::from(Store::open(&dir.0, 2, 2, 2).unwrap()));
        let q = Queue::default();
        let (_a, mut a) = enqueue(&q, vec![item(1)]);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = db.write().unwrap();
            panic!("simulated writer panic");
        }));
        assert_eq!(q.wait(&db, &mut a).unwrap_err().code(), Code::Internal);
        let (cancel, _guard) = oneshot::channel();
        assert_eq!(
            q.submit(&db, vec![raw(item(2))], cancel)
                .unwrap_err()
                .code(),
            Code::Internal
        );
        assert!(q.pending.lock().unwrap().jobs.is_empty());
    }

    #[test]
    fn concurrent_callers_drain_without_an_external_wakeup() {
        let dir = crate::cas_dir::Dir::new();
        let db = RwLock::new(Backend::from(Store::open(&dir.0, 8, 8, 8).unwrap()));
        let metrics = Arc::new(Uploads::default());
        let q = Queue::observed(metrics.clone());
        std::thread::scope(|scope| {
            let fence = db.read().unwrap();
            for n in 0..8 {
                let (db, q) = (&db, &q);
                scope.spawn(move || {
                    let (cancel, _guard) = oneshot::channel();
                    let mut input = raw(item(n));
                    input.prevalidate();
                    assert!(q.submit(db, vec![input], cancel).unwrap()[0].is_ok());
                });
            }
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while q.pending.lock().unwrap().jobs.len() != 8 {
                assert!(
                    std::time::Instant::now() < deadline,
                    "callers failed to queue"
                );
                std::thread::yield_now();
            }
            // A scrape never waits for the owner lock or counts pending jobs.
            assert_eq!(metrics.snapshot().queued, 0);
            drop(fence);
        });
        for n in 0..8 {
            assert_eq!(db.read().unwrap().get(item(n).0, 1).unwrap(), Some(vec![n]));
        }
        let counts = metrics.snapshot();
        assert_eq!(
            (
                counts.direct,
                counts.queued,
                counts.flushes,
                counts.failures
            ),
            (0, 8, 1, 0)
        );
        assert!(counts.wait_ns > 0 && counts.service_ns > 0);
    }
    #[test]
    fn coalesced_callers_do_not_evict_a_successful_sibling() {
        let dir = crate::cas_dir::Dir::new();
        let block = |id| {
            let data = vec![id; 4096];
            (Sha256::digest(&data).into(), data)
        };
        let mut db = Store::open(&dir.0, 8192, 2, 2).unwrap();
        for i in 1..=2 {
            let (key, data) = block(i);
            db.put(key, &data).unwrap();
        }
        let db = RwLock::new(
            Backend::retaining(
                db,
                forge_service::store::RetentionPolicy::Fifo,
                std::sync::Arc::default(),
            )
            .unwrap(),
        );
        let q = Queue::default();
        let (cancel, mut dropped) = enqueue(&q, vec![block(5)]);
        drop(cancel);
        let (_a, mut first) = enqueue(&q, vec![block(3)]);
        let (_b, mut second) = enqueue(&q, vec![block(1)]);
        let (_c, mut third) = enqueue(&q, vec![block(4)]);
        // Exercise dispatch with the original combined group even though
        // the scheduler now separates these requests on a full store.
        let jobs = q.pending.lock().unwrap().jobs.drain(..).collect();
        q.dispatch(&mut db.write().unwrap(), jobs);
        assert!(q.wait(&db, &mut first).unwrap()[0].is_ok());
        assert_eq!(
            q.wait(&db, &mut dropped).unwrap_err().code(),
            Code::Cancelled
        );
        assert!(q.wait(&db, &mut second).unwrap()[0].is_ok());
        assert_eq!(
            q.wait(&db, &mut third).unwrap()[0]
                .as_ref()
                .unwrap_err()
                .kind(),
            io::ErrorKind::StorageFull
        );
        let db = db.read().unwrap();
        for id in 1..=5 {
            let (key, data) = block(id);
            assert!(db.get(key, 4096).unwrap() == matches!(id, 1 | 3).then_some(data));
        }
    }

    #[test]
    fn cold_retaining_owner_still_drains_a_singleton_group() {
        let dir = crate::cas_dir::Dir::new();
        let db = RwLock::new(
            Backend::retaining(
                Store::open(&dir.0, 8192, 8, 8).unwrap(),
                forge_service::store::RetentionPolicy::Fifo,
                std::sync::Arc::default(),
            )
            .unwrap(),
        );
        let q = Queue::default();
        let (_a, mut first) = enqueue(&q, vec![item(1)]);
        let (_b, mut second) = enqueue(&q, vec![item(2)]);
        assert!(q.wait(&db, &mut first).unwrap()[0].is_ok());
        // No second caller drove the queue. Both replies must already be available.
        assert!(second.try_recv().unwrap().unwrap()[0].is_ok());
        assert!(q.pending.lock().unwrap().jobs.is_empty());
    }

    #[test]
    fn pressure_still_groups_requests_that_fit_the_remaining_tail() {
        let dir = crate::cas_dir::Dir::new();
        let mut owner = Backend::retaining(
            Store::open(&dir.0, 4098, 8, 8).unwrap(),
            forge_service::store::RetentionPolicy::Fifo,
            std::sync::Arc::default(),
        )
        .unwrap();
        let bytes = [1; 4096];
        owner.put(Sha256::digest(bytes).into(), &bytes).unwrap();
        let large = [2; 8192];
        let error = owner.put(Sha256::digest(large).into(), &large).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);

        let db = RwLock::new(owner);
        let q = Queue::default();
        let (_a, mut first) = enqueue(&q, vec![item(1)]);
        let (_b, mut second) = enqueue(&q, vec![item(2)]);
        let (_c, mut third) = enqueue(&q, vec![item(3)]);
        assert!(q.wait(&db, &mut first).unwrap()[0].is_ok());
        assert!(second.try_recv().unwrap().unwrap()[0].is_ok());
        assert_eq!(q.pending.lock().unwrap().jobs.len(), 1);
        assert!(q.wait(&db, &mut third).unwrap()[0].is_ok());
    }

    #[test]
    fn pressure_isolates_four_queued_writes_and_skips_cancelled_work() {
        let block = |id| {
            let bytes = vec![id; 4096];
            (Sha256::digest(&bytes).into(), bytes)
        };
        // Cold head releases a gap. Seven hot heads expose the tail.
        // An oversized ninth block instead rejects and rotates four victims.
        for (hot, size, survivors) in [
            (0, 4096, [6, 7, 8, 9]),
            (7, 4096, [5, 6, 7, 9]),
            (0, 8192, [1, 2, 3, 4]),
        ] {
            let dir = crate::cas_dir::Dir::new();
            let mut owner = Backend::retaining(
                Store::open(&dir.0, 8 * 4096, 16, 16).unwrap(),
                forge_service::store::RetentionPolicy::SecondChance,
                std::sync::Arc::default(),
            )
            .unwrap();
            for id in 1..=8 {
                let (key, data) = block(id);
                owner.put(key, &data).unwrap();
                if id <= hot {
                    assert_eq!(owner.get(key, 4096).unwrap(), Some(data));
                }
            }
            let db = RwLock::new(owner);
            let q = Queue::default();
            let bytes = vec![9; size];
            let key = Sha256::digest(&bytes).into();
            let (_alive, mut trigger) = enqueue(&q, vec![(key, bytes)]);
            let result = q.wait(&db, &mut trigger).unwrap().remove(0);
            if size == 4096 {
                result.unwrap();
            } else {
                assert_eq!(result.unwrap_err().kind(), io::ErrorKind::StorageFull);
                assert!(!db.read().unwrap().contains(key, size as u64).unwrap());
            }

            let (cancel, mut dropped) = enqueue(&q, vec![block(14)]);
            drop(cancel);
            let mut callers: Vec<_> = (10..=13).map(|id| enqueue(&q, vec![block(id)])).collect();
            for (i, (_, answer)) in callers.iter_mut().enumerate() {
                let result = q.wait(&db, answer).unwrap();
                assert_eq!(result.len(), 1);
                assert!(result[0].is_ok());
                assert_eq!(q.pending.lock().unwrap().jobs.len(), 3 - i);
            }
            assert_eq!(
                q.wait(&db, &mut dropped).unwrap_err().code(),
                Code::Cancelled
            );
            let db = db.read().unwrap();
            for id in 1..=14 {
                let (key, data) = block(id);
                let present = survivors.contains(&id) || (10..=13).contains(&id);
                assert!(db.get(key, 4096).unwrap() == present.then_some(data));
            }
            assert_eq!(db.audit(None).unwrap().parts, 8);
        }
    }

    #[test]
    fn pressured_multi_item_rpc_keeps_successes_and_only_retries_once() {
        let dir = crate::cas_dir::Dir::new();
        let mut owner = Backend::retaining(
            Store::open(&dir.0, 8192, 8, 8).unwrap(),
            forge_service::store::RetentionPolicy::Fifo,
            std::sync::Arc::default(),
        )
        .unwrap();
        let block = |id| {
            let bytes = vec![id; 4096];
            (Sha256::digest(&bytes).into(), bytes)
        };
        for id in 1..=3 {
            let (key, data) = block(id);
            owner.put(key, &data).unwrap();
        }
        let db = RwLock::new(owner);
        let q = Queue::default();
        // Item 2 is oldest, but its duplicate succeeds on the first pass.
        // Item 4 can replace 3. Item 5 has no second replacement budget.
        let (_alive, mut answer) = enqueue(&q, vec![block(4), block(2), block(5)]);
        let results = q.wait(&db, &mut answer).unwrap();
        assert_eq!(results.len(), 3);
        assert!(results[0].is_ok() && results[1].is_ok());
        assert_eq!(
            results[2].as_ref().unwrap_err().kind(),
            io::ErrorKind::StorageFull
        );
        let db = db.read().unwrap();
        for id in 1..=5 {
            let (key, data) = block(id);
            assert!(db.get(key, 4096).unwrap() == matches!(id, 2 | 4).then_some(data));
        }
    }
}

#[cfg(test)]
mod dispatch_wake_oracle;
#[cfg(test)]
mod fallback_commit_replies;
#[cfg(test)]
mod first_wave;
#[cfg(test)]
mod mixed_oracle;

#[cfg(test)]
mod stream_group_tests;
#[cfg(test)]
mod stream_isolation;
#[cfg(test)]
mod unwind;

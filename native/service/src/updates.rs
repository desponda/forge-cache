use crate::metrics::Uploads;
use crate::{BATCH, Backend, storage_error};
use forge_service::store::BatchInput;
use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;
use tokio::sync::oneshot;
use tonic::Status;

type Reply = Result<Vec<io::Result<()>>, Status>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Batch,
    Stream,
}

struct Job {
    kind: Kind,
    enqueued: Option<Instant>,
    items: Vec<BatchInput>,
    cancel: oneshot::Sender<()>,
    notify: oneshot::Sender<Reply>,
}

#[derive(Default)]
pub(crate) struct Queue(Mutex<VecDeque<Job>>, Option<Arc<Uploads>>);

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
        Self(Mutex::default(), Some(metrics))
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
        let Some(metrics) = &self.1 else {
            return check_reply(write(), count);
        };
        let start = Instant::now();
        let result = check_reply(write(), count);
        let service = start.elapsed().as_nanos() as u64;
        let wait = jobs
            .iter()
            .filter_map(|job| job.enqueued)
            .map(|at| start.duration_since(at).as_nanos() as u64)
            .fold(0, u64::wrapping_add);
        metrics.observe(jobs.len() as u64, wait, service, result.is_err());
        result
    }

    // Cache::run retains one of eight slots for each caller until its reply.
    pub fn submit(
        &self,
        store: &RwLock<Backend>,
        items: Vec<BatchInput>,
        cancel: oneshot::Sender<()>,
    ) -> Reply {
        self.submit_job(store, Kind::Batch, items, cancel)
    }

    pub fn submit_stream(
        &self,
        store: &RwLock<Backend>,
        input: BatchInput,
        cancel: oneshot::Sender<()>,
    ) -> Result<(), Status> {
        let [outcome]: [_; 1] = self
            .submit_job(store, Kind::Stream, vec![input], cancel)?
            .try_into()
            .map_err(|_| Status::internal("incomplete upload result"))?;
        outcome.map_err(storage_error)
    }

    fn submit_job(
        &self,
        store: &RwLock<Backend>,
        kind: Kind,
        items: Vec<BatchInput>,
        cancel: oneshot::Sender<()>,
    ) -> Reply {
        let mut queue = self.0.lock().map_err(|_| unavailable())?;
        if queue.is_empty()
            && let Ok(mut db) = store.try_write()
        {
            drop(queue);
            if cancel.is_closed() {
                return Err(cancelled());
            }
            return self.flush(&mut db, items.iter(), &[]);
        }
        let (notify, mut answer) = oneshot::channel();
        queue.push_back(Job {
            kind,
            enqueued: self.1.as_ref().map(|_| Instant::now()),
            items,
            cancel,
            notify,
        });
        drop(queue);
        self.wait(store, &mut answer)
    }

    // Each blocking caller may drain the oldest FIFO prefix. Deliver replies
    // under the writer lock so a missing reply always implies a queued job.
    fn wait(&self, store: &RwLock<Backend>, answer: &mut oneshot::Receiver<Reply>) -> Reply {
        loop {
            let Ok(mut db) = store.write() else {
                self.0.lock().map_err(|_| unavailable())?.clear();
                return Err(unavailable());
            };
            match answer.try_recv() {
                Ok(reply) => return reply,
                Err(oneshot::error::TryRecvError::Closed) => return Err(unavailable()),
                Err(oneshot::error::TryRecvError::Empty) => {}
            }
            let mut queue = self.0.lock().map_err(|_| unavailable())?;
            let first = queue.pop_front().ok_or_else(unavailable)?;
            let kind = first.kind;
            let mut jobs = vec![first];
            if let [input] = jobs[0].items.as_slice() {
                // A client batch remains indivisible. Only limit optional
                // grouping of independent calls, never the first request.
                let budget = match &*db {
                    Backend::Standard(_) => BATCH,
                    Backend::Retaining(db, _) => BATCH.min(db.grouping_budget()),
                };
                let mut remaining = (budget as usize).saturating_sub(input.as_pair().1.len());
                while let Some(job) = queue.front() {
                    // One failed transaction returns one error to all its
                    // callers. Keep the two RPC kinds in separate FIFO flushes.
                    if job.kind != kind {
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
            drop(queue);
            self.dispatch(&mut db, jobs);
            if let Ok(reply) = answer.try_recv() {
                return reply;
            }
        }
    }

    fn dispatch(&self, db: &mut Backend, jobs: Vec<Job>) {
        let jobs: Vec<_> = jobs
            .into_iter()
            .filter_map(|job| {
                if job.cancel.is_closed() {
                    let _ = job.notify.send(Err(cancelled()));
                    None
                } else {
                    Some(job)
                }
            })
            .collect();
        if !jobs.is_empty() {
            let inputs = jobs.iter().flat_map(|job| &job.items);
            let mut results = self.flush(db, inputs, &jobs).map(Vec::into_iter);
            for job in jobs {
                let reply = match &mut results {
                    Ok(values) => Ok(values.by_ref().take(job.items.len()).collect()),
                    Err(status) => Err(status.clone()),
                };
                let _ = job.notify.send(reply);
            }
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

    async fn stream_write(
        cache: &crate::Cache,
        key: [u8; 32],
        data: Vec<u8>,
    ) -> Result<i64, Status> {
        use crate::wire::google::bytestream::{
            WriteRequest, WriteResponse, byte_stream_server::ByteStream,
        };
        use http_body_util::Full;
        use prost::{Message, bytes::Bytes};
        use tonic::{Request, Streaming, codec::Codec};

        let digest = sha2::digest::Output::<Sha256>::from(key);
        let request = WriteRequest {
            resource_name: format!("uploads/grouped-owner/blobs/{digest:x}/{}", data.len()),
            finish_write: true,
            data,
            ..Default::default()
        };
        let mut frame = vec![0];
        frame.extend((request.encoded_len() as u32).to_be_bytes());
        request.encode(&mut frame).unwrap();
        let decoder = tonic_prost::ProstCodec::<WriteResponse, WriteRequest>::default().decoder();
        let stream = Streaming::new_request(decoder, Full::new(Bytes::from(frame)), None, None);
        Ok(tokio::time::timeout(
            std::time::Duration::from_secs(8),
            cache.write(Request::new(stream)),
        )
        .await
        .expect("stream write deadline")?
        .into_inner()
        .committed_size)
    }

    async fn wait_for_queue(queue: &Queue, count: usize) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while queue.0.lock().unwrap().len() != count {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("upload jobs did not reach the queue");
    }

    #[tokio::test]
    async fn mixed_queue_preserves_fifo_and_groups_streams_after_cancellation() {
        use crate::{Cache, ContentAddressableStorage, api};
        use std::time::Duration;

        let dir = crate::cas_dir::Dir::new();
        let metrics = Arc::new(Uploads::default());
        let mut cache = Cache::new(Store::open(&dir.0, 3, 3, 3).unwrap());
        cache.updates = Arc::new(Queue::observed(metrics.clone()));
        let capacity = cache.transfers.available_permits();
        let worker_capacity = cache.slots.available_permits();
        let deadline = Duration::from_secs(5);
        let (locked, ready) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let store = cache.store.clone();
        let fence = tokio::task::spawn_blocking(move || {
            let _read = store.read().unwrap();
            locked.send(()).unwrap();
            let _ = wait.recv_timeout(Duration::from_secs(15));
        });
        tokio::time::timeout(deadline, ready)
            .await
            .unwrap()
            .unwrap();

        let start_stream = |n| {
            let cache = cache.clone();
            tokio::spawn(async move {
                let (key, data) = item(n);
                stream_write(&cache, key, data).await
            })
        };
        let cancelled = start_stream(4);
        wait_for_queue(&cache.updates, 1).await;
        let accepted_stream = start_stream(1);
        wait_for_queue(&cache.updates, 2).await;
        let adjacent_stream = start_stream(5);
        wait_for_queue(&cache.updates, 3).await;
        let batch_cache = cache.clone();
        let accepted_batch = tokio::spawn(async move {
            let (key, data) = item(2);
            batch_cache
                .batch_update_blobs(tonic::Request::new(api::BatchUpdateBlobsRequest {
                    requests: vec![api::batch_update_blobs_request::Request {
                        digest: Some(api::Digest {
                            hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
                            size_bytes: 1,
                        }),
                        data,
                        ..Default::default()
                    }],
                    digest_function: 1,
                    ..Default::default()
                }))
                .await
        });
        wait_for_queue(&cache.updates, 4).await;
        let refused_stream = start_stream(3);
        wait_for_queue(&cache.updates, 5).await;

        cancelled.abort();
        assert!(cancelled.await.unwrap_err().is_cancelled());
        assert_eq!(cache.transfers.available_permits(), capacity - 4);
        assert_eq!(cache.slots.available_permits(), worker_capacity - 5);
        assert_eq!(metrics.snapshot().flushes, 0);
        release.send(()).unwrap();
        fence.await.unwrap();

        tokio::time::timeout(deadline, async {
            assert_eq!(accepted_stream.await.unwrap().unwrap(), 1);
            assert_eq!(adjacent_stream.await.unwrap().unwrap(), 1);
            let response = accepted_batch.await.unwrap().unwrap().into_inner();
            let [outcome] = response.responses.as_slice() else {
                panic!("expected a single batch result");
            };
            assert_eq!(
                outcome.digest.as_ref().unwrap().hash,
                format!("{:x}", Sha256::digest([2]))
            );
            assert_eq!(outcome.status.as_ref().map_or(0, |s| s.code), 0);
            assert_eq!(
                refused_stream.await.unwrap().unwrap_err().code(),
                Code::ResourceExhausted
            );
            drop(cache.transfers.acquire_many(capacity as u32).await.unwrap());
            drop(
                cache
                    .slots
                    .acquire_many(worker_capacity as u32)
                    .await
                    .unwrap(),
            );
        })
        .await
        .expect("mixed owner flush did not release its jobs");

        let counts = metrics.snapshot();
        assert_eq!(
            (
                counts.direct,
                counts.queued,
                counts.flushes,
                counts.failures
            ),
            (0, 4, 3, 0)
        );
        {
            let store = cache.store.read().unwrap();
            for n in 1..=5 {
                let (key, data) = item(n);
                assert_eq!(
                    store.get(key, 1).unwrap(),
                    matches!(n, 1 | 2 | 5).then_some(data)
                );
            }
        }

        let (key, data) = item(1);
        assert_eq!(stream_write(&cache, key, data).await.unwrap(), 1);
        assert_eq!(metrics.snapshot().direct, 1);
        drop(cache);
        let reopened = Store::open_existing(&dir.0, 3, 3, 3).unwrap();
        for n in 1..=5 {
            let (key, data) = item(n);
            assert_eq!(
                reopened.get(key, 1).unwrap(),
                matches!(n, 1 | 2 | 5).then_some(data)
            );
        }
    }

    #[tokio::test]
    async fn buffered_stream_duplicate_rejects_bad_input_and_corrupt_resident_bytes() {
        use crate::Cache;
        use std::{fs::OpenOptions, io::Write};

        let dir = crate::cas_dir::Dir::new();
        let cache = Cache::new(Store::open(&dir.0, 1, 1, 1).unwrap());
        let (key, data) = item(1);
        assert_eq!(stream_write(&cache, key, data.clone()).await.unwrap(), 1);
        assert_eq!(
            stream_write(&cache, key, vec![9]).await.unwrap_err().code(),
            Code::InvalidArgument
        );
        let mut file = OpenOptions::new()
            .write(true)
            .open(dir.0.join("payload.v1.seg"))
            .unwrap();
        file.write_all(&[9]).unwrap();
        file.sync_data().unwrap();
        assert_eq!(
            stream_write(&cache, key, data).await.unwrap_err().code(),
            Code::DataLoss
        );
    }

    fn enqueue(
        queue: &Queue,
        items: Vec<Item>,
    ) -> (oneshot::Receiver<()>, oneshot::Receiver<Reply>) {
        let (cancel, alive) = oneshot::channel();
        let (notify, answer) = oneshot::channel();
        queue.0.lock().unwrap().push_back(Job {
            kind: Kind::Batch,
            enqueued: queue.1.as_ref().map(|_| Instant::now()),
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
        assert!(q.0.lock().unwrap().is_empty());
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
            while q.0.lock().unwrap().len() != 8 {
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
        let jobs = q.0.lock().unwrap().drain(..).collect();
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
        assert!(q.0.lock().unwrap().is_empty());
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
        assert_eq!(q.0.lock().unwrap().len(), 1);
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
                assert_eq!(q.0.lock().unwrap().len(), 3 - i);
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
mod first_wave;

#[cfg(test)]
mod mixed_failure;

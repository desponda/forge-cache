use crate::{BATCH, Backend, storage_error};
use std::collections::VecDeque;
use std::io;
use std::sync::{Mutex, RwLock};
use tokio::sync::oneshot;
use tonic::Status;

type Item = ([u8; 32], Vec<u8>);
type Reply = Result<Vec<io::Result<()>>, Status>;
struct Job {
    items: Vec<Item>,
    cancel: oneshot::Sender<()>,
    notify: oneshot::Sender<Reply>,
}

#[derive(Default)]
pub(crate) struct Queue(Mutex<VecDeque<Job>>);

fn cancelled() -> Status {
    Status::cancelled("client disconnected")
}
fn unavailable() -> Status {
    Status::internal("store unavailable")
}

fn write(db: &mut Backend, items: &[([u8; 32], &[u8])]) -> Reply {
    let outcomes = db.put_batch(items).map_err(storage_error)?;
    if outcomes.len() != items.len() {
        return Err(Status::internal("incomplete batch result"));
    }
    Ok(outcomes)
}

impl Queue {
    // Cache::run retains one of eight slots for each caller until its reply.
    pub fn submit(
        &self,
        store: &RwLock<Backend>,
        items: Vec<Item>,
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
            let parts: Vec<_> = items
                .iter()
                .map(|(key, data)| (*key, data.as_slice()))
                .collect();
            return write(&mut db, &parts);
        }
        let (notify, mut answer) = oneshot::channel();
        queue.push_back(Job {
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
            let mut jobs = vec![first];
            if let [(_, bytes)] = jobs[0].items.as_slice() {
                let mut remaining = BATCH as usize - bytes.len();
                while let Some(job) = queue.front() {
                    let [(_, data)] = job.items.as_slice() else {
                        break;
                    };
                    if data.len() > remaining {
                        break;
                    }
                    remaining -= data.len();
                    jobs.push(queue.pop_front().unwrap());
                }
            }
            drop(queue);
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
                let parts: Vec<_> = jobs
                    .iter()
                    .flat_map(|job| job.items.iter().map(|(key, data)| (*key, data.as_slice())))
                    .collect();
                let mut results = write(&mut db, &parts).map(Vec::into_iter);
                for job in jobs {
                    let reply = match &mut results {
                        Ok(values) => Ok(values.by_ref().take(job.items.len()).collect()),
                        Err(status) => Err(status.clone()),
                    };
                    let _ = job.notify.send(reply);
                }
            }
            if let Ok(reply) = answer.try_recv() {
                return reply;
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

    fn item(n: u8) -> Item {
        (Sha256::digest([n]).into(), vec![n])
    }

    fn enqueue(
        queue: &Queue,
        items: Vec<Item>,
    ) -> (oneshot::Receiver<()>, oneshot::Receiver<Reply>) {
        let (cancel, alive) = oneshot::channel();
        let (notify, answer) = oneshot::channel();
        queue.0.lock().unwrap().push_back(Job {
            items,
            cancel,
            notify,
        });
        (alive, answer)
    }

    #[test]
    fn cancelled_head_and_item_errors_preserve_order_and_quota() {
        let dir = crate::cas_dir::Dir::new();
        let db = RwLock::new(Backend::from(Store::open(&dir.0, 1, 1, 1).unwrap()));
        let q = Queue::default();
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
            q.submit(&db, vec![item(4)], cancel).unwrap()[0]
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
        let q = Queue::default();
        let (_a, mut a) = enqueue(&q, vec![item(1)]);
        let (_b, mut b) = enqueue(&q, vec![item(0)]);
        assert_eq!(q.wait(&db, &mut a).unwrap_err().code(), Code::DataLoss);
        assert_eq!(q.wait(&db, &mut b).unwrap_err().code(), Code::DataLoss);
        assert!(!db.read().unwrap().contains(item(1).0, 1).unwrap());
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
            q.submit(&db, vec![item(2)], cancel).unwrap_err().code(),
            Code::Internal
        );
        assert!(q.0.lock().unwrap().is_empty());
    }

    #[test]
    fn concurrent_callers_drain_without_an_external_wakeup() {
        let dir = crate::cas_dir::Dir::new();
        let db = RwLock::new(Backend::from(Store::open(&dir.0, 8, 8, 8).unwrap()));
        let q = Queue::default();
        std::thread::scope(|scope| {
            let fence = db.read().unwrap();
            for n in 0..8 {
                let (db, q) = (&db, &q);
                scope.spawn(move || {
                    let (cancel, _guard) = oneshot::channel();
                    assert!(q.submit(db, vec![item(n)], cancel).unwrap()[0].is_ok());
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
            drop(fence);
        });
        for n in 0..8 {
            assert_eq!(db.read().unwrap().get(item(n).0, 1).unwrap(), Some(vec![n]));
        }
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
}

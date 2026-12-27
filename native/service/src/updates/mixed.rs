use super::{BATCH, Job, Kind, Queue, check_reply, storage_error};
use crate::Store;
use std::{collections::VecDeque, time::Instant};

pub(super) fn prefix_len(queue: &VecDeque<Job>) -> Option<usize> {
    let first = queue.front()?.kind;
    let mut remaining = BATCH as usize;
    let mut count = 0;
    let mut mixed = false;
    for job in queue.iter().take(4) {
        let [input] = job.items.as_slice() else { break };
        let bytes = input.as_pair().1.len();
        if !matches!(job.kind, Kind::SingletonBatch | Kind::Stream)
            || job.cancel.is_closed()
            || bytes == 0
            || bytes > remaining
        {
            break;
        }
        remaining -= bytes;
        count += 1;
        mixed |= job.kind != first;
    }
    mixed.then_some(count)
}

impl Queue {
    // Only a read-only preflight decline may return jobs to the FIFO.
    pub(super) fn try_mixed(&self, store: &mut Store, jobs: Vec<Job>) -> Option<Vec<Job>> {
        if jobs.iter().any(|job| job.cancel.is_closed()) {
            return Some(jobs);
        }
        let inputs: Vec<_> = jobs.iter().map(|job| &job.items[0]).collect();
        let observed = self
            .metrics
            .as_ref()
            .map(|metrics| (metrics, Instant::now()));
        let result = match store.try_group_mixed_fresh(&inputs) {
            Ok(None) => return Some(jobs),
            Ok(Some(values)) => check_reply(Ok(values), jobs.len()),
            Err(error) => Err(storage_error(error)),
        };
        if let Some((metrics, start)) = observed {
            Self::record_flush(metrics, &jobs, start, &result);
        }
        Self::deliver(jobs, result);
        None
    }
}

#[cfg(test)]
mod tests {
    use super::super::Reply;
    use super::{Job, Kind, Queue, prefix_len};
    use crate::{Backend, Store, cas_dir::Dir, metrics::Uploads};
    use forge_service::store::BatchInput;
    use sha2::{Digest, Sha256};
    use std::{sync::Arc, time::Instant};
    use tokio::sync::oneshot;

    fn push(
        queue: &Queue,
        kind: Kind,
        data: &[u8],
    ) -> (oneshot::Receiver<()>, oneshot::Receiver<Reply>) {
        let (cancel, alive) = oneshot::channel();
        let (notify, answer) = oneshot::channel();
        let mut input = BatchInput::new(Sha256::digest(data).into(), data.to_vec());
        input.prevalidate();
        queue.pending.lock().unwrap().jobs.push_back(Job {
            kind,
            enqueued: Some(Instant::now()),
            items: vec![input],
            cancel,
            notify,
        });
        (alive, answer)
    }

    #[test]
    fn mixed_turn_publishes_four_callers_and_reopens_exact_bytes() {
        let dir = Dir::new();
        let mut db = Backend::from(Store::open(&dir.0, 4096, 8, 8).unwrap());
        let metrics = Arc::new(Uploads::default());
        let queue = Queue::observed(metrics.clone());
        let data: [&[u8]; 4] = [b"stream zero", b"batch one", b"stream two", b"batch three"];
        let kinds = [
            Kind::Stream,
            Kind::SingletonBatch,
            Kind::Stream,
            Kind::SingletonBatch,
        ];
        let mut queued = std::array::from_fn::<_, 4, _>(|i| push(&queue, kinds[i], data[i]));

        queue.dispatch_waiting(&mut db).unwrap();
        for (_, answer) in &mut queued {
            let outcomes = answer.try_recv().unwrap().unwrap();
            assert_eq!(outcomes.len(), 1);
            assert!(outcomes[0].is_ok());
        }
        assert!(queue.pending.lock().unwrap().jobs.is_empty());
        let counts = metrics.snapshot();
        assert_eq!((counts.queued, counts.flushes, counts.failures), (2, 1, 0));
        assert_eq!((counts.mixed_streams, counts.mixed_flushes), (2, 1));

        drop(db);
        let reopened = Store::open_existing(&dir.0, 4096, 8, 8).unwrap();
        for bytes in data {
            assert_eq!(
                reopened
                    .get(Sha256::digest(bytes).into(), bytes.len() as u64)
                    .unwrap()
                    .as_deref(),
                Some(bytes)
            );
        }
        assert_eq!(
            std::fs::read(dir.0.join("payload.v1.seg")).unwrap(),
            data.concat()
        );
    }

    #[test]
    fn disallowed_overlap_returns_to_the_original_fifo_turn() {
        let dir = Dir::new();
        let mut db = Backend::from(Store::open(&dir.0, 4096, 8, 8).unwrap());
        let queue = Queue::default();
        let first = b"same content";
        let (_first, mut stream) = push(&queue, Kind::Stream, first);
        let (_second, mut duplicate) = push(&queue, Kind::SingletonBatch, first);
        let (_third, mut fresh) = push(&queue, Kind::Stream, b"fresh suffix");

        queue.dispatch_waiting(&mut db).unwrap();
        assert!(stream.try_recv().unwrap().unwrap()[0].is_ok());
        assert!(matches!(
            duplicate.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            fresh.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));

        queue.dispatch_waiting(&mut db).unwrap();
        assert!(duplicate.try_recv().unwrap().unwrap()[0].is_ok());
        assert!(matches!(
            fresh.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        queue.dispatch_waiting(&mut db).unwrap();
        assert!(fresh.try_recv().unwrap().unwrap()[0].is_ok());
        assert_eq!(
            std::fs::read(dir.0.join("payload.v1.seg"))
                .unwrap()
                .as_slice(),
            b"same contentfresh suffix"
        );
    }

    #[test]
    fn batch_calls_still_share_the_homogeneous_turn() {
        let dir = Dir::new();
        let mut db = Backend::from(Store::open(&dir.0, 4096, 8, 8).unwrap());
        let metrics = Arc::new(Uploads::default());
        let queue = Queue::observed(metrics.clone());
        let (_first, mut batch) = push(&queue, Kind::Batch, b"ordinary batch");
        let (_second, mut singleton) = push(&queue, Kind::SingletonBatch, b"singleton batch");

        queue.dispatch_waiting(&mut db).unwrap();
        assert!(batch.try_recv().unwrap().unwrap()[0].is_ok());
        assert!(singleton.try_recv().unwrap().unwrap()[0].is_ok());
        let counts = metrics.snapshot();
        assert_eq!((counts.queued, counts.flushes), (2, 1));
    }

    #[test]
    fn mixed_prefix_stops_at_an_ineligible_caller() {
        for barrier in [Kind::Batch, Kind::StreamFallback, Kind::SingletonBatch] {
            let queue = Queue::default();
            let _first = push(&queue, Kind::Stream, b"first");
            let (barrier_lifetime, _answer) = push(&queue, barrier, b"barrier");
            let _last = push(&queue, Kind::SingletonBatch, b"last");
            let _alive = if barrier == Kind::SingletonBatch {
                drop(barrier_lifetime);
                None
            } else {
                Some(barrier_lifetime)
            };

            let state = queue.pending.lock().unwrap();
            assert_eq!(prefix_len(&state.jobs), None);
            assert_eq!(state.jobs.len(), 3);
        }
    }
}

//! A destination failure can only fall back to the source if it rules out
//! publication first. Even a handler already holding a retired route must
//! honor the original decision.
use super::Cluster;
use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU8, AtomicUsize, Ordering},
    },
};
use tokio::{
    sync::Notify,
    time::{Instant, timeout_at},
};
use tonic::{Code, Status};

const COPYING: u8 = 0;
const CANCELLED: u8 = 1;
const PUBLISHING: u8 = 2;

#[derive(Default)]
struct Decision {
    state: AtomicU8,
    wake: Notify,
}

impl Decision {
    fn cancel(&self) -> bool {
        match self
            .state
            .compare_exchange(COPYING, CANCELLED, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => {
                // A single coordinator listens. Keep a permit if it has not
                // entered the select yet.
                self.wake.notify_one();
                true
            }
            Err(state) => state == CANCELLED,
        }
    }

    fn publish(&self) -> bool {
        self.state
            .compare_exchange(COPYING, PUBLISHING, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
}

pub(in crate::frontend::cluster) struct Bridge {
    target: Cluster,
    decision: Decision,
    pub(super) writers: Writers,
}

/// A hint for scheduling the single walker. Never gate a write, the copy
/// decision or publication on this count. An RPC owns this guard until its
/// handler returns, including timeout, cancellation and rollback.
#[derive(Default)]
pub(super) struct Writers(AtomicUsize);

pub(super) struct Writer<'a>(&'a AtomicUsize);

impl Writers {
    pub(super) fn begin(&self) -> Writer<'_> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Writer(&self.0)
    }

    pub(super) fn busy(&self) -> bool {
        self.0.load(Ordering::Relaxed) != 0
    }
}

impl Drop for Writer<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Bridge {
    pub(in crate::frontend::cluster) fn new(mut target: Cluster) -> Arc<Self> {
        // Only the committed layout may accrue repair debt.
        target.tolerate_one = false;
        Arc::new(Self {
            target,
            decision: Decision::default(),
            writers: Writers::default(),
        })
    }

    pub(super) async fn cancelled(&self) {
        self.decision.wake.notified().await;
    }

    pub(super) fn publish(&self) -> bool {
        self.decision.publish()
    }
}

impl Cluster {
    pub(super) fn foreground_writer(&self) -> Option<Writer<'_>> {
        self.staging.as_ref().map(|bridge| bridge.writers.begin())
    }

    pub(in crate::frontend::cluster) fn destination(&self) -> Option<&Self> {
        self.staging.as_ref().map(|bridge| &bridge.target)
    }

    pub(in crate::frontend::cluster) fn cancel_expansion(&self) -> bool {
        self.tolerate_one
            && self
                .staging
                .as_ref()
                .is_some_and(|bridge| bridge.decision.cancel())
    }

    // A silent destination must leave time for the source. The outer RPC
    // retains its usual deadline, including time spent waiting for capacity.
    pub(in crate::frontend::cluster) fn destination_deadline(&self, until: Instant) -> Instant {
        if self.tolerate_one {
            until - super::super::stream::PEER_TIMEOUT / 2
        } else {
            until
        }
    }

    pub(in crate::frontend::cluster) async fn stage_write<T>(
        &self,
        until: Instant,
        call: impl Future<Output = Result<T, Status>>,
    ) -> Result<Option<T>, Status> {
        let result = if self.tolerate_one {
            timeout_at(self.destination_deadline(until), call)
                .await
                .unwrap_or_else(|_| Err(Status::deadline_exceeded("live destination timed out")))
        } else {
            call.await
        };
        self.resolve_destination(result)
    }

    pub(in crate::frontend::cluster) fn resolve_destination<T>(
        &self,
        result: Result<T, Status>,
    ) -> Result<Option<T>, Status> {
        match result {
            Ok(value) => Ok(Some(value)),
            Err(error)
                if (super::super::availability::transient(&error)
                    || error.code() == Code::ResourceExhausted)
                    && self.cancel_expansion() =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn write_pressure_ends_when_the_last_caller_is_cancelled() {
        let writers = Writers::default();
        assert!(!writers.busy());
        let active = writers.begin();
        let mut pending = Box::pin(async {
            let _guard = writers.begin();
            std::future::pending::<()>().await;
        });
        tokio::select! {
            biased;
            _ = &mut pending => unreachable!(),
            _ = std::future::ready(()) => {}
        }
        drop(active);
        assert!(writers.busy());
        drop(pending);
        assert!(!writers.busy());
    }

    #[tokio::test]
    async fn notification_survives_early_rollback_and_the_decision_is_final() {
        let aborted = Decision::default();
        assert!(aborted.cancel());
        assert!(aborted.cancel());
        assert!(!aborted.publish());
        tokio::time::timeout(Duration::from_secs(1), aborted.wake.notified())
            .await
            .unwrap();
        let committed = Decision::default();
        assert!(committed.publish());
        assert!(!committed.cancel());
        assert!(!committed.publish());
    }

    #[test]
    fn rollback_and_publication_are_mutually_exclusive() {
        use std::{sync::Barrier, thread};
        for _ in 0..32 {
            let decision = Decision::default();
            let ready = Barrier::new(2);
            thread::scope(|s| {
                let writer = s.spawn(|| {
                    ready.wait();
                    decision.cancel()
                });
                ready.wait();
                let published = decision.publish();
                let original_only = writer.join().unwrap();
                assert_ne!(published, original_only);
                assert_eq!(decision.cancel(), original_only);
            });
        }
    }
}

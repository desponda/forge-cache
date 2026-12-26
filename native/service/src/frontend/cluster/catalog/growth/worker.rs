//! Exactly one copy command may claim a prepared placement. The worker
//! record is overwritten in place. Its etcd revision fences every subsequent
//! page and cutover. Taking over a stopped process requires its exact revision.
use super::{Catalog, Epoch, Result};
use crate::frontend::cluster::catalog::{
    CONFIG, record,
    wire::{Compare, Entry, Op, Txn},
};

const WORKER: &[u8] = b"/forge/v1/worker";

fn config_guard(epoch: &Epoch) -> Vec<Compare> {
    vec![
        Compare::value(CONFIG, &epoch.bytes),
        Compare::revision(CONFIG, epoch.revision),
    ]
}

#[derive(Clone, Copy)]
pub(in crate::frontend::cluster::catalog) struct Worker(
    pub(in crate::frontend::cluster::catalog) i64,
);

impl Worker {
    pub(in crate::frontend::cluster::catalog) fn guard(self) -> Compare {
        Compare::revision(WORKER, self.0)
    }
}

impl Catalog {
    async fn worker_record(&self, epoch: &Epoch) -> Result<Option<Entry>> {
        let request = Txn {
            failure: Vec::new(),
            conditions: config_guard(epoch),
            ops: vec![Op::get(WORKER)],
        };
        let row = self
            .client
            .transact(request)
            .await?
            .ok_or("placement changed while reading worker")?
            .pop()
            .flatten();
        if let Some(v) = &row {
            let payload = record::open(WORKER, &v.value)?;
            if payload.len() != 48 || payload[..32] != self.fingerprint || v.created <= epoch.origin
            {
                return Err("invalid migration worker record".into());
            }
            let placement = i64::from_be_bytes(payload[32..40].try_into()?);
            let previous = i64::from_be_bytes(payload[40..48].try_into()?);
            if placement <= epoch.origin
                || placement > epoch.revision
                || previous < 0
                || previous >= v.revision
                || (v.revision > epoch.revision) != (placement == epoch.revision)
            {
                return Err("invalid worker placement boundary".into());
            }
        }
        Ok(row)
    }

    pub(in crate::frontend::cluster::catalog) async fn worker_revision(
        &self,
        epoch: &Epoch,
    ) -> Result<Option<i64>> {
        Ok(self
            .worker_record(epoch)
            .await?
            .map(|v| v.revision)
            .filter(|&r| r > epoch.revision))
    }

    pub(in crate::frontend::cluster::catalog) async fn claim(
        &self,
        epoch: &Epoch,
        takeover: Option<i64>,
    ) -> Result<Worker> {
        if epoch.routes.next.is_none() && epoch.routes.rebuilding().is_none() {
            return Err("no prepared placement".into());
        }
        let previous = self.worker_record(epoch).await?.map(|v| v.revision);
        if previous.filter(|&r| r > epoch.revision) != takeover {
            return Err("worker claim differs, use quorum-status and resume only after stopping the previous worker".into());
        }
        let mut conditions = config_guard(epoch);
        conditions.push(match previous {
            Some(r) => Compare::revision(WORKER, r),
            None => Compare::missing(WORKER),
        });
        let mut payload = self.fingerprint.to_vec();
        payload.extend(epoch.revision.to_be_bytes());
        payload.extend(previous.unwrap_or_default().to_be_bytes());
        let bytes = record::seal(WORKER, &payload);
        self.client
            .transact(Txn {
                failure: Vec::new(),
                conditions,
                ops: vec![Op::put(WORKER.to_vec(), bytes.clone())],
            })
            .await?
            .ok_or("placement or worker changed before claim")?;
        // The previous modification revision makes each claim unique.
        // Losing a claim response never licenses another write.
        let claimed = self
            .worker_record(epoch)
            .await?
            .filter(|row| row.value == bytes)
            .ok_or("worker claim lost before migration")?;
        Ok(Worker(claimed.revision))
    }
}

/// Stop an old page from feeding a long chain of writes after cancellation.
/// Page acquisition and activation always have their own atomic fences.
/// This additional check caps speculative work between them. An individual
/// object may exceed the byte window, but cannot share its window.
#[derive(Debug)]
pub(in crate::frontend::cluster::catalog) struct CopyWindow {
    checked: tokio::time::Instant,
    bytes: u64,
}

impl CopyWindow {
    pub(in crate::frontend::cluster::catalog) fn new(checked: tokio::time::Instant) -> Self {
        Self { checked, bytes: 0 }
    }

    fn needs_read(&self, now: tokio::time::Instant, size: u64) -> bool {
        now.duration_since(self.checked) >= std::time::Duration::from_millis(250)
            || (self.bytes != 0 && self.bytes.saturating_add(size) > 8 << 20)
    }

    pub(in crate::frontend::cluster::catalog) async fn admit(
        &mut self,
        catalog: &Catalog,
        epoch: &Epoch,
        worker: Worker,
        size: u64,
    ) -> Result<()> {
        let now = tokio::time::Instant::now();
        if self.needs_read(now, size) {
            if catalog.worker_revision(epoch).await? != Some(worker.0) {
                return Err("worker claim changed during copy".into());
            }
            *self = Self::new(now);
        }
        self.bytes += size;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::CopyWindow;
    use std::time::Duration;
    use tokio::time::Instant;

    #[test]
    fn checks_after_pacing_and_before_another_large_copy() {
        let at = Instant::now();
        let mut window = CopyWindow::new(at);
        assert!(!window.needs_read(at, 16 << 20));
        assert!(!window.needs_read(at + Duration::from_millis(249), 1));
        assert!(window.needs_read(at + Duration::from_millis(250), 1));
        window.bytes = 1 << 20;
        assert!(!window.needs_read(at, 7 << 20));
        assert!(window.needs_read(at, (7 << 20) + 1));
        window.bytes = 16 << 20;
        assert!(window.needs_read(at, 1));
    }
}

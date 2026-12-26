//! Exactly one copy command may claim a prepared placement. The worker
//! record is overwritten in place. Its etcd revision fences every subsequent
//! page and cutover. Taking over a stopped process requires its exact revision.
use super::{Catalog, CopyGoal, Coverage, Epoch, Key, Result, damaged, rebuild_large};
use crate::frontend::cluster::catalog::{
    CONFIG, record,
    wire::{Compare, Entry, Op, Txn},
};
use crate::{
    frontend::cluster::{Cluster, live, members::check_large_pin, repair},
    incoming::{large_member_pin, member_header},
};
use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT};
use hyper::header::HeaderValue;
use tonic::Status;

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
    // Identical successor CONFIG bytes do not distinguish two claims for
    // the same prepare. Read the worker under the committed CONFIG fence.
    pub(super) async fn confirm_cutover_worker(
        &self,
        committed: &Epoch,
        worker: Worker,
    ) -> Result<bool> {
        let mut conditions = config_guard(committed);
        conditions.push(worker.guard());
        let reply = self
            .client
            .transact(Txn {
                failure: Vec::new(),
                conditions,
                ops: vec![Op::get(WORKER)],
            })
            .await?;
        Ok(reply
            .is_some_and(|rows| matches!(rows.as_slice(), [Some(row)] if row.revision == worker.0)))
    }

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

impl Coverage {
    pub(super) fn observe_catalog(
        &mut self,
        row: &Entry,
        catalog: &Catalog,
    ) -> std::result::Result<Option<(Key, u64)>, Status> {
        self.observe_profile(row, catalog.large())
    }

    pub(super) fn observe_profile(
        &mut self,
        row: &Entry,
        large: bool,
    ) -> std::result::Result<Option<(Key, u64)>, Status> {
        if row.created <= self.origin
            || row.created != row.revision
            || row.version != 1
            || row.lease != 0
            || self.scanned >= record::MAX_BLOBS
            || self.last.as_ref().is_some_and(|prior| *prior >= row.key)
            || record::open(&row.key, &row.value)? != self.fingerprint
        {
            return Err(damaged());
        }
        let key = row
            .key
            .strip_prefix(record::OBJECT_PREFIX)
            .ok_or_else(damaged)?;
        let (hash, suffix) = key.split_first_chunk::<32>().ok_or_else(damaged)?;
        let size = u64::from_be_bytes(suffix.try_into().map_err(|_| damaged())?);
        let limit = if large {
            LARGE_OBJECT_LIMIT
        } else {
            OBJECT_LIMIT
        };
        if size == 0 || size > limit as u64 {
            return Err(damaged());
        }
        self.scanned += 1;
        self.last = Some(row.key.clone());
        // Later publications still need valid keys and seals. Their strict
        // pending-write proof already accounts for target copies.
        if row.created > self.barrier {
            return Ok(None);
        }
        self.original += 1;
        if self.original > self.expected {
            return Err(damaged());
        }
        Ok(Some((*hash, size)))
    }
}

fn matches_large_pins<'a>(
    observed: impl Iterator<Item = Option<&'a HeaderValue>>,
    expected: &[Key],
) -> bool {
    observed.map(|pin| pin.cloned()).eq(expected
        .iter()
        .map(|id| Some(large_member_pin(&member_header(id)))))
}

fn pinned_large_view(catalog: &Catalog, view: &Cluster, expected: &[Key]) -> bool {
    view.catalog()
        .is_some_and(|owner| std::ptr::eq(owner, catalog))
        && view.spool.is_some()
        && !view.local_verify
        && !view.early_fallback
        && matches_large_pins(
            view.shards
                .iter()
                .flatten()
                .map(|peer| peer.replica.as_ref()),
            expected,
        )
}

/// Check the streaming views against the authenticated epoch before scanning.
pub(super) fn validate_scan_profile(
    catalog: &Catalog,
    epoch: &Epoch,
    current: &Cluster,
    goal: &CopyGoal<'_>,
) -> Result<()> {
    if !catalog.large() {
        return Ok(());
    }
    let base = &epoch.routes.current;
    if !base.large || !pinned_large_view(catalog, current, &base.ids) {
        return Err("large catalog copying requires pinned streaming views and scratch".into());
    }
    match (goal, &epoch.routes.next) {
        (CopyGoal::Append(target), Some(next))
            if next.large
                && target.shards.len() == current.shards.len() + 1
                && next.ids.starts_with(&base.ids)
                && !current.tolerate_one
                && !target.tolerate_one
                && pinned_large_view(catalog, target, &next.ids) =>
        {
            Ok(())
        }
        (CopyGoal::Rebuild(slot), None)
            if epoch.routes.rebuilding() == Some(*slot)
                && *slot < base.ids.len()
                && current.tolerate_one
                && current.destination().is_none() =>
        {
            Ok(())
        }
        _ => Err("large catalog copying does not match the prepared append or rebuild".into()),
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

    fn needs_read(&self, now: tokio::time::Instant, size: u64, large: bool) -> bool {
        (large && size > OBJECT_LIMIT as u64)
            || now.duration_since(self.checked) >= std::time::Duration::from_millis(250)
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
        if self.needs_read(now, size, catalog.large()) {
            if catalog.worker_revision(epoch).await? != Some(worker.0) {
                return Err("worker claim changed during copy".into());
            }
            *self = Self::new(now);
        }
        self.bytes += size;
        Ok(())
    }

    /// Called after the pacer releases the object. A spooled receipt always
    /// rechecks the exact worker claim, even if it is first on a fresh page.
    pub(super) async fn copy_receipt(
        &mut self,
        catalog: &Catalog,
        epoch: &Epoch,
        worker: Worker,
        current: &Cluster,
        goal: &CopyGoal<'_>,
        (key, size): (Key, u64),
    ) -> Result<()> {
        // Large recovery checks the exact claim after transfer admission
        // and capabilities, so it does not need the window's earlier check.
        if !catalog.large() || matches!(goal, CopyGoal::Append(_)) {
            self.admit(catalog, epoch, worker, size).await?;
        }
        match goal {
            CopyGoal::Append(target) => live::stage_output(current, target, key, size).await?,
            CopyGoal::Rebuild(slot) if catalog.large() => {
                let peers = &current.shards[*slot / 3];
                let spool = current
                    .spool
                    .as_ref()
                    .ok_or("missing large rebuild scratch")?;
                let permit = current.stream_permit().await?;
                tokio::try_join!(
                    check_large_pin(&peers[0]),
                    check_large_pin(&peers[1]),
                    check_large_pin(&peers[2]),
                )?;
                // The pacer, admission and capability reads may all yield
                // to a takeover. Check both worker and CONFIG before copying.
                if catalog.worker_revision(epoch).await? != Some(worker.0) {
                    return Err("worker claim changed during large rebuild".into());
                }
                rebuild_large::copy(peers, *slot % 3, key, size, permit, spool).await?;
            }
            CopyGoal::Rebuild(slot) => {
                // Start with a survivor. Check every replica before writing,
                // then verify each restored copy, as in the standard worker.
                repair::copy_verified(
                    &current.shards[*slot / 3],
                    key,
                    size,
                    current.stream_permit().await?,
                    current.local_verify,
                    (*slot + 1) % 3,
                )
                .await
                .map_err(|failure| failure.status)?;
            }
        }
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
        assert!(!window.needs_read(at, 16 << 20, false));
        assert!(!window.needs_read(at + Duration::from_millis(249), 1, false));
        assert!(window.needs_read(at + Duration::from_millis(250), 1, false));
        window.bytes = 1 << 20;
        assert!(!window.needs_read(at, 7 << 20, false));
        assert!(window.needs_read(at, (7 << 20) + 1, false));
        window.bytes = 16 << 20;
        assert!(window.needs_read(at, 1, false));
    }
}

#[cfg(test)]
#[path = "worker/large_tests.rs"]
mod large_tests;

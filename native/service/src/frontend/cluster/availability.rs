//! An immutable write may tolerate one unavailable transport only after
//! both other members acknowledge and local repair work is durable.
use super::{Cluster, repair};
use crate::{Backend, storage_error};

use tonic::{Code, Status};

mod worker;

type Item = ([u8; 32], u64);

pub(super) fn transient(error: &Status) -> bool {
    matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded)
        && error.message() != "wrong storage member"
}

// A transient failure skips its group for this page. A separate group timer
// keeps the retry spacing across page boundaries.
// Rotate the first candidate on every sweep so a persistently failing
// digest cannot suppress a later digest on a stable page indefinitely.
fn order_page(
    page: &mut [Item],
    sweep: usize,
    now: tokio::time::Instant,
    deadline: impl Fn(&[u8; 32]) -> tokio::time::Instant,
) -> [u8; 32] {
    let after = page.last().expect("nonempty repair page").0;
    page.rotate_left(sweep % page.len());
    // Stable ordering preserves the rotating first candidate within each group.
    // Visit every group even when all deadlines are still in the future.
    page.sort_by_key(|(key, _)| deadline(key).max(now));
    after
}

impl Cluster {
    // An omitted call consumes the same allowance as a failed call.
    // Always contact the other two, even if their hints are also set.
    pub(super) async fn mirror<T>(
        &self,
        group: usize,
        member: usize,
        skipped: &mut bool,
        call: impl Future<Output = Result<T, Status>>,
    ) -> Result<Option<T>, Status> {
        if self.tolerate_one && !*skipped && self.rotation.cooling(group, member) {
            if let Some(metrics) = self.mirror_metrics(group) {
                metrics.peers[member].skipped_calls.add(1);
            }
            *skipped = true;
            return Ok(None);
        }
        match call.await {
            Ok(reply) => Ok(Some(reply)),
            Err(error) => {
                self.observe_failure(group, member, &error);
                if self.tolerate_one && !*skipped && transient(&error) {
                    *skipped = true;
                    Ok(None)
                } else {
                    Err(error)
                }
            }
        }
    }

    pub(super) fn observe_failure(&self, group: usize, member: usize, error: &Status) {
        match error.code() {
            Code::DeadlineExceeded => {
                self.rotation.timed_out(group, member);
                if let Some(metrics) = self.mirror_metrics(group) {
                    metrics.peers[member].deadline_failures.add(1);
                }
            }
            Code::Unavailable => self.rotation.unavailable(group, member),
            _ => {}
        }
    }

    pub(super) async fn repair_pending(&self, key: [u8; 32], size: u64) -> Result<bool, Status> {
        if let Some(endpoint) = &self.debt {
            return endpoint
                .send(super::debt_wire::Request::Pending((key, size)))
                .await;
        }
        Ok(self
            .local_actions()?
            .run(move |store| {
                store
                    .read()
                    .map_err(|_| Status::internal("action store unavailable"))?
                    .repair_pending(key, size)
                    .map_err(crate::storage_error)
            })
            .await?
            .into_inner())
    }

    pub(super) async fn record(&self, items: Vec<Item>) -> Result<(), Status> {
        if items.len() > crate::ITEMS {
            return Err(Status::resource_exhausted("too many degraded dependencies"));
        }
        if items.is_empty() {
            return Ok(());
        }
        if let Some(endpoint) = &self.debt {
            endpoint
                .send(super::debt_wire::Request::Record(items))
                .await?;
            return Ok(());
        }
        self.local_actions()?
            .run(move |store| {
                let mut db = store
                    .write()
                    .map_err(|_| Status::internal("action store unavailable"))?;
                let Backend::Standard(db) = &mut *db else {
                    return Err(Status::internal("unexpected retaining authority"));
                };
                db.queue_repairs(&items).map_err(storage_error)
            })
            .await?;
        Ok(())
    }

    async fn page(&self, after: Option<[u8; 32]>) -> Result<Vec<Item>, Status> {
        Ok(self
            .local_actions()?
            .run(move |store| {
                store
                    .read()
                    .map_err(|_| Status::internal("action store unavailable"))?
                    .pending_repairs(after)
                    .map_err(storage_error)
            })
            .await?
            .into_inner())
    }

    async fn retire_page(&self, items: Vec<Item>) -> Result<(), Status> {
        // The same non-retaining, identity-pinned owners remain assigned
        // throughout our action-store lock. A concurrent put of this digest
        // cannot invalidate the three verified immutable copies. A stalled
        // page can retire verified subsets in separate immediate transactions.
        self.local_actions()?
            .run(move |store| {
                let mut db = store
                    .write()
                    .map_err(|_| Status::internal("action store unavailable"))?;
                let Backend::Standard(db) = &mut *db else {
                    return Err(Status::internal("unexpected retaining authority"));
                };
                db.complete_repairs(&items).map_err(storage_error)
            })
            .await?;
        Ok(())
    }

    pub(super) async fn recover(&self) {
        worker::run(self).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn ready_groups_go_first_without_skipping_cooling_groups_or_changing_the_cursor() {
        let now = tokio::time::Instant::now();
        let deadlines = [
            now + Duration::from_millis(100),
            now,
            now + Duration::from_millis(40),
            now,
        ];
        let mut page: Vec<Item> = (0..8).map(|i| ([i; 32], i as u64)).collect();
        let after = order_page(&mut page, 2, now, |key| deadlines[key[0] as usize % 4]);
        assert_eq!(after, [7; 32]);
        assert_eq!(
            page.iter().map(|item| item.1).collect::<Vec<_>>(),
            [3, 5, 7, 1, 2, 6, 4, 0]
        );
    }

    #[test]
    fn each_candidate_leads_once_without_changing_the_scan_boundary() {
        for len in 1..=16 {
            let ordered: Vec<Item> = (0..len).map(|i| ([i as u8; 32], i as u64)).collect();
            for sweep in 0..len * 2 {
                let mut page = ordered.clone();
                let now = tokio::time::Instant::now();
                assert_eq!(
                    order_page(&mut page, sweep, now, |_| now),
                    ordered[len - 1].0
                );
                assert_eq!(page[0], ordered[sweep % len]);
                page.sort_unstable();
                assert_eq!(page, ordered);
            }
        }
    }
}

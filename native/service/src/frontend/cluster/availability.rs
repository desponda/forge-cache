//! An immutable write may tolerate one unavailable transport only after
//! both other members acknowledge and local repair work is durable.
use super::{Cluster, repair};
use crate::{Backend, storage_error};
use std::time::{Duration, Instant};
use tonic::{Code, Status};

type Item = ([u8; 32], u64);

pub(super) fn transient(error: &Status) -> bool {
    matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded)
        && error.message() != "wrong storage member"
}

// A failed connect can consume seconds and still surface as Unavailable.
// Allow fast refusals to recover on the next call. Never turn a member
// mismatch or an application error into an excuse to omit a future write.
fn slow_unavailable(error: &Status, elapsed: Duration) -> bool {
    elapsed >= Duration::from_secs(1) && error.code() == Code::Unavailable && transient(error)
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
        match self.observe_mirror(group, member, call).await {
            Ok(reply) => Ok(Some(reply)),
            Err(error) => {
                if self.tolerate_one && !*skipped && transient(&error) {
                    *skipped = true;
                    Ok(None)
                } else {
                    Err(error)
                }
            }
        }
    }

    pub(super) async fn observe_mirror<T>(
        &self,
        group: usize,
        member: usize,
        call: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        let started = self.tolerate_one.then(Instant::now);
        let result = call.await;
        if let Err(error) = &result {
            if started.is_some_and(|t| slow_unavailable(error, t.elapsed())) {
                self.rotation.cool_down(group, member);
            } else {
                self.observe_failure(group, member, error);
            }
        }
        result
    }

    pub(super) fn observe_failure(&self, group: usize, member: usize, error: &Status) {
        match error.code() {
            Code::DeadlineExceeded => {
                self.rotation.cool_down(group, member);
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
        // cannot invalidate the three verified immutable copies.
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
        let mut cursor = None;
        let mut warned = false;
        let mut last_warning = None;
        let mut finished = 0u64;
        let mut sweep = 0usize;
        let mut retry_at = [tokio::time::Instant::now(); super::placement::MAX_GROUPS];
        loop {
            let mut page = match self.page(cursor).await {
                Ok(page) if !page.is_empty() => page,
                result => {
                    if let Err(error) = result {
                        if !warned {
                            eprintln!("repair backlog unavailable ({:?})", error.code());
                        }
                        warned = true;
                    } else {
                        warned = false;
                        if cursor.is_none() && finished != 0 {
                            eprintln!(
                                "repair backlog drained after {finished} verified completions"
                            );
                            finished = 0;
                        }
                    }
                    if cursor.is_some() {
                        sweep = sweep.wrapping_add(1);
                    }
                    cursor = None;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            };
            cursor = Some(order_page(
                &mut page,
                sweep,
                tokio::time::Instant::now(),
                |key| retry_at[self.shard(key)],
            ));
            let mut completed = Vec::with_capacity(page.len());
            let mut counts = [0u64; super::placement::MAX_GROUPS];
            let mut deferred = [false; super::placement::MAX_GROUPS];
            for (key, size) in page {
                let group = self.shard(&key);
                if deferred[group] {
                    continue;
                }
                // One job at a time. Leave foreground transfer headroom
                // and rotate past a blocked digest instead of busy retrying.
                if retry_at[group] > tokio::time::Instant::now() {
                    tokio::time::sleep_until(retry_at[group]).await;
                }
                tokio::time::sleep(Duration::from_millis(10 + size.div_ceil(32768))).await;
                let Some(permit) = repair::background_permit(&self.transport().transfers) else {
                    if let Some(metrics) = self.mirror_metrics(group) {
                        metrics.repair_transfer_deferrals.add(1);
                    }
                    continue;
                };
                match repair::copy_verified(
                    &self.shards[group],
                    key,
                    size,
                    permit,
                    self.local_verify,
                )
                .await
                {
                    Ok(_) => {
                        completed.push((key, size));
                        counts[group] += 1;
                    }
                    Err(error) => {
                        if let Some(metrics) = self.mirror_metrics(group) {
                            metrics.repair_failures.add(1);
                        }
                        let now = tokio::time::Instant::now();
                        if last_warning
                            .is_none_or(|t| now.duration_since(t) >= Duration::from_secs(30))
                        {
                            eprintln!(
                                "repair remains pending for group {group} ({:?})",
                                error.code()
                            );
                            last_warning = Some(now);
                        }
                        if transient(&error) {
                            deferred[group] = true;
                            retry_at[group] = now + Duration::from_millis(100);
                        }
                    }
                }
            }
            if completed.is_empty() {
                continue;
            }
            // No completion is visible until every removal commits. A retry
            // after interruption verifies the immutable copies again.
            let count = completed.len() as u64;
            let result = self.retire_page(completed).await;
            if result.is_ok() {
                finished = finished.saturating_add(count);
            } else if !warned {
                eprintln!("repair completion batch remains pending");
                warned = true;
            }
            for (group, n) in counts.into_iter().enumerate() {
                if n != 0
                    && let Some(metrics) = self.mirror_metrics(group)
                {
                    if result.is_ok() {
                        metrics.repair_completions.add(n);
                    } else {
                        metrics.repair_failures.add(n);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_slow_transient_unavailability_extends_the_omission_window() {
        let down = Status::unavailable("owner not reached");
        let threshold = Duration::from_secs(1);
        assert!(!slow_unavailable(
            &down,
            threshold - Duration::from_nanos(1)
        ));
        assert!(slow_unavailable(&down, threshold));
        for status in [
            Status::unavailable("wrong storage member"),
            Status::resource_exhausted("owner busy"),
            Status::data_loss("corrupt reply"),
            Status::deadline_exceeded("counted separately"),
        ] {
            assert!(!slow_unavailable(&status, threshold));
        }
    }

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

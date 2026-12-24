//! An immutable write may tolerate one unavailable transport only after
//! both other members acknowledge and local repair work is durable.
use super::{Cluster, repair};
use crate::{Backend, storage_error};
use std::time::Duration;
use tonic::{Code, Status};

type Item = ([u8; 32], u64);

pub(super) fn transient(error: &Status) -> bool {
    matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded)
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

    pub(super) async fn record(&self, items: Vec<Item>) -> Result<(), Status> {
        if items.len() > crate::ITEMS {
            return Err(Status::resource_exhausted("too many degraded dependencies"));
        }
        if items.is_empty() {
            return Ok(());
        }
        self.actions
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
            .actions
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

    async fn reconcile(&self, (key, size): Item) -> Result<(), Status> {
        repair::repair(self.peers(&key), key, size).await?;
        // The same non-retaining, identity-pinned owners remain assigned
        // throughout our action-store lock. A concurrent put of this digest
        // cannot invalidate the three verified immutable copies.
        self.actions
            .run(move |store| {
                let mut db = store
                    .write()
                    .map_err(|_| Status::internal("action store unavailable"))?;
                let Backend::Standard(db) = &mut *db else {
                    return Err(Status::internal("unexpected retaining authority"));
                };
                db.complete_repair(key, size).map_err(storage_error)
            })
            .await?;
        Ok(())
    }

    pub(super) async fn recover(&self) {
        let mut cursor = None;
        let mut warned = false;
        let mut last_warning = None;
        let mut finished = 0u64;
        loop {
            let page = match self.page(cursor).await {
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
                    cursor = None;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            };
            for (key, size) in page {
                cursor = Some(key);
                let group = self.shard(&key);
                // One job at a time. Leave foreground transfer headroom
                // and rotate past a blocked digest instead of busy retrying.
                tokio::time::sleep(Duration::from_millis(10 + size.div_ceil(32768))).await;
                if self.transport().transfers.available_permits() < 3 {
                    continue;
                }
                match self.reconcile((key, size)).await {
                    Ok(()) => {
                        finished = finished.saturating_add(1);
                        if let Some(metrics) = self.mirror_metrics(group) {
                            metrics.repair_completions.add(1);
                        }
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
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                    }
                }
            }
        }
    }
}

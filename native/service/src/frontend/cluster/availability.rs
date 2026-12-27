//! An immutable write may tolerate one unavailable transport only after
//! both other members acknowledge and repair work is durable.
use super::{
    Cluster,
    live::{ReplacementWrite, Router},
    repair,
};
use crate::{Backend, storage_error};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tonic::{Code, Status};

mod worker;

type Item = ([u8; 32], u64);

pub(super) fn transient(error: &Status) -> bool {
    matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded)
        && error.message() != crate::incoming::WRONG_MEMBER
}

pub(super) fn mirror_outage(error: &Status, disconnect_only: bool) -> bool {
    if disconnect_only {
        crate::frontend::disconnected(error)
    } else {
        transient(error)
    }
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
    pub(super) fn masked_member(&self, group: usize) -> Option<usize> {
        self.shards[group]
            .iter()
            .position(|peer| peer.owner.is_masked())
    }

    pub(super) fn omit_masked(
        &self,
        group: usize,
        member: usize,
        skipped: &mut bool,
    ) -> Result<(), Status> {
        if !self.tolerate_one || *skipped {
            return Err(Status::unavailable("owner slot masked for replacement"));
        }
        if let Some(metrics) = self.mirror_metrics(group) {
            metrics.peers[member].skipped_calls.add(1);
        }
        *skipped = true;
        Ok(())
    }

    pub(super) fn mirror_requires_disconnect(&self) -> bool {
        // A hint from an earlier outage cannot vouch for the typed pin
        // at the endpoint now. Each large two-copy wave observes it anew.
        self.tolerate_one && self.spool.is_some()
    }

    // An omitted call consumes the same allowance as a failed call.
    // Always contact the other two, even if their hints are also set.
    pub(super) async fn mirror<T>(
        &self,
        group: usize,
        member: usize,
        skipped: &mut bool,
        call: impl Future<Output = Result<T, Status>>,
    ) -> Result<Option<T>, Status> {
        let disconnect_only = self.mirror_requires_disconnect();
        let masked = self.masked_member(group);
        let can_omit = self.tolerate_one && !*skipped;
        if masked == Some(member) {
            self.omit_masked(group, member, skipped)?;
            return Ok(None);
        }
        if can_omit && !disconnect_only && masked.is_none() && self.rotation.cooling(group, member)
        {
            if let Some(metrics) = self.mirror_metrics(group) {
                metrics.peers[member].skipped_calls.add(1);
            }
            *skipped = true;
            return Ok(None);
        }
        match self.observe_mirror(group, member, call).await {
            Ok(reply) => Ok(Some(reply)),
            Err(error) => {
                if can_omit && masked.is_none() && mirror_outage(&error, disconnect_only) {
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
        self.record_mutation(items, None).await
    }

    pub(super) async fn record_mutation(
        &self,
        items: Vec<Item>,
        replacement: Option<Arc<ReplacementWrite>>,
    ) -> Result<(), Status> {
        self.record_mutation_at(items, replacement, 0).await
    }

    pub(super) fn admitted_pins(&self) -> Result<Vec<hyper::header::HeaderValue>, Status> {
        self.shards
            .iter()
            .flatten()
            .map(|peer| {
                peer.replica.clone().ok_or_else(|| {
                    Status::failed_precondition("degraded publication requires pinned owners")
                })
            })
            .collect()
    }

    pub(super) async fn record_mutation_at(
        &self,
        items: Vec<Item>,
        replacement: Option<Arc<ReplacementWrite>>,
        revision: i64,
    ) -> Result<(), Status> {
        if items.len() > crate::ITEMS {
            return Err(Status::resource_exhausted("too many degraded dependencies"));
        }
        if items.is_empty() {
            return Ok(());
        }
        if let Some(catalog) = self.catalog() {
            let pins = self.admitted_pins()?;
            return if catalog.large() {
                if revision <= 0 {
                    return Err(Status::failed_precondition(
                        "degraded large publication requires its CONFIG revision",
                    ));
                }
                catalog
                    .enqueue_repairs_from_at(&pins, self.receipt_serial(), revision, &items)
                    .await
            } else {
                catalog
                    .enqueue_repairs_from(&pins, self.receipt_serial(), &items)
                    .await
            };
        }
        if let Some(endpoint) = &self.debt {
            endpoint
                .send(super::debt_wire::Request::Record(items))
                .await?;
            return Ok(());
        }
        let snapshot = Router::mutation_snapshot();
        let generation = self.ledger_generation;
        self.local_actions()?
            .run(move |store| {
                let _snapshot = snapshot;
                let mut db = store
                    .write()
                    .map_err(|_| Status::internal("action store unavailable"))?;
                let Backend::Standard(db) = &mut *db else {
                    return Err(Status::internal("unexpected retaining authority"));
                };
                if let Some(replacement) = &replacement {
                    replacement.check_commit(db)?;
                }
                if let Some(generation) = generation
                    && db
                        .placement_receipt()
                        .map_err(storage_error)?
                        .is_none_or(|(current, _)| current != generation)
                {
                    return Err(Status::failed_precondition(
                        "repair insertion belongs to a retired placement",
                    ));
                }
                db.queue_repairs(&items).map_err(|error| {
                    if generation.is_some() && error.kind() == std::io::ErrorKind::WouldBlock {
                        Status::unavailable("repair admission paused for live growth")
                    } else {
                        storage_error(error)
                    }
                })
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

    async fn retire_page(&self, generation: u64, items: Vec<Item>) -> Result<(), Status> {
        self.local_actions()?
            .run(move |store| {
                let mut db = store
                    .write()
                    .map_err(|_| Status::internal("action store unavailable"))?;
                let Backend::Standard(db) = &mut *db else {
                    return Err(Status::internal("unexpected retaining authority"));
                };
                // Publication uses this same lock. A blocking job can outlive
                // its worker, so check the committed receipt here before
                // deleting debt based on the worker's pinned owner map.
                if db
                    .placement_receipt()
                    .map_err(storage_error)?
                    .is_none_or(|(current, _)| current != generation)
                {
                    return Err(Status::failed_precondition(
                        "repair worker generation is not committed",
                    ));
                }
                db.complete_repairs(&items).map_err(storage_error)
            })
            .await?;
        Ok(())
    }

    pub(super) async fn recover_catalog(&self) {
        worker::run_catalog(self).await;
    }

    pub(super) async fn recover(&self, generation: u64) {
        worker::run(self, generation).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn retirement_requires_the_durable_worker_generation() {
        use super::super::{Authority, Placement, rotation};
        use crate::{Cache, Store, cas_dir::Dir};
        use std::sync::Arc;

        let dir = Dir::new();
        let mut store = Store::open(&dir.0, 1024, 8, 16).unwrap();
        let items = [([1; 32], 10), ([2; 32], 20)];
        let old = (1, [3; 32]);
        let next = (2, [4; 32]);
        store.queue_repairs(&items).unwrap();
        let authority = Cache::new(store);
        let cluster = Cluster {
            staging: None,
            ledger_generation: None,
            shards: Arc::default(),
            actions: Authority::Local(authority.clone()),
            debt: None,
            tolerate_one: true,
            early_fallback: false,
            local_verify: false,
            spool: None,
            ram: None,
            proofs: Arc::default(),
            waves: None,
            rotation: Arc::new(rotation::Rotation::new(1)),
            placement: Arc::new(Placement::initial(1).unwrap()),
            metrics: None,
        };

        assert_eq!(
            cluster
                .retire_page(old.0, items.to_vec())
                .await
                .unwrap_err()
                .code(),
            Code::FailedPrecondition
        );
        assert_eq!(cluster.page(None).await.unwrap(), items);
        {
            let mut backend = authority.store.write().unwrap();
            let Backend::Standard(db) = &mut *backend else {
                panic!("expected standard store");
            };
            db.accept_placement(old.0, old.1).unwrap();
            db.prepare_placement(old, next).unwrap();
        }
        assert_eq!(
            cluster
                .retire_page(next.0, items.to_vec())
                .await
                .unwrap_err()
                .code(),
            Code::FailedPrecondition
        );
        assert_eq!(cluster.page(None).await.unwrap(), items);

        // A verified old-map batch reaches retirement after publication.
        let old_completion = cluster.retire_page(old.0, items.to_vec());
        {
            let mut backend = authority.store.write().unwrap();
            let Backend::Standard(db) = &mut *backend else {
                panic!("expected standard store");
            };
            db.resume_placement(next.0, next.1).unwrap();
        }
        assert_eq!(
            old_completion.await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        assert_eq!(cluster.page(None).await.unwrap(), items);
        cluster.retire_page(next.0, items.to_vec()).await.unwrap();
        assert!(cluster.page(None).await.unwrap().is_empty());
    }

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

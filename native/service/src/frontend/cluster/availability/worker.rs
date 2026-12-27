//! A single page and one paced copy at a time on the normal path. When
//! one group stalls, allow one other group to use spare transfer capacity.
use super::super::{
    catalog::RepairPage, members::confirmed_large_pin_mismatch, placement::MAX_GROUPS,
};
use super::{Cluster, Item, order_page, repair, transient};
use crate::frontend::{cluster::stream::replay_fetch, spool_lease::SpoolLease};
use forge_service::store::OBJECT_LIMIT;
use std::{future::Future, sync::Arc, time::Duration};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, sleep, sleep_until, timeout},
};
use tonic::{Code, Status};

const STALL: Duration = Duration::from_millis(100);
const BACKOFF: Duration = Duration::from_millis(100);
const RECHECK_BACKOFF: Duration = Duration::from_secs(5);
const CAPACITY_RETRY: Duration = Duration::from_millis(100);
type CopyResult = Result<usize, repair::CopyFailure>;

enum Retirement<'a> {
    Local(u64),
    Catalog(&'a RepairPage),
}

struct Worker<'a> {
    cluster: &'a Cluster,
    retirement: Retirement<'a>,
    retry_at: [Instant; MAX_GROUPS],
    retry_first: [usize; MAX_GROUPS],
    deferred: [bool; MAX_GROUPS],
    catalog_cooldown: CatalogCooldown,
    completed: Vec<Item>,
    finished: u64,
    warned: bool,
    last_warning: Option<Instant>,
}

impl<'a> Worker<'a> {
    fn new(cluster: &'a Cluster, retirement: Retirement<'a>) -> Self {
        Self {
            cluster,
            retirement,
            retry_at: [Instant::now(); MAX_GROUPS],
            retry_first: [0; MAX_GROUPS],
            deferred: [false; MAX_GROUPS],
            catalog_cooldown: CatalogCooldown::default(),
            completed: Vec::new(),
            finished: 0,
            warned: false,
            last_warning: None,
        }
    }
}

// Only shared large repair workers install this state. A confirmed pin
// mismatch still blocks the entire group. Capacity and missing verification
// support defer only streamed tickets. None of these hints can retire debt.
#[derive(Clone, Copy, Default)]
struct CatalogCooldown {
    revision: i64,
    pin_until: [Option<Instant>; MAX_GROUPS],
    large_until: [Option<Instant>; MAX_GROUPS],
    deferred_large: [bool; MAX_GROUPS],
}

impl CatalogCooldown {
    fn begin_page(&mut self, revision: i64) {
        if revision != self.revision {
            *self = Self {
                revision,
                ..Self::default()
            };
        }
        self.deferred_large.fill(false);
    }

    fn blocked(&self, group: usize, size: u64, now: Instant) -> bool {
        self.pin_until[group].is_some_and(|until| now < until)
            || size > OBJECT_LIMIT as u64
                && (self.deferred_large[group]
                    || self.large_until[group].is_some_and(|until| now < until))
    }

    fn on_pin_failure(&mut self, group: usize, error: &Status, now: Instant) -> bool {
        if self.revision == 0 || !confirmed_large_pin_mismatch(error) {
            return false;
        }
        self.pin_until[group] = Some(now + RECHECK_BACKOFF);
        true
    }

    fn on_large_failure(&mut self, group: usize, size: u64, error: &Status, now: Instant) {
        if self.revision == 0
            || size <= OBJECT_LIMIT as u64
            || replay_fetch::is_local_failure(error)
        {
            return;
        }
        let delay = match error.code() {
            Code::ResourceExhausted => BACKOFF,
            Code::Unimplemented => RECHECK_BACKOFF,
            _ => return,
        };
        // Even if other groups take longer than this delay, avoid another
        // full source transfer for this group on the same page.
        self.deferred_large[group] = true;
        self.large_until[group] = Some(now + delay);
    }
}

/// A scan advances by the raw ordered suffix, before the page is
/// rotated for service. The cursor is a local optimization only.
#[derive(Default)]
struct Scan {
    after: Option<Item>,
    retry: bool,
}

impl Scan {
    fn update(&mut self, result: &Result<Option<RepairPage>, Status>) {
        self.retry = result.is_err();
        self.after = match result {
            Ok(Some(batch)) if batch.more => batch.tickets.keys().next_back().copied(),
            // On transient errors leave the next key unchanged. Back off
            // even when the resume point is nonempty. A moved placement,
            // invalid page or end of scan starts a fresh sweep instead.
            Err(e) if transient(e) || e.code() == tonic::Code::ResourceExhausted => self.after,
            _ => None,
        };
    }
}

/// Every router can recover an abandoned ticket. No lease is held across
/// owner I/O. The exact ticket revision and placement fence decide whether
/// any worker's completion can still retire work.
pub(super) async fn run_catalog(cluster: &Cluster) {
    let Some(catalog) = cluster.catalog() else {
        return;
    };
    let mut scan = Scan::default();
    let mut sweep = 0usize;
    let mut last_warning = None;
    let mut retry_at = [Instant::now(); MAX_GROUPS];
    let mut retry_first = [0; MAX_GROUPS];
    let mut warned = false;
    let mut catalog_cooldown = CatalogCooldown::default();
    loop {
        if scan.after.is_none() || scan.retry {
            sleep(Duration::from_secs(1)).await;
        }
        if scan.after.is_none() {
            sweep = sweep.wrapping_add(1);
        }
        let result = catalog.repair_work(scan.after).await;
        scan.update(&result);
        let batch = match result {
            Ok(Some(batch)) => batch,
            Ok(None) => {
                warned = false;
                continue;
            }
            Err(error) => {
                if !warned {
                    eprintln!("catalog repair backlog unavailable ({:?})", error.code());
                }
                warned = true;
                continue;
            }
        };
        let Ok((route, revision)) = cluster.routed() else {
            scan.after = None;
            continue;
        };
        if revision != batch.revision || route.destination().is_some() {
            scan.after = None;
            continue;
        }
        let mut page: Vec<_> = batch.tickets.keys().copied().collect();
        let mut worker = Worker::new(&route, Retirement::Catalog(&batch));
        if catalog.large() {
            catalog_cooldown.begin_page(revision);
        }
        worker.catalog_cooldown = catalog_cooldown;
        worker.last_warning = last_warning;
        worker.retry_at = retry_at;
        worker.retry_first = retry_first;
        worker.warned = warned;
        order_page(&mut page, sweep, Instant::now(), |key| {
            retry_at[route.shard(key)]
        });
        worker.process(page).await;
        catalog_cooldown = worker.catalog_cooldown;
        retry_at = worker.retry_at;
        retry_first = worker.retry_first;
        warned = worker.warned;
        last_warning = worker.last_warning;
    }
}

pub(super) async fn run(cluster: &Cluster, generation: u64) {
    let mut worker = Worker::new(cluster, Retirement::Local(generation));
    let mut cursor = None;
    let mut sweep = 0usize;
    loop {
        let mut page = match cluster.page(cursor).await {
            Ok(page) if !page.is_empty() => page,
            result => {
                if let Err(error) = result {
                    if !worker.warned {
                        eprintln!("repair backlog unavailable ({:?})", error.code());
                    }
                    worker.warned = true;
                } else {
                    worker.warned = false;
                    if cursor.is_none() && worker.finished != 0 {
                        eprintln!(
                            "repair backlog drained after {} verified completions",
                            worker.finished
                        );
                        worker.finished = 0;
                    }
                }
                if cursor.is_some() {
                    sweep = sweep.wrapping_add(1);
                }
                cursor = None;
                sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        // Save the original upper bound before any out-of-order work.
        cursor = Some(order_page(&mut page, sweep, Instant::now(), |key| {
            worker.retry_at[cluster.shard(key)]
        }));
        worker.process(page).await;
    }
}

async fn pace(size: u64) {
    sleep(Duration::from_millis(10 + size.div_ceil(32768))).await;
}

// The stalled primary bounds this wait. The caller drops it when the primary
// finishes. Each probe preserves foreground headroom and skips the upload FIFO.
async fn retry_assist_permit(slots: &Arc<Semaphore>) -> OwnedSemaphorePermit {
    loop {
        sleep(CAPACITY_RETRY).await;
        if let Some(permit) = repair::background_permit(slots) {
            return permit;
        }
    }
}

async fn copy(
    cluster: &Cluster,
    lease: Option<&SpoolLease>,
    group: usize,
    (key, size): Item,
    permit: OwnedSemaphorePermit,
    first: usize,
) -> CopyResult {
    let peers = &cluster.shards[group];
    match (lease, cluster.catalog()) {
        (Some(lease), Some(catalog)) if catalog.large() => {
            repair::copy_large_catalog(
                peers,
                key,
                size,
                permit,
                lease,
                first,
                catalog.compact_large_repairs(),
            )
            .await
        }
        (Some(lease), _) if size > OBJECT_LIMIT as u64 => {
            repair::copy_large_verified(peers, key, size, permit, lease, first, false).await
        }
        _ => {
            repair::copy_verified(
                peers,
                key,
                size,
                permit,
                cluster.verify_mutations_at_owner(),
                first,
            )
            .await
        }
    }
}

fn assist_size_limit(spooled: bool, primary_size: u64) -> u64 {
    if spooled && primary_size > OBJECT_LIMIT as u64 {
        // The background lease only admits one spool file. Use spare
        // transfer capacity for an eligible buffered job while this runs.
        OBJECT_LIMIT as u64
    } else {
        u64::MAX
    }
}

impl<'a> Worker<'a> {
    fn repair_spool(&self) -> Option<&'a SpoolLease> {
        let cluster = self.cluster;
        let spooled = match &self.retirement {
            Retirement::Local(_) => true,
            Retirement::Catalog(_) => cluster.catalog().is_some_and(|catalog| catalog.large()),
        };
        // Catalog repairs share the foreground transfer budget. The
        // existing spool admits at most one background file per router.
        if spooled && cluster.tolerate_one && cluster.staging.is_none() {
            cluster.spool.as_ref()
        } else {
            None
        }
    }

    fn eligible(&self, group: usize, size: u64, now: Instant) -> bool {
        !self.deferred[group] && !self.catalog_cooldown.blocked(group, size, now)
    }

    async fn process(&mut self, mut page: Vec<Item>) {
        let cluster = self.cluster;
        self.deferred.fill(false);
        while !page.is_empty() {
            let item @ (key, size) = page.remove(0);
            let group = cluster.shard(&key);
            if !self.eligible(group, size, Instant::now()) {
                continue;
            }
            if self.retry_at[group] > Instant::now() {
                sleep_until(self.retry_at[group]).await;
            }
            pace(size).await;
            let Some(permit) = repair::background_permit(&cluster.transport().transfers) else {
                if let Some(metrics) = cluster.mirror_metrics(group) {
                    metrics.repair_transfer_deferrals.add(1);
                }
                continue;
            };
            let primary = copy(
                cluster,
                self.repair_spool(),
                group,
                item,
                permit,
                self.retry_first[group],
            );
            tokio::pin!(primary);
            // Timeout borrows the same future. Expiry never cancels or
            // replays a write, and the original peer deadlines still apply.
            match timeout(STALL, &mut primary).await {
                Ok(result) => self.observe(group, item, result),
                Err(_) => self.assist(&mut page, group, item, primary).await,
            }
        }
        self.commit().await;
    }

    async fn assist(
        &mut self,
        page: &mut Vec<Item>,
        primary_group: usize,
        primary_item: Item,
        mut primary: impl Future<Output = CopyResult> + Unpin,
    ) {
        let cluster = self.cluster;
        // Release previously verified rows even if the only remaining
        // entries belong to the stalled group.
        if let Some(result) = self.commit_while(&mut primary).await {
            self.observe(primary_group, primary_item, result);
            return;
        }
        let helper_size = assist_size_limit(self.repair_spool().is_some(), primary_item.1);
        let Some(other) = page
            .iter()
            .filter(|(_, size)| *size <= helper_size)
            .find_map(|(key, size)| {
                let group = cluster.shard(key);
                let now = Instant::now();
                (group != primary_group
                    && self.eligible(group, *size, now)
                    && self.retry_at[group] <= now)
                    .then_some(group)
            })
        else {
            self.observe(primary_group, primary_item, primary.await);
            return;
        };
        while let Some(pos) = page.iter().position(|(key, size)| {
            *size <= helper_size
                && cluster.shard(key) == other
                && self.eligible(other, *size, Instant::now())
        }) {
            let item = page[pos];
            let slots = &cluster.transport().transfers;
            tokio::select! {
                biased;
                result = &mut primary => {
                    self.observe(primary_group, primary_item, result);
                    return;
                }
                () = pace(item.1) => {}
            }
            let permit = match repair::background_permit(slots) {
                Some(permit) => permit,
                None => {
                    if let Some(metrics) = cluster.mirror_metrics(other) {
                        metrics.repair_transfer_deferrals.add(1);
                    }
                    // Publish work already verified before waiting for spare capacity.
                    if let Some(result) = self.commit_while(&mut primary).await {
                        self.observe(primary_group, primary_item, result);
                        return;
                    }
                    tokio::select! {
                        biased;
                        result = &mut primary => {
                            self.observe(primary_group, primary_item, result);
                            return;
                        }
                        permit = retry_assist_permit(slots) => permit,
                    }
                }
            };
            page.remove(pos);
            let helper = copy(
                cluster,
                self.repair_spool(),
                other,
                item,
                permit,
                self.retry_first[other],
            );
            tokio::pin!(helper);
            let result = tokio::select! {
                biased;
                result = &mut primary => {
                    // Retire verified work independently of the helper while
                    // polling its admitted copy through the original deadline.
                    self.observe(primary_group, primary_item, result);
                    let ((), result) = tokio::join!(biased; self.commit(), helper);
                    self.observe(other, item, result);
                    return;
                }
                result = &mut helper => result,
            };
            self.observe(other, item, result);
            if self.deferred[other] {
                break;
            }
        }
        let result = match self.commit_while(&mut primary).await {
            Some(result) => result,
            None => primary.await,
        };
        self.observe(primary_group, primary_item, result);
    }

    async fn commit_while(
        &mut self,
        primary: &mut (impl Future<Output = CopyResult> + Unpin),
    ) -> Option<CopyResult> {
        if self.completed.is_empty() {
            return None;
        }
        let commit = self.commit();
        tokio::pin!(commit);
        tokio::select! {
            biased;
            result = primary => {
                // The commit may already be executing on a blocking worker.
                commit.await;
                Some(result)
            }
            () = &mut commit => None,
        }
    }

    fn observe(&mut self, group: usize, item: Item, result: CopyResult) {
        let Err(repair::CopyFailure {
            member,
            status: error,
        }) = result
        else {
            self.retry_first[group] = 0;
            self.completed.push(item);
            return;
        };
        if let Some(metrics) = self.cluster.mirror_metrics(group) {
            metrics.repair_failures.add(1);
        }
        let now = Instant::now();
        if self
            .last_warning
            .is_none_or(|t| now.duration_since(t) >= Duration::from_secs(30))
        {
            eprintln!(
                "repair remains pending for group {group} ({:?})",
                error.code()
            );
            self.last_warning = Some(now);
        }
        if self.catalog_cooldown.on_pin_failure(group, &error, now) {
            self.deferred[group] = true;
        } else if transient(&error) && !replay_fetch::is_local_failure(&error) {
            // Probe the failed slot first on the next attempt. This avoids
            // downloading healthy copies on every sweep of a long outage.
            // A successful repair still checks every original pin.
            self.retry_first[group] = member;
            self.deferred[group] = true;
            self.retry_at[group] = now + BACKOFF;
        } else {
            self.catalog_cooldown
                .on_large_failure(group, item.1, &error, now);
        }
    }

    async fn commit(&mut self) {
        if self.completed.is_empty() {
            return;
        }
        let items = std::mem::take(&mut self.completed);
        let count_groups = |items: &[Item]| {
            let mut counts = [0u64; MAX_GROUPS];
            for (key, _) in items {
                counts[self.cluster.shard(key)] += 1;
            }
            counts
        };
        let (committed, counts) = match self.retirement {
            Retirement::Local(generation) => {
                let counts = count_groups(&items);
                let committed = self.cluster.retire_page(generation, items).await.is_ok();
                (committed, counts)
            }
            Retirement::Catalog(batch) => {
                let confirmed: Vec<_> = items
                    .iter()
                    .map(|&item| (item, batch.tickets[&item]))
                    .collect();
                let retired = self
                    .cluster
                    .catalog()
                    .expect("quorum repair route")
                    .retire_repairs(batch.revision, &confirmed)
                    .await;
                match retired {
                    Ok(retired) => (true, count_groups(&retired)),
                    Err(_) => (false, count_groups(&items)),
                }
            }
        };
        if committed {
            self.finished = self.finished.saturating_add(counts.iter().sum());
        } else if !self.warned {
            eprintln!("repair completion batch was not confirmed");
            self.warned = true;
        }
        for (group, n) in counts.into_iter().enumerate() {
            if n != 0
                && let Some(metrics) = self.cluster.mirror_metrics(group)
            {
                if committed {
                    metrics.repair_completions.add(n);
                } else {
                    metrics.repair_failures.add(n);
                }
            }
        }
    }
}

#[cfg(test)]
mod large_tests;
#[cfg(test)]
mod tests;

#[cfg(test)]
mod scan_tests {
    use super::*;

    fn key(i: u8) -> Item {
        ([i; 32], u64::from(i))
    }

    #[test]
    fn failed_page_fetch_resumes_past_a_stalled_group() {
        let mut scan = Scan::default();
        let first = RepairPage {
            revision: 3,
            tickets: (1..=64).map(|i| (key(i), 4)).collect(),
            more: true,
        };
        // No ticket on page one can be retired. Re-reading that page
        // after every RPC limit would starve a reachable group on page two.
        scan.update(&Ok(Some(first)));
        assert_eq!(scan.after, Some(key(64)));
        assert!(!scan.retry);
        for error in [
            Status::resource_exhausted("metadata RPC limit"),
            Status::deadline_exceeded("deadline"),
            Status::unavailable("catalog"),
        ] {
            scan.update(&Err(error));
            assert!(scan.retry);
            assert_eq!(scan.after, Some(key(64)));
        }
        let last = RepairPage {
            revision: 3,
            tickets: [(key(65), 4)].into_iter().collect(),
            more: false,
        };
        scan.update(&Ok(Some(last)));
        assert!(!scan.retry);
        assert_eq!(scan.after, None);
    }

    #[test]
    fn a_changed_placement_and_a_drained_tail_restart_the_scan() {
        let mut scan = Scan {
            after: Some(key(63)),
            retry: false,
        };
        scan.update(&Err(Status::aborted("changed placement")));
        assert!(scan.retry);
        assert!(scan.after.is_none());
        scan.after = Some(key(64));
        scan.update(&Ok(None));
        assert!(!scan.retry);
        assert!(scan.after.is_none());
    }
}

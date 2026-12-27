//! Online growth and member recovery in the replicated catalog. The selected
//! route is durable before the scan. A physical copy without a receipt is
//! never a reason to publish an object.
#[cfg(test)]
use super::wire::Entry;
use super::{
    super::{Cluster, Ports, members::Members, prefill::Pacer},
    CONFIG, Catalog, Config, Role, base_router, bootstrap, layout,
    operations::Snapshot,
    record::{self, Key},
    routes::Routes,
    routing::Epoch,
    wire::{Compare, Op, Txn},
};
use std::{error::Error, path::Path, sync::Arc};
use tokio::time::{Instant, sleep_until};
use tonic::{Code, Status};

mod batch;
pub(super) use batch::group_len;
mod rebuild_large;
mod recovery;
pub(crate) use recovery::{rebuild, replace};
mod worker;
#[cfg(test)]
pub(super) use worker::CopyWindow;
use worker::Worker;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

pub(super) const RETIREMENT_GRACE_SECONDS: u64 = 60;

fn damaged() -> Status {
    Status::data_loss("invalid catalog migration coverage")
}

/// Count immutable rows at one accounting snapshot. The range reads can
/// follow the live head without holding back etcd compaction. Later writes
/// may sort on either side of the cursor and cannot replace a missing row.
pub(super) struct Coverage {
    origin: i64,
    barrier: i64,
    expected: u64,
    fingerprint: Key,
    last: Option<Vec<u8>>,
    scanned: u64,
    original: u64,
}

impl Coverage {
    pub(super) fn new(origin: i64, barrier: i64, expected: u64, fingerprint: Key) -> Self {
        Self {
            origin,
            barrier,
            expected,
            fingerprint,
            last: None,
            scanned: 0,
            original: 0,
        }
    }
    #[cfg(test)]
    pub(super) fn observe(
        &mut self,
        row: &Entry,
    ) -> std::result::Result<Option<(Key, u64)>, Status> {
        self.observe_profile(row, false)
    }
    pub(super) fn finish(&self) -> std::result::Result<(), Status> {
        if self.original != self.expected {
            return Err(damaged());
        }
        Ok(())
    }
}

impl Catalog {
    /// A foreground writer may abandon only the prepare that it routed
    /// against. The installed epoch supplies immutable compare operands.
    /// The catalog transaction and the subsequent read decide the outcome.
    pub(in super::super) async fn abandon_pending(
        &self,
        revision: i64,
    ) -> std::result::Result<Option<i64>, Status> {
        if !self.base.two_copy || revision <= 0 {
            return Ok(None);
        }
        let Some(before) = self.installed()? else {
            return Ok(None);
        };
        if before.aborted_from == Some(revision) {
            // Another request already observed this exact rollback. Confirm
            // it is still authoritative without submitting a second change.
            let latest = self.snapshot(&[]).await?.epoch;
            return Ok(
                (latest.revision == before.revision && latest.bytes == before.bytes)
                    .then_some(latest.revision),
            );
        }
        if before.revision != revision || before.routes.next.is_none() {
            return Ok(None);
        }
        let after = before
            .routes
            .abort()
            .map_err(|error| Status::failed_precondition(error.to_string()))?;
        self.advance_if_confirmed(&before, &after, None)
            .await
            .map(|observed| observed.map(|epoch| epoch.revision))
            .map_err(|error| match error.downcast::<Status>() {
                Ok(status) => *status,
                Err(error) => Status::failed_precondition(error.to_string()),
            })
    }

    /// Compare both the exact route bytes and the observed revision.
    /// A lost response allows observation of the requested state and,
    /// for worker cutover, the exact claim that authorized it.
    /// Never replay the mutation or interpret a different append as success.
    pub(super) async fn advance(
        &self,
        before: &Epoch,
        after: &Routes,
        worker: Option<Worker>,
    ) -> Result<Arc<Epoch>> {
        self.advance_if_confirmed(before, after, worker)
            .await?
            .ok_or_else(|| {
                "placement transition unconfirmed, inspect the current route before continuing"
                    .into()
            })
    }

    // None means the exact successor was not observed. A competing epoch
    // can supersede even a committed mutation before the verification read.
    async fn advance_if_confirmed(
        &self,
        before: &Epoch,
        after: &Routes,
        worker: Option<Worker>,
    ) -> Result<Option<Arc<Epoch>>> {
        let bytes = after.encode(&self.base)?;
        let mut change = Txn {
            failure: Vec::new(),
            conditions: vec![
                Compare::revision(CONFIG, before.revision),
                Compare::value(CONFIG, &before.bytes),
            ],
            ops: vec![Op::put(CONFIG.to_vec(), bytes.clone())],
        };
        if self.base.two_copy && before.routes.next.is_none() && after.next.is_some() {
            // This compare is the serialization point against degraded
            // writes. A separate empty-queue read would have a race.
            change
                .conditions
                .push(Compare::value(record::DEBT_COUNT, &record::count_bytes(0)));
        }
        if let Some(worker) = worker {
            change.conditions.push(worker.guard());
        }
        let applied = match self.client.transact(change).await {
            Ok(reply) => reply.is_some(),
            Err(error) if matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded) => {
                false
            }
            Err(error) => return Err(error.into()),
        };
        let current = self.snapshot(&[]).await?.epoch;
        if current.revision <= before.revision || current.bytes != bytes {
            return Ok(None);
        }
        if let Some(worker) = worker
            && !applied
            && !self.confirm_cutover_worker(&current, worker).await?
        {
            return Ok(None);
        }
        Ok(Some(current))
    }
}

struct Append {
    generation: u64,
    weight: u16,
    ports: Ports,
}

impl Append {
    fn matches(&self, members: &Members) -> bool {
        self.generation.checked_add(1) == Some(members.generation)
            && members.added.last() == Some(&(self.ports, self.weight))
    }

    async fn prepare(&self, catalog: &Catalog) -> Result<Option<Arc<Epoch>>> {
        let epoch = catalog.snapshot(&[]).await?.epoch;
        let routes = &epoch.routes;
        if routes.rebuilding().is_some() {
            return Err("finish owner recovery before changing placement".into());
        }
        if routes.next.is_none()
            && !routes.last_commit_replaced_owner()
            && self.matches(&routes.current)
        {
            confirm_pins(&catalog.base, &routes.current).await?;
            return Ok(None);
        }
        if routes.current.generation != self.generation {
            return Err("expected generation differs from the published placement".into());
        }
        if let Some(next) = &routes.next {
            if !self.matches(next) {
                return Err("different catalog append in progress".into());
            }
            confirm_pins(&catalog.base, next).await?;
            Ok(Some(epoch))
        } else {
            let mut ports = routes.current.ports(&catalog.base.groups)?;
            if ports.len() == super::super::placement::MAX_GROUPS
                || self.ports.iter().any(|p| {
                    catalog.base.endpoints.contains(p) || ports.iter().flatten().any(|old| old == p)
                })
            {
                return Err("invalid new owner triple or group limit reached".into());
            }
            ports.push(self.ports);
            #[cfg(feature = "guest-lab")]
            crate::guest::validate(&ports)?;
            let discovered = discover(&ports, catalog.large()).await?;
            let Some(ids) = discovered.ids.strip_prefix(routes.current.ids.as_slice()) else {
                return Err("current storage member identity changed".into());
            };
            let next = routes.begin(&catalog.base, self.ports, ids.try_into()?, self.weight)?;
            Ok(Some(catalog.advance(&epoch, &next, None).await?))
        }
    }
}

async fn discover(ports: &[Ports], large: bool) -> Result<Members> {
    let found = Members::discover_profile(ports, large).await?;
    if large {
        // Discovering the capability is insufficient. Check that every
        // owner accepts its pinned inventory request before changing CONFIG.
        super::large::probe_inventory(ports, &found.ids).await?;
    }
    Ok(found)
}

async fn confirm_pins(base: &Config, members: &Members) -> Result<()> {
    if discover(&members.ports(&base.groups)?, base.members.large)
        .await?
        .ids
        != members.ids
    {
        return Err("storage member identity changed during growth".into());
    }
    Ok(())
}

pub(super) async fn open(file: &str, role: Role) -> Result<Arc<Catalog>> {
    let policy = super::policy(role)?;
    let base = bootstrap(Path::new(file), &policy)?;
    if role == Role::ActionPressure && (!base.members.large || !base.two_copy) {
        return Err("action pressure requires a shared large catalog".into());
    }
    if role == Role::LargeTurnover && (!base.members.large || !base.two_copy) {
        return Err("large receipt turnover requires a shared large catalog".into());
    }
    if base.members.large
        && !matches!(
            role,
            Role::Inspect
                | Role::Append
                | Role::AppendWorker
                | Role::RecoveryWorker
                | Role::ActionPressure
                | Role::LargeTurnover
        )
    {
        return Err("large catalogs support append, owner recovery and inspection only".into());
    }
    #[cfg(feature = "guest-lab")]
    crate::guest::validate_catalog(base.endpoints, &base.groups)?;
    let mut catalog = Catalog::new(&base)?;
    catalog.local_verify = policy.local_verify;
    catalog.client.check_membership().await?;
    Ok(Arc::new(catalog))
}

pub(crate) async fn status(file: &str) -> Result<()> {
    let catalog = open(file, Role::Inspect).await?;
    let (snapshot, pending_repairs) = catalog.repair_snapshot().await?;
    let worker = catalog.worker_revision(&snapshot.epoch).await?;
    println!(
        "{}",
        status_report(&catalog.base, &snapshot, worker, pending_repairs)?
    );
    Ok(())
}

fn status_report(
    base: &Config,
    snapshot: &Snapshot,
    worker: Option<i64>,
    pending_repairs: u64,
) -> Result<serde_json::Value> {
    let epoch = &snapshot.epoch;
    let routes = &epoch.routes;
    let target = routes.next.as_ref().and_then(|m| m.added.last());
    let mut report = serde_json::json!({
        "state":routes.state(),"revision":epoch.revision,"generation":routes.current.generation,
        "groups":routes.current.ports(&base.groups)?,"aborts":routes.aborts,
        "destination":target.map(|t|t.0),"weight":target.map(|t|t.1),
        "worker_revision":worker,"repairs":pending_repairs,"acks":if base.two_copy {2} else {3},"objects":snapshot.usage.blobs,"actions":snapshot.usage.actions
    });
    if let Some(credits) = &snapshot.credits {
        report["receipt_lanes"] = credits.report();
    }
    if routes.serial() != 0 {
        report["receipt_serial"] = serde_json::json!(routes.serial());
        report["marked_receipts"] = serde_json::Value::Array(routes.marked().iter().map(|&(digest,size,created)| {
            serde_json::json!({
                "sha256": format!("{:x}", sha2::digest::Output::<sha2::Sha256>::from(digest)),
                "size": size.to_string(),
                "mod_revision": created.to_string(),
            })
        }).collect());
    }
    if routes.protected_turnover() {
        report["retirement_grace_seconds"] = serde_json::json!(RETIREMENT_GRACE_SECONDS);
    }
    if let Some(slot) = routes.rebuilding() {
        report["rebuilding_slot"] = serde_json::json!(slot);
    }
    Ok(report)
}

/// Never label a set of probe results with a different placement. Ordinary
/// publications move the catalog revision, so fence the CONFIG key itself.
async fn observe(file: &str) -> Result<(bool, serde_json::Value)> {
    let catalog = open(file, Role::Inspect).await?;
    let start = catalog.snapshot(&[]).await?;
    let epoch = &start.epoch;
    let routes = &epoch.routes;
    let (full, groups, destination) =
        super::super::health::observe(&routes.current, &catalog.base.groups, routes.next.as_ref())
            .await?;
    let (end, repairs) = catalog.repair_snapshot().await?;
    if end.epoch.revision != epoch.revision {
        return Err("catalog placement changed during owner probes, retry quorum-health".into());
    }
    Ok((
        full,
        serde_json::json!({
            "schema": "forge-quorum-health-v1",
            "state": routes.state(),
            "revision": epoch.revision,
            "generation": routes.current.generation,
            "acks": if catalog.base.two_copy { 2 } else { 3 },
            "repairs": repairs,
            "groups": groups,
            "destination": destination,
        }),
    ))
}

pub(crate) async fn health(file: &str) -> Result<()> {
    use std::io::Write;
    let (full, report) = tokio::time::timeout(std::time::Duration::from_secs(20), observe(file))
        .await
        .map_err(|_| "quorum-health exceeded its 20 second deadline")??;
    writeln!(std::io::stdout().lock(), "{report}")?;
    if !full {
        return Err("one or more owners failed their capability probe".into());
    }
    Ok(())
}

pub(crate) enum Operation {
    Prepare,
    Grow,
    Abort(i64),
    Resume(i64),
}

/// No cutover pause. The first snapshot after prepare includes every
/// pre-prepare receipt. All other publications were fenced by the new
/// CONFIG and have already completed destination-first replication.
pub(crate) async fn grow(
    file: &str,
    generation: u64,
    weight: u16,
    triple: &str,
    operation: Operation,
) -> Result<()> {
    if !(1..=256).contains(&weight) || generation == 0 {
        return Err("expected positive generation and weight 1..256".into());
    }
    let request = Append {
        generation,
        weight,
        ports: layout(&[triple.to_string()], 0)?[0],
    };
    let role = match operation {
        Operation::Grow | Operation::Resume(_) => Role::AppendWorker,
        Operation::Prepare | Operation::Abort(_) => Role::Append,
    };
    let catalog = open(file, role).await?;
    // Take and probe the exclusive lease before preparing an append or
    // claiming a worker. A failed scratch check leaves CONFIG untouched.
    let spool = if role == Role::AppendWorker {
        super::large::copy_spool(&catalog.base)?
    } else {
        None
    };
    // Cancellation does not require any destination to remain reachable.
    // Match the precise attempt even if a later one reuses the same ports.
    if let Operation::Abort(revision) = operation {
        let before = catalog.snapshot(&[]).await?.epoch;
        if before.revision != revision
            || !before
                .routes
                .next
                .as_ref()
                .is_some_and(|m| request.matches(m))
        {
            return Err("abort does not match the prepared placement revision".into());
        }
        let active = catalog
            .advance(&before, &before.routes.abort()?, None)
            .await?;
        println!(
            "state=active generation={generation} revision={} aborted={revision}",
            active.revision
        );
        return Ok(());
    }
    let pace = Pacer::configured()?;
    let (admitted, takeover) = if let Operation::Resume(worker) = operation {
        if worker <= 0 {
            return Err("expected a positive worker revision".into());
        }
        let epoch = catalog.snapshot(&[]).await?.epoch;
        let pending = epoch
            .routes
            .next
            .as_ref()
            .filter(|m| request.matches(m))
            .ok_or("resume does not match a prepared append")?;
        confirm_pins(&catalog.base, pending).await?;
        (epoch, Some(worker))
    } else {
        let Some(active) = request.prepare(&catalog).await? else {
            println!(
                "state=active generation={} already_committed=true",
                generation + 1
            );
            return Ok(());
        };
        (active, None)
    };
    if matches!(operation, Operation::Prepare) {
        println!(
            "state=copying generation={generation} weight={weight} revision={}",
            admitted.revision
        );
        return Ok(());
    }
    let base = &catalog.base;
    let barrier = catalog.snapshot(&[]).await?;
    let epoch = &barrier.epoch;
    if epoch.revision != admitted.revision {
        return Err("prepared placement changed during admission".into());
    }
    let pending = epoch
        .routes
        .next
        .as_ref()
        .filter(|m| request.matches(m))
        .ok_or("prepared placement changed")?;
    let worker = catalog.claim(epoch, takeover).await?;
    let mut router = base_router(catalog.clone())?;
    router.spool = spool;
    let (current, revision) = router.routed()?;
    let target = current
        .destination()
        .ok_or("missing prepared destination")?;
    if revision != epoch.revision {
        return Err("placement changed before migration".into());
    }
    let (coverage, moving, bytes) = scan(
        &catalog,
        &barrier,
        worker,
        pace,
        &current,
        CopyGoal::Append(target),
    )
    .await?;
    confirm_pins(base, pending).await?;
    catalog
        .advance(epoch, &epoch.routes.finish()?, Some(worker))
        .await?;
    println!(
        "state=active generation={} covered={} scanned={} moving={moving} logical_bytes={bytes}",
        pending.generation, coverage.original, coverage.scanned
    );
    Ok(())
}

enum CopyGoal<'a> {
    Append(&'a Cluster),
    Rebuild(usize),
}

/// Count each receipt present at the cut exactly once. Later insertions
/// already have proof under the installed route or a repair ticket. This
/// worker never creates or retires catalog entries.
async fn scan(
    catalog: &Catalog,
    barrier: &Snapshot,
    worker: Worker,
    mut pace: Pacer,
    current: &Cluster,
    goal: CopyGoal<'_>,
) -> Result<(Coverage, u64, u64)> {
    let epoch = &barrier.epoch;
    worker::validate_scan_profile(catalog, epoch, current, &goal)?;
    // On a striped catalog the action counter can predate every
    // receipt. The linearizable cut covers all eight lane counters.
    let mut seen = [0; super::ledger::LANES];
    let mut coverage = Coverage::new(
        epoch.origin,
        if barrier.credits.is_some() {
            barrier.cut
        } else {
            barrier.revision
        },
        barrier.usage.blobs,
        catalog.fingerprint,
    );
    let mut objects = 0;
    let mut bytes = 0;
    loop {
        let mut window = worker::CopyWindow::new(Instant::now());
        let (page, more) = catalog
            .client
            .receipt_page(epoch.revision, worker.guard(), coverage.last.as_deref())
            .await?;
        let mut eligible = Vec::with_capacity(page.len());
        for row in page {
            let Some((key, size)) = coverage.observe_catalog(&row, catalog)? else {
                continue;
            };
            if let Some(credits) = &barrier.credits {
                credits.observe_receipt(&mut seen, &key, row.revision)?;
            }
            let group = current.shard(&key);
            match goal {
                CopyGoal::Append(target) if group == target.shard(&key) => continue,
                CopyGoal::Rebuild(slot) if group != slot / 3 => continue,
                _ => {}
            }
            eligible.push((key, size));
        }
        let mut pending = eligible.as_slice();
        while let Some(&(key, size)) = pending.first() {
            // Never combine different page cuts or cross a selected triple.
            let batch = match goal {
                CopyGoal::Rebuild(slot) if catalog.large() => Some((slot, group_len(pending))),
                _ => None,
            };
            let count = if let Some((slot, count)) = batch
                && count > 1
            {
                batch::copy(
                    catalog,
                    epoch,
                    worker,
                    current,
                    slot,
                    &mut pace,
                    &pending[..count],
                )
                .await?;
                count
            } else {
                sleep_until(pace.schedule(Instant::now(), size)).await;
                window
                    .copy_receipt(catalog, epoch, worker, current, &goal, (key, size))
                    .await?;
                1
            };
            objects += count as u64;
            bytes += pending[..count].iter().map(|item| item.1).sum::<u64>();
            pending = &pending[count..];
        }
        if !more {
            break;
        }
    }
    coverage.finish()?;
    Ok((coverage, objects, bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn catalog(two_copy: bool) -> Catalog {
        Catalog::new(&Config {
            striped: false,
            cluster_id: 10,
            member_ids: [1, 2, 3],
            endpoints: [19201, 19202, 19203],
            groups: vec![[19101, 19102, 19103]],
            members: Members {
                large: false,
                ids: vec![[1; 32], [2; 32], [3; 32]],
                generation: 1,
                added: vec![],
            },
            two_copy,
        })
        .unwrap()
    }

    fn install(catalog: &Catalog, routes: &Routes, revision: i64) -> Arc<Epoch> {
        catalog
            .install(
                Entry {
                    key: CONFIG.to_vec(),
                    value: routes.encode(&catalog.base).unwrap(),
                    created: 1,
                    revision,
                    version: routes.version().unwrap(),
                    lease: 0,
                },
                1,
            )
            .unwrap()
    }

    #[tokio::test]
    async fn status_adds_grace_only_for_protected_turnover() {
        let catalog = catalog(true);
        let initial = Routes::decode(&catalog.base, &catalog.config, 0).unwrap();
        let enabled = initial.enable_turnover().unwrap();
        let marked = vec![([0x5a; 32], 7, 2)];
        let protected = initial.protect_turnover().unwrap();
        let upgraded = enabled.protect_turnover().unwrap();
        for (routes, serial, grace, is_marked) in [
            (initial, 0, false, false),
            (
                enabled.mark_turnover(marked.clone()).unwrap(),
                2,
                false,
                true,
            ),
            (protected, 1, true, false),
            (upgraded.mark_turnover(marked).unwrap(), 3, true, true),
        ] {
            let revision = if serial == 0 { 1 } else { 12 };
            let fresh = Catalog::new(&catalog.base).unwrap();
            let snapshot = Snapshot {
                credits: None,
                usage: record::Usage {
                    blobs: 4,
                    actions: 1,
                    action_bytes: 3,
                },
                epoch: install(&fresh, &routes, revision),
                revision,
                cut: revision,
                rows: Vec::new(),
            };
            let mut expected = serde_json::json!({
                "state":"active","revision":revision,"generation":1,"groups":[[19101,19102,19103]],
                "aborts":0,"destination":null,"weight":null,"worker_revision":null,"repairs":1,
                "acks":2,"objects":4,"actions":1
            });
            if serial != 0 {
                expected["receipt_serial"] = serde_json::json!(serial);
                expected["marked_receipts"] = if is_marked {
                    serde_json::json!([{"sha256":"5a".repeat(32),"size":"7","mod_revision":"2"}])
                } else {
                    serde_json::json!([])
                };
            }
            if grace {
                expected["retirement_grace_seconds"] = serde_json::json!(60);
            }
            assert_eq!(
                status_report(&catalog.base, &snapshot, None, 1).unwrap(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn foreground_abort_refuses_ineligible_installed_epochs() {
        for two_copy in [false, true] {
            let catalog = catalog(two_copy);
            assert_eq!(catalog.abandon_pending(1).await.unwrap(), None);
            let active = Routes::decode(&catalog.base, &catalog.config, 0).unwrap();
            install(&catalog, &active, 1);
            assert_eq!(catalog.abandon_pending(1).await.unwrap(), None);

            let pending = active
                .begin(
                    &catalog.base,
                    [19104, 19105, 19106],
                    [[4; 32], [5; 32], [6; 32]],
                    1,
                )
                .unwrap();
            install(&catalog, &pending, 5);
            for other in [0, 1, 4, 6] {
                assert_eq!(catalog.abandon_pending(other).await.unwrap(), None);
            }
            if !two_copy {
                assert_eq!(catalog.abandon_pending(5).await.unwrap(), None);
            }

            let aborted = pending.abort().unwrap();
            install(&catalog, &aborted, 8);
            assert_eq!(catalog.abandon_pending(8).await.unwrap(), None);
            let again = aborted
                .begin(
                    &catalog.base,
                    [19104, 19105, 19106],
                    [[4; 32], [5; 32], [6; 32]],
                    1,
                )
                .unwrap();
            install(&catalog, &again, 11);
            assert_eq!(catalog.abandon_pending(5).await.unwrap(), None);
            install(&catalog, &again.finish().unwrap(), 14);
            assert_eq!(catalog.abandon_pending(11).await.unwrap(), None);
            assert_eq!(catalog.abandon_pending(14).await.unwrap(), None);
        }
    }
}

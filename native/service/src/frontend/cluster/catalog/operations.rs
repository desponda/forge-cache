use super::{
    CONFIG, Catalog,
    client::LIMIT,
    credits::{self, Credits},
    ledger,
    record::{self, Key, USAGE_KEY, Usage},
    wire::{Compare, Entry, Op, Txn},
};
use crate::actions::{OutputProfile, stored_dependencies_with_profile};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use tonic::Status;

mod debt;
pub(super) mod gather;
mod publication;

type Blob = (Key, u64);
const RETRIES: usize = 8;

fn contention() -> Status {
    Status::aborted("concurrent metadata publication")
}
fn invalid() -> Status {
    Status::data_loss("inconsistent catalog snapshot")
}

pub(super) struct Snapshot {
    pub(super) credits: Option<Box<Credits>>,
    pub(super) usage: Usage,
    pub(super) epoch: std::sync::Arc<super::routing::Epoch>,
    pub(super) revision: i64,
    pub(super) cut: i64,
    pub(super) rows: Vec<Option<Entry>>,
}

// Repeated digests within one RPC must consume only one quota unit and
// produce only one mutation per key. The empty object is implicit.
fn distinct(keys: &[Blob]) -> Vec<Blob> {
    let mut seen = HashSet::with_capacity(keys.len());
    keys.iter()
        .copied()
        .filter(|&(key, size)| {
            if size == 0 && key == <[u8; 32]>::from(Sha256::digest([])) {
                return false;
            }
            seen.insert((key, size))
        })
        .collect()
}

#[derive(Clone, Copy)]
enum Access {
    Read,
    Write,
    ActionHit,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(in super::super) struct ReceiptState {
    pub(in super::super) serial: u64,
    pub(in super::super) protected: bool,
}

// Keep the placement captured by the final receipt page until the caller
// selects peers. A concurrent CONFIG refresh must not pair an old receipt
// with a later set of peers, even when the pins happen to be identical.
pub(in super::super) struct Admission {
    pub(in super::super) missing: HashSet<Blob>,
    pub(super) epoch: std::sync::Arc<super::routing::Epoch>,
}

impl Admission {
    // A completed prepare/abort can restore the old peer list, but cannot
    // restore the original CONFIG revision used for grouped debt accounting.
    pub(in super::super) fn initial(&self, catalog: &Catalog) -> bool {
        self.epoch.revision == self.epoch.origin && self.epoch.bytes == catalog.config
    }
}

impl std::fmt::Debug for Admission {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("Admission")
            .field("missing", &self.missing.len())
            .field("revision", &self.epoch.revision)
            .finish()
    }
}

impl ReceiptState {
    fn at(epoch: &super::routing::Epoch) -> Self {
        Self {
            serial: epoch.routes.serial(),
            protected: epoch.routes.protected_turnover(),
        }
    }
}

impl Snapshot {
    fn writable(&self, items: &[Blob]) -> Result<(), Status> {
        for &(key, size, _) in self.epoch.routes.marked() {
            if items.contains(&(key, size)) {
                return Err(Status::failed_precondition(
                    "object is marked for retirement",
                ));
            }
        }
        Ok(())
    }
}

impl Catalog {
    pub(super) async fn snapshot(&self, keys: &[Vec<u8>]) -> Result<Snapshot, Status> {
        // In steady state check the cached CONFIG revision in the same
        // linearizable transaction as the requested rows. Only a cold
        // router or a placement change transfers the full route record.
        let mut cached = self.installed()?;
        let mut reload = false;
        let (epoch, row, rows, cut) = loop {
            let mut ops = Vec::with_capacity(keys.len() + 2);
            ops.extend(keys.iter().map(|key| Op::get(key)));
            if self.base.striped {
                ops.extend(credits::reads().map(|key| Op::get(&key)));
            }
            let guard = if let Some(epoch) = &cached {
                Compare::revision(CONFIG, epoch.revision)
            } else {
                ops.push(Op::get(CONFIG));
                if reload {
                    Compare::exists(CONFIG)
                } else {
                    // Preserve the generation-one bootstrap contract. A
                    // mismatch may be a valid append on a cold router.
                    Compare::value(CONFIG, &self.config)
                }
            };
            ops.push(Op::get(USAGE_KEY));
            let (cut, reply) = self
                .client
                .transact_with_revision(Txn {
                    failure: Vec::new(),
                    conditions: vec![guard],
                    ops,
                })
                .await?;
            let Some(mut rows) = reply else {
                if !reload {
                    reload = true;
                    cached = None;
                    continue;
                }
                return Err(Status::failed_precondition(
                    "catalog configuration mismatch",
                ));
            };
            let usage = rows.pop().flatten().ok_or_else(invalid)?;
            let epoch = match cached {
                Some(epoch) => epoch,
                None => self.install(rows.pop().flatten().ok_or_else(invalid)?, usage.created)?,
            };
            break (epoch, usage, rows, cut);
        };
        self.checked_snapshot(epoch, row, rows, cut)
    }

    fn checked_snapshot(
        &self,
        epoch: std::sync::Arc<super::routing::Epoch>,
        row: Entry,
        mut rows: Vec<Option<Entry>>,
        cut: i64,
    ) -> Result<Snapshot, Status> {
        if epoch.origin != row.created {
            return Err(invalid());
        }
        let (usage, credits) = if self.base.striped {
            let (usage, credits) = Credits::decode(&mut rows, &row, self.base.two_copy)?;
            (usage, Some(credits))
        } else {
            let usage = Usage::decode(&row.value)?;
            if rows.iter().flatten().any(|v| {
                // The separate queue counter shares the bootstrap's
                // creation revision. Retirement updates only the counter
                // and matching tickets, without rewriting usage.
                if self.base.two_copy && v.key == record::DEBT_COUNT {
                    v.created != row.created
                } else {
                    v.created <= row.created || v.revision > row.revision
                }
            }) {
                return Err(invalid());
            }
            (usage, None)
        };
        Ok(Snapshot {
            credits,
            usage,
            epoch,
            revision: row.revision,
            cut,
            rows,
        })
    }

    pub(in super::super) async fn ready(&self) -> Result<(), Status> {
        self.repair_snapshot().await.map(|_| ())
    }

    fn mutation(
        snapshot: &Snapshot,
        writes: Vec<(usize, Vec<u8>, Vec<u8>)>,
        usage: Usage,
    ) -> Result<Txn, Status> {
        let mut txn = Txn {
            conditions: vec![
                // Revision numbers can coincide across clusters. A reply
                // identity check alone comes too late to prevent a mutation.
                Compare::value(CONFIG, &snapshot.epoch.bytes),
                Compare::revision(CONFIG, snapshot.epoch.revision),
            ],
            ops: Vec::with_capacity(writes.len() + 1),
            failure: Vec::new(),
        };
        let action =
            matches!(writes.as_slice(), [(_, key, _)] if key.starts_with(record::ACTION_PREFIX));
        let usage_bytes = match &snapshot.credits {
            Some(credits) if !action => {
                credits.publish(&mut txn, &writes, usage.blobs)?;
                None
            }
            Some(_) => Some(ledger::encode_actions(usage)),
            None => Some(usage.encode()),
        };
        if usage_bytes.is_some() {
            txn.conditions
                .push(Compare::revision(USAGE_KEY, snapshot.revision));
        }
        for (index, key, value) in writes {
            txn.conditions.push(match &snapshot.rows[index] {
                Some(row) => Compare::revision(&key, row.revision),
                None => Compare::missing(&key),
            });
            txn.ops.push(Op::put(key, value));
        }
        if let Some(bytes) = usage_bytes {
            txn.ops.push(Op::put(USAGE_KEY.to_vec(), bytes));
        }
        Ok(txn)
    }

    async fn blobs(&self, keys: &[Vec<u8>]) -> Result<Snapshot, Status> {
        let snapshot = self.snapshot(keys).await?;
        self.validate_receipts(&snapshot)?;
        Ok(snapshot)
    }

    fn validate_receipts(&self, snapshot: &Snapshot) -> Result<(), Status> {
        if snapshot.rows.iter().flatten().count() as u64 > snapshot.usage.blobs {
            return Err(invalid());
        }
        for row in snapshot.rows.iter().flatten() {
            if row.version != 1
                || row.revision != row.created
                || record::open(&row.key, &row.value)? != self.fingerprint
            {
                return Err(invalid());
            }
        }
        Ok(())
    }

    // Reclamation relies on both an immutable, valid publication and
    // an exact placement. An outstanding repair is never proof of a copy.
    pub(super) async fn check_moved(
        &self,
        key: Key,
        size: u64,
        revision: i64,
    ) -> Result<(), Status> {
        let mut snapshot = self
            .snapshot(&[record::object_key(key, size), record::ticket(key, size)])
            .await?;
        if snapshot.epoch.revision != revision {
            return Err(Status::aborted("placement changed before reclaim"));
        }
        if snapshot.rows.pop().ok_or_else(invalid)?.is_some() {
            return Err(Status::failed_precondition(
                "moved object has outstanding repair debt",
            ));
        }
        self.validate_receipts(&snapshot)?;
        if snapshot.rows[0].is_none() {
            return Err(Status::failed_precondition("missing moved object receipt"));
        }
        Ok(())
    }

    async fn inspect(&self, items: &[Blob], access: Access) -> Result<(Admission, Usage), Status> {
        let mut missing = HashSet::new();
        let mut last: Option<(Usage, std::sync::Arc<super::routing::Epoch>)> = None;
        let mut observed = 0u64;
        for page in distinct(items).chunks(if self.base.striped {
            credits::PAGE
        } else {
            LIMIT
        }) {
            let keys: Vec<_> = page
                .iter()
                .map(|&(k, n)| record::object_key(k, n))
                .collect();
            let snapshot = self.blobs(&keys).await?;
            let state = ReceiptState::at(&snapshot.epoch);
            if last
                .as_ref()
                .is_some_and(|(_, prior)| ReceiptState::at(prior) != state)
            {
                return Err(Status::aborted("receipt lifecycle changed across pages"));
            }
            match access {
                Access::Write => snapshot.writable(page)?,
                // A protected mark closes new action hits while leaving
                // ordinary reads available to clients with a prior hit.
                Access::ActionHit
                    if state.protected
                        && snapshot
                            .epoch
                            .routes
                            .marked()
                            .iter()
                            .any(|&(key, size, _)| page.contains(&(key, size))) =>
                {
                    return Err(Status::not_found("action output is retiring"));
                }
                _ => {}
            }
            // Every earlier page's distinct immutable receipts must still
            // be included in the latest linearizable usage count.
            observed += snapshot.rows.iter().flatten().count() as u64;
            if observed > snapshot.usage.blobs {
                return Err(invalid());
            }
            last = Some((snapshot.usage, snapshot.epoch));
            for (blob, row) in page.iter().zip(snapshot.rows) {
                if row.is_none() {
                    missing.insert(*blob);
                }
            }
        }
        // An implicit empty blob has no receipt, but the following owner
        // operation still needs the latest placement, even on an idle router.
        let (usage, epoch) = match last {
            Some(pair) => pair,
            None => {
                let snapshot = self.snapshot(&[]).await?;
                (snapshot.usage, snapshot.epoch)
            }
        };
        Ok((Admission { missing, epoch }, usage))
    }

    pub(in super::super) async fn missing(&self, items: &[Blob]) -> Result<Admission, Status> {
        self.inspect(items, Access::Read)
            .await
            .map(|(check, _)| check)
    }

    /// Check the entire validated request before allowing any owner I/O.
    /// Receipts are immutable. A concurrent publication of an earlier key
    /// can make this estimate conservative. This is not a reservation, so
    /// each commit still checks the latest counters and their revision.
    /// Return only keys whose receipts may still need publication. Always
    /// resend the payload to the owners, even for an immutable receipt.
    pub(in super::super) async fn preflight(&self, items: &[Blob]) -> Result<Admission, Status> {
        if items.len() > crate::ITEMS {
            return Err(Status::resource_exhausted("too many entries"));
        }
        let mut sizes = HashMap::with_capacity(items.len());
        for &(key, size) in items {
            if sizes
                .insert(key, size)
                .is_some_and(|previous| previous != size)
            {
                return Err(Status::invalid_argument("conflicting object sizes"));
            }
        }
        drop(sizes);
        let (check, usage) = self.inspect(items, Access::Write).await?;
        usage.add_blobs(check.missing.len() as u64)?;
        Ok(check)
    }

    /// A receipt predating the prepare was committed only on the active
    /// triple. A receipt created during the prepare proves a dual write.
    pub(in super::super) async fn receipt_revision(
        &self,
        key: Key,
        size: u64,
    ) -> Result<i64, Status> {
        if size == 0 && key == <[u8; 32]>::from(Sha256::digest([])) {
            self.ready().await?;
            return Ok(0);
        }
        let snapshot = self.blobs(&[record::object_key(key, size)]).await?;
        snapshot.rows[0]
            .as_ref()
            .map(|entry| entry.created)
            .ok_or_else(|| Status::not_found("object is not published"))
    }

    pub(in super::super) async fn require(&self, items: &[Blob]) -> Result<u64, Status> {
        Ok(self.require_access(items, Access::Read).await?.serial)
    }

    pub(in super::super) async fn require_outputs(
        &self,
        items: &[Blob],
        publish: bool,
    ) -> Result<ReceiptState, Status> {
        // Publication still checks for a mark under its mutation guard.
        let access = if publish {
            Access::Read
        } else {
            Access::ActionHit
        };
        self.require_access(items, access).await
    }

    async fn require_access(&self, items: &[Blob], access: Access) -> Result<ReceiptState, Status> {
        let (check, _) = self.inspect(items, access).await?;
        if check.missing.is_empty() {
            Ok(ReceiptState::at(&check.epoch))
        } else {
            Err(Status::not_found("object is not published"))
        }
    }

    #[cfg(test)]
    async fn publish(&self, items: &[Blob]) -> Result<(), Status> {
        self.publish_at(items, None).await.map(|_| ())
    }

    /// False means that a confirmed route change requires owner evidence
    /// on the newer layout. Never translate an ambiguous reply to false.
    pub(super) async fn publish_batch_at(
        &self,
        items: &[Blob],
        revision: i64,
    ) -> Result<bool, Status> {
        use gather::Admission;
        match self.publications.enter(revision, items).await? {
            Admission::Direct => self.publish_at(items, Some(revision)).await,
            Admission::Completed(current) => Ok(current),
            Admission::Leader(flight) => {
                let batches = flight.batches();
                if batches.len() == 1 {
                    return self.publish_at(items, Some(revision)).await;
                }
                let results = self
                    .publish_group(revision, batches)
                    .await
                    .unwrap_or_else(|error| vec![Err(error); batches.len()]);
                flight.finish(results)
            }
        }
    }

    pub(in crate::frontend::cluster) async fn publish_at(
        &self,
        items: &[Blob],
        admitted: Option<i64>,
    ) -> Result<bool, Status> {
        // Leave room under the default transaction limit for the config,
        // the usage compare and the corresponding usage update.
        for page in distinct(items).chunks(if self.base.striped {
            credits::PAGE
        } else {
            LIMIT - 4
        }) {
            let keys: Vec<_> = page
                .iter()
                .map(|&(k, n)| record::object_key(k, n))
                .collect();
            let mut page_read = publication::PageRead::new(self, &keys);
            for attempt in 0..RETRIES {
                let snapshot = page_read.snapshot().await?;
                self.validate_receipts(&snapshot)?;
                if admitted.is_some_and(|r| r != snapshot.epoch.revision) {
                    return Ok(false);
                }
                snapshot.writable(page)?;
                let writes: Vec<_> = keys
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| snapshot.rows[*i].is_none())
                    .map(|(i, k)| (i, k.clone(), record::seal(k, &self.fingerprint)))
                    .collect();
                if writes.is_empty() {
                    break;
                }
                let usage = snapshot.usage.add_blobs(writes.len() as u64)?;
                if page_read
                    .commit(attempt, Self::mutation(&snapshot, writes, usage)?)
                    .await?
                {
                    break;
                }
                if attempt + 1 == RETRIES {
                    return Err(contention());
                }
            }
        }
        Ok(true)
    }

    pub(in super::super) fn action_profile(&self) -> OutputProfile {
        if self.large() {
            OutputProfile::Large
        } else {
            OutputProfile::Standard
        }
    }

    #[cfg(test)]
    async fn action(&self, key: Key, size: u64) -> Result<Vec<u8>, Status> {
        self.action_at(key, size).await.map(|(bytes, _)| bytes)
    }

    pub(in super::super) async fn action_at(
        &self,
        key: Key,
        size: u64,
    ) -> Result<(Vec<u8>, i64), Status> {
        let snapshot = self.snapshot(&[record::action_key(key, size)]).await?;
        let row = snapshot.rows[0]
            .as_ref()
            .ok_or_else(|| Status::not_found("missing action"))?;
        let data = record::open_action(&row.key, &row.value)?;
        // Apply the same residual quota invariant as an unchanged update.
        let len = data.len() as u64;
        snapshot.usage.put_action(Some(len), len)?;
        Ok((data.to_vec(), snapshot.epoch.revision))
    }

    pub(in super::super) async fn confirm_batch_epoch(&self, expected: i64) -> Result<(), Status> {
        if self.snapshot(&[]).await?.epoch.revision != expected {
            return Err(Status::aborted("placement changed during batch admission"));
        }
        Ok(())
    }

    pub(in super::super) async fn confirm_action_epoch(&self, expected: i64) -> Result<(), Status> {
        if self.snapshot(&[]).await?.epoch.revision != expected {
            return Err(Status::aborted("placement changed during action lookup"));
        }
        Ok(())
    }

    pub(super) async fn retire_action_at(
        &self,
        digest: Key,
        size: u64,
        expected: i64,
    ) -> Result<(), Status> {
        if expected <= 0 || size > i64::MAX as u64 {
            return Err(Status::invalid_argument("invalid action size or revision"));
        }
        let key = record::action_key(digest, size);
        let snapshot = self.snapshot(std::slice::from_ref(&key)).await?;
        if snapshot.epoch.routes.next.is_some() || snapshot.epoch.routes.rebuilding().is_some() {
            return Err(Status::failed_precondition(
                "action retirement requires active placement",
            ));
        }
        let row = snapshot.rows[0]
            .as_ref()
            .ok_or_else(|| Status::not_found("missing action"))?;
        if row.revision != expected {
            return Err(Status::aborted("action revision changed"));
        }
        let bytes = record::open_action(&key, &row.value)?.len() as u64;
        let usage = snapshot.usage.retire_action(bytes)?;
        // A concurrent change or ambiguous response requires a new inventory
        // observation, never an automatic re-plan or replay.
        if !self
            .client
            .retire_action(
                (&snapshot.epoch.bytes, snapshot.epoch.revision),
                (digest, size, expected),
                (usage, snapshot.revision),
                self.base.striped,
            )
            .await?
        {
            return Err(Status::aborted(
                "action, catalog usage, or placement changed during retirement",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    async fn put_action(&self, digest: Key, size: u64, data: &[u8]) -> Result<(), Status> {
        self.put_action_at(digest, size, data, None)
            .await
            .map(|_| ())
    }

    pub(in super::super) async fn put_action_at(
        &self,
        digest: Key,
        size: u64,
        data: &[u8],
        admitted: Option<i64>,
    ) -> Result<bool, Status> {
        let key = record::action_key(digest, size);
        let profile = self.action_profile();
        let dependencies = if profile == OutputProfile::Large {
            if admitted.is_none() {
                return Err(Status::failed_precondition(
                    "large action publication requires a verified placement revision",
                ));
            }
            if data.len() > record::MAX_PAYLOAD {
                return Err(Status::resource_exhausted("catalog action payload limit"));
            }
            let dependencies =
                stored_dependencies_with_profile(data, profile).map_err(crate::storage_error)?;
            Some((
                dependencies,
                tokio::time::Instant::now() + crate::frontend::OWNER_TIMEOUT,
            ))
        } else {
            None
        };
        for _ in 0..RETRIES {
            let snapshot = self.snapshot(std::slice::from_ref(&key)).await?;
            if admitted.is_some_and(|r| r != snapshot.epoch.revision) {
                return Ok(false);
            }
            // A concurrent mark invalidates the placement compare. A later
            // publication, including a duplicate, must respect a visible mark.
            if let Some((dependencies, deadline)) = &dependencies {
                snapshot.writable(dependencies)?;
                // Check the exact dependency receipts again before either
                // updating the action or crediting an unchanged write. A
                // newer CONFIG may preserve a serial without preserving the
                // owner proofs. The commit also fences this revision.
                let serial = tokio::time::timeout_at(*deadline, self.require(dependencies))
                    .await
                    .map_err(|_| Status::deadline_exceeded("action receipt validation timed out"))?
                    .map_err(|error| {
                        if error.code() == tonic::Code::NotFound {
                            Status::failed_precondition("action dependency is not published")
                        } else {
                            error
                        }
                    })?;
                if serial != snapshot.epoch.routes.serial()
                    || self
                        .installed()?
                        .is_none_or(|epoch| epoch.revision != snapshot.epoch.revision)
                {
                    return Ok(false);
                }
            } else if !snapshot.epoch.routes.marked().is_empty() {
                snapshot.writable(&crate::actions::stored_dependencies(data)?)?;
            }
            // Authenticate the previous encoding even for a file-only replacement.
            let previous = snapshot.rows[0]
                .as_ref()
                .map(|row| record::open_action(&key, &row.value))
                .transpose()?;
            let usage = snapshot
                .usage
                .put_action(previous.map(|v| v.len() as u64), data.len() as u64)?;
            if previous == Some(data) {
                return Ok(true);
            }
            let writes = vec![(0, key.clone(), record::seal_action(&key, data)?)];
            // A lost response could hide an action already superseded
            // by another writer. Only a definite compare loss can retry.
            if self
                .client
                .transact(Self::mutation(&snapshot, writes, usage)?)
                .await?
                .is_some()
            {
                return Ok(true);
            }
        }
        Err(contention())
    }
}

#[cfg(test)]
mod tests;

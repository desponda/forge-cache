//! Two-copy admission uses one conditional transaction for immutable
//! receipts, mutable repair tickets, quota and the queue length. Retirements
//! delete only the same revision that was read before verification.
use super::{
    super::{client::valid_receipt_size, routing::Epoch},
    *,
};
use crate::{
    frontend::cluster::members::Members,
    incoming::{large_member_pin, member_header},
};
use hyper::header::HeaderValue;

mod group;

const PAIRS: usize = (LIMIT - 4) / 2;

#[derive(Clone, Copy)]
enum Admission {
    Standard,
    LargeUpload(i64),
    // A file publication can refresh or create repair obligations. It
    // can never grant a missing CAS receipt, even on a conflict retry.
    LargeAction(i64),
}

fn carries_debt(epoch: &Epoch) -> bool {
    epoch.routes.has_replacements() || epoch.routes.serial() != 0
}

fn matches_admitted_pins(current: &Members, admitted: &[HeaderValue]) -> bool {
    current
        .ids
        .iter()
        .map(|id| {
            let identity = member_header(id);
            if current.large {
                large_member_pin(&identity)
            } else {
                identity
            }
        })
        .eq(admitted.iter().cloned())
}

fn require_admitted_revision(epoch: &Epoch, admitted: Option<i64>) -> Result<(), Status> {
    if admitted.is_some_and(|revision| epoch.revision != revision) {
        return Err(Status::aborted("degraded publication lost CONFIG revision"));
    }
    Ok(())
}

fn counter(snapshot: &Snapshot) -> Result<(&Entry, u64), Status> {
    let row = snapshot
        .rows
        .first()
        .and_then(Option::as_ref)
        .ok_or_else(invalid)?;
    let count = u64::from_be_bytes(
        record::open(record::DEBT_COUNT, &row.value)?
            .try_into()
            .map_err(|_| invalid())?,
    );
    if count > record::MAX_DEBT
        || count > snapshot.usage.blobs
        || (count != 0 && snapshot.epoch.routes.next.is_some())
    {
        return Err(invalid());
    }
    Ok((row, count))
}

impl Catalog {
    pub(in crate::frontend::cluster::catalog) async fn repair_snapshot(
        &self,
    ) -> Result<(Snapshot, u64), Status> {
        if !self.base.two_copy {
            return Ok((self.snapshot(&[]).await?, 0));
        }
        let snapshot = self.snapshot(&[record::DEBT_COUNT.to_vec()]).await?;
        let count = counter(&snapshot)?.1;
        Ok((snapshot, count))
    }

    #[cfg(test)]
    pub(in crate::frontend::cluster::catalog) async fn enqueue_repairs(
        &self,
        groups: usize,
        items: &[Blob],
    ) -> Result<(), Status> {
        self.enqueue_repairs_matching(0, Admission::Standard, items, |current| {
            current.ids.len() / 3 == groups
        })
        .await
    }

    /// Use the ordered pins of the view that issued the two owner calls.
    /// An append abort can keep that view valid. A same-port replacement
    /// changes a pin even when the group count and routing buckets agree.
    /// Turnover fences old acknowledgements even when all pins are unchanged.
    pub(in crate::frontend::cluster) async fn enqueue_repairs_from(
        &self,
        admitted: &[HeaderValue],
        serial: u64,
        items: &[Blob],
    ) -> Result<(), Status> {
        self.enqueue_repairs_matching(serial, Admission::Standard, items, |current| {
            matches_admitted_pins(current, admitted)
        })
        .await
    }

    /// Require the exact CONFIG revision that admitted both owner proofs.
    pub(in crate::frontend::cluster) async fn enqueue_repairs_from_at(
        &self,
        admitted: &[HeaderValue],
        serial: u64,
        revision: i64,
        items: &[Blob],
    ) -> Result<(), Status> {
        self.enqueue_repairs_matching(serial, Admission::LargeUpload(revision), items, |current| {
            matches_admitted_pins(current, admitted)
        })
        .await
    }

    pub(in crate::frontend::cluster) async fn renew_action_repairs(
        &self,
        admitted: &[HeaderValue],
        serial: u64,
        revision: i64,
        items: &[Blob],
    ) -> Result<(), Status> {
        if !self.degraded_actions() || revision <= 0 || items.is_empty() {
            return Err(Status::failed_precondition(
                "degraded action publication disabled",
            ));
        }
        self.enqueue_repairs_matching(serial, Admission::LargeAction(revision), items, |current| {
            matches_admitted_pins(current, admitted)
        })
        .await
    }

    async fn enqueue_repairs_matching(
        &self,
        serial: u64,
        admission: Admission,
        items: &[Blob],
        matches: impl Fn(&Members) -> bool,
    ) -> Result<(), Status> {
        if !self.base.two_copy || items.len() > crate::ITEMS {
            return Err(Status::failed_precondition("degraded publication disabled"));
        }
        let revision = match admission {
            Admission::Standard => None,
            Admission::LargeUpload(revision) | Admission::LargeAction(revision) => Some(revision),
        };
        let action = matches!(admission, Admission::LargeAction(_));
        let items = distinct(items);
        if revision.is_some() && items.is_empty() {
            let snapshot = self.snapshot(&[]).await?;
            require_admitted_revision(&snapshot.epoch, revision)?;
        }
        for page in items.chunks(if self.base.striped {
            credits::PAIRS
        } else {
            PAIRS
        }) {
            let mut keys = vec![record::DEBT_COUNT.to_vec()];
            for &(key, size) in page {
                if !valid_receipt_size(size, self.large()) {
                    return Err(invalid());
                }
                keys.extend([record::object_key(key, size), record::ticket(key, size)]);
            }
            let mut page_read = publication::PageRead::new(self, &keys);
            for attempt in 0..RETRIES {
                let snapshot = page_read.snapshot().await?;
                // commit compares this same CONFIG revision. A definite
                // compare failure may refresh accounting at that revision.
                require_admitted_revision(&snapshot.epoch, revision)?;
                let routes = &snapshot.epoch.routes;
                snapshot.writable(page)?;
                if routes.serial() != serial {
                    return Err(Status::aborted("degraded publication lost turnover epoch"));
                }
                if routes.next.is_some()
                    || (action && routes.rebuilding().is_some())
                    || !matches(&routes.current)
                {
                    return Err(Status::aborted("degraded publication lost placement"));
                }
                let (_, count) = counter(&snapshot)?;
                let verify_pair = self.large() || carries_debt(&snapshot.epoch);
                let mut writes = Vec::with_capacity(keys.len());
                let mut new_receipts = 0;
                let mut new_tickets = 0;
                for i in (1..keys.len()).step_by(2) {
                    let receipt = &snapshot.rows[i];
                    let ticket = &snapshot.rows[i + 1];
                    match receipt {
                        Some(row) => {
                            if !verify_pair || ticket.is_none() {
                                self.authenticate_receipt(row)?;
                            }
                        }
                        None => {
                            if ticket.is_some() {
                                return Err(invalid());
                            }
                            if action {
                                return Err(Status::failed_precondition(
                                    "missing action output receipt",
                                ));
                            }
                            writes.push((
                                i,
                                keys[i].clone(),
                                record::seal(&keys[i], &self.fingerprint),
                            ));
                            new_receipts += 1;
                        }
                    }
                    let k = &keys[i + 1];
                    if let Some(row) = ticket {
                        self.authenticate_ticket(&snapshot.epoch, row)?;
                        if verify_pair {
                            self.carried_receipt(row, receipt.as_ref())?;
                        }
                    } else {
                        new_tickets += 1;
                    }
                    // Renew existing obligations too. A repair already in
                    // flight must never retire a later admission.
                    writes.push((i + 1, k.clone(), record::seal(k, &self.fingerprint)));
                }
                if page.len() as u64 > count + new_tickets
                    || page.len() as u64 > snapshot.usage.blobs + new_receipts
                {
                    return Err(invalid());
                }
                let next = count + new_tickets;
                if next > record::MAX_DEBT {
                    return Err(Status::resource_exhausted("catalog repair backlog full"));
                }
                let usage = snapshot.usage.add_blobs(new_receipts)?;
                if next > usage.blobs {
                    return Err(invalid());
                }
                if next != count {
                    writes.push((0, keys[0].clone(), record::count_bytes(next)));
                }
                let mut mutation = Self::mutation(&snapshot, writes, usage)?;
                if action {
                    // PAIRS reserves two comparisons per dependency. In
                    // place of a missing-receipt insertion, compare the
                    // authenticated existing receipt beside its ticket.
                    for receipt in snapshot.rows[1..].iter().step_by(2) {
                        let row = receipt.as_ref().ok_or_else(invalid)?;
                        mutation
                            .conditions
                            .push(Compare::revision(&row.key, row.revision));
                    }
                }
                if page_read.commit(attempt, mutation).await? {
                    break;
                }
                if attempt + 1 == RETRIES {
                    return Err(contention());
                }
            }
        }
        Ok(())
    }

    fn authenticate_ticket(&self, epoch: &Epoch, row: &Entry) -> Result<(), Status> {
        // Legacy append requires zero debt. Replacement and turnover can
        // advance CONFIG while tickets survive. Authenticate those tickets
        // against the bootstrap origin and check their receipt separately.
        let predecessor = if carries_debt(epoch) {
            epoch.origin
        } else {
            epoch.revision
        };
        if row.created <= predecessor || record::open(&row.key, &row.value)? != self.fingerprint {
            return Err(invalid());
        }
        Ok(())
    }

    fn authenticate_receipt(&self, row: &Entry) -> Result<(), Status> {
        if row.version != 1
            || row.revision != row.created
            || record::open(&row.key, &row.value)? != self.fingerprint
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn carried_receipt<'a>(
        &self,
        ticket: &Entry,
        receipt: Option<&'a Entry>,
    ) -> Result<&'a Entry, Status> {
        let receipt = receipt.ok_or_else(|| Status::not_found("repair receipt is missing"))?;
        self.authenticate_receipt(receipt)?;
        if receipt.created > ticket.created {
            return Err(invalid());
        }
        Ok(receipt)
    }

    /// A fresh page may omit work concurrently inserted behind its cursor.
    /// Start a new sweep after the last page. No persistent cursor is needed.
    pub(in crate::frontend::cluster) async fn repair_work(
        &self,
        after: Option<Blob>,
    ) -> Result<Option<super::super::RepairPage>, Status> {
        let (s, count) = self.repair_snapshot().await?;
        if count == 0 {
            return Ok(None);
        }
        let revision = s.epoch.revision;
        let cursor = after.map(|(k, n)| record::ticket(k, n));
        let (rows, more) = self.client.repair_page(revision, cursor.as_deref()).await?;
        if rows.is_empty() {
            return Ok(None);
        }
        let verify_pair = self.large() || carries_debt(&s.epoch);
        let mut keys = Vec::new();
        let mut tickets = std::collections::BTreeMap::new();
        for row in &rows {
            let raw = row
                .key
                .strip_prefix(record::DEBT_PREFIX)
                .ok_or_else(invalid)?;
            let (k, n) = raw.split_first_chunk::<32>().ok_or_else(invalid)?;
            let size = u64::from_be_bytes(n.try_into().map_err(|_| invalid())?);
            if !valid_receipt_size(size, self.large()) {
                return Err(invalid());
            }
            self.authenticate_ticket(&s.epoch, row)?;
            if verify_pair {
                keys.push(record::object_key(*k, size));
            }
            tickets.insert((*k, size), row.revision);
        }
        if verify_pair {
            let width = if self.base.striped {
                credits::PAGE
            } else {
                LIMIT
            };
            for (tickets, batch) in rows.chunks(width).zip(keys.chunks(width)) {
                let receipts = self.snapshot(batch).await?;
                if receipts.epoch.revision != revision {
                    return Err(Status::aborted("repair placement changed"));
                }
                if rows.len() as u64 > receipts.usage.blobs {
                    return Err(invalid());
                }
                for (ticket, receipt) in tickets.iter().zip(&receipts.rows) {
                    self.carried_receipt(ticket, receipt.as_ref())?;
                }
            }
        } else {
            self.require(&tickets.keys().copied().collect::<Vec<_>>())
                .await?;
        }
        Ok(Some(super::super::RepairPage {
            revision,
            tickets,
            more,
        }))
    }

    /// Retire a bounded page after all three pinned replicas verified.
    /// Other routers can finish the same repair. A different, even
    /// byte-identical, ticket belongs to a different verification pass.
    /// Return the tickets whose exact deletion was confirmed. An error
    /// withholds credit for the entire call, even after a confirmed prefix.
    pub(in crate::frontend::cluster) async fn retire_repairs(
        &self,
        revision: i64,
        items: &[(Blob, i64)],
    ) -> Result<Vec<Blob>, Status> {
        if !self.base.two_copy || items.len() > LIMIT {
            return Err(invalid());
        }
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let epoch = match self.installed()? {
            Some(epoch) if epoch.revision == revision => epoch,
            _ => self.snapshot(&[]).await?.epoch,
        };
        if epoch.revision != revision || epoch.routes.next.is_some() {
            return Err(Status::aborted("repair placement changed"));
        }
        let verify_receipts = self.large() || carries_debt(&epoch);
        let page_limit = match (self.base.striped, verify_receipts) {
            (true, true) => credits::PAIRS,
            (true, false) => credits::PAGE,
            (false, true) => PAIRS,
            (false, false) => LIMIT - 4,
        };
        let mut retired = Vec::with_capacity(items.len());
        for page in items.chunks(page_limit) {
            let confirmed = retired.len();
            let mut keys = vec![record::DEBT_COUNT.to_vec()];
            keys.extend(page.iter().map(|&((k, n), _)| record::ticket(k, n)));
            if verify_receipts {
                keys.extend(page.iter().map(|&((k, n), _)| record::object_key(k, n)));
            }
            for attempt in 0..RETRIES {
                let s = self.snapshot(&keys).await?;
                if s.epoch.revision != revision || s.epoch.routes.next.is_some() {
                    return Err(Status::aborted("repair placement changed"));
                }
                let (row, count) = counter(&s)?;
                let mut conditions = vec![
                    Compare::value(CONFIG, &s.epoch.bytes),
                    Compare::revision(CONFIG, revision),
                    Compare::revision(record::DEBT_COUNT, row.revision),
                ];
                let mut ops = Vec::with_capacity(page.len() + 1);
                for (i, &(item, expected)) in page.iter().enumerate() {
                    let Some(entry) = &s.rows[i + 1] else {
                        continue;
                    };
                    if entry.revision != expected {
                        continue;
                    }
                    self.authenticate_ticket(&s.epoch, entry)?;
                    if verify_receipts {
                        let receipt =
                            self.carried_receipt(entry, s.rows[1 + page.len() + i].as_ref())?;
                        conditions.push(Compare::revision(&receipt.key, receipt.revision));
                    }
                    conditions.push(Compare::revision(&entry.key, expected));
                    ops.push(Op::delete(entry.key.clone()));
                    retired.push(item);
                }
                if ops.is_empty() {
                    break;
                }
                let remaining = count.checked_sub(ops.len() as u64).ok_or_else(invalid)?;
                ops.push(Op::put(
                    record::DEBT_COUNT.to_vec(),
                    record::count_bytes(remaining),
                ));
                if self
                    .client
                    .retire_tickets(
                        Txn {
                            failure: Vec::new(),
                            conditions,
                            ops,
                        },
                        self.large(),
                    )
                    .await?
                    .is_some()
                {
                    break;
                }
                // A definite compare failure deleted none of these rows.
                retired.truncate(confirmed);
                if attempt + 1 == RETRIES {
                    return Err(contention());
                }
            }
        }
        Ok(retired)
    }
}

#[cfg(test)]
#[path = "debt/large_tests.rs"]
mod large_tests;

#[cfg(all(test, target_os = "linux"))]
#[path = "debt/degraded_action_tests.rs"]
mod degraded_action_tests;

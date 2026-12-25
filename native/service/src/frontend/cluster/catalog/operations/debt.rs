//! Two-copy admission uses one conditional transaction for immutable
//! receipts, mutable repair tickets, quota and the queue length. Retirements
//! delete only the same revision that was read before verification.
use super::*;
use forge_service::store::OBJECT_LIMIT;

const PAIRS: usize = (LIMIT - 4) / 2;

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

    /// The router supplied two independent owner confirmations for each
    /// item. Only an active placement with this exact group count can admit
    /// them. Committed groups are append-only under the pinned bootstrap.
    /// A racing prepare and a ticket insert both compare the other row.
    pub(in crate::frontend::cluster) async fn enqueue_repairs(
        &self,
        groups: usize,
        items: &[Blob],
    ) -> Result<(), Status> {
        if !self.base.two_copy || items.len() > crate::ITEMS {
            return Err(Status::failed_precondition("degraded publication disabled"));
        }
        for page in distinct(items).chunks(PAIRS) {
            let mut keys = vec![record::DEBT_COUNT.to_vec()];
            for &(key, size) in page {
                if !(1..=OBJECT_LIMIT as u64).contains(&size) {
                    return Err(invalid());
                }
                keys.extend([record::object_key(key, size), record::ticket(key, size)]);
            }
            for attempt in 0..RETRIES {
                let snapshot = self.snapshot(&keys).await?;
                if snapshot.epoch.routes.next.is_some()
                    || self.base.groups.len() + snapshot.epoch.routes.current.added.len() != groups
                {
                    return Err(Status::aborted("degraded publication lost placement"));
                }
                let (_, count) = counter(&snapshot)?;
                let mut writes = Vec::with_capacity(keys.len());
                let mut new_receipts = 0;
                let mut new_tickets = 0;
                for i in (1..keys.len()).step_by(2) {
                    let receipt = &snapshot.rows[i];
                    let ticket = &snapshot.rows[i + 1];
                    match receipt {
                        Some(row) => {
                            if row.version != 1
                                || row.revision != row.created
                                || record::open(&keys[i], &row.value)? != self.fingerprint
                            {
                                return Err(invalid());
                            }
                        }
                        None => {
                            if ticket.is_some() {
                                return Err(invalid());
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
                        if row.created <= snapshot.epoch.revision
                            || record::open(k, &row.value)? != self.fingerprint
                        {
                            return Err(invalid());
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
                if self.commit(&snapshot, writes, usage).await? {
                    break;
                }
                if attempt + 1 == RETRIES {
                    return Err(contention());
                }
            }
        }
        Ok(())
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
        let mut tickets = std::collections::BTreeMap::new();
        for row in rows {
            let raw = row
                .key
                .strip_prefix(record::DEBT_PREFIX)
                .ok_or_else(invalid)?;
            let (k, n) = raw.split_first_chunk::<32>().ok_or_else(invalid)?;
            let size = u64::from_be_bytes(n.try_into().map_err(|_| invalid())?);
            if row.created <= revision
                || !(1..=OBJECT_LIMIT as u64).contains(&size)
                || record::open(&row.key, &row.value)? != self.fingerprint
            {
                return Err(invalid());
            }
            tickets.insert((*k, size), row.revision);
        }
        self.require(&tickets.keys().copied().collect::<Vec<_>>())
            .await?;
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
        let mut retired = Vec::with_capacity(items.len());
        for page in items.chunks(LIMIT - 4) {
            let confirmed = retired.len();
            let mut keys = vec![record::DEBT_COUNT.to_vec()];
            keys.extend(page.iter().map(|&((k, n), _)| record::ticket(k, n)));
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
                    if entry.created <= revision
                        || record::open(&entry.key, &entry.value)? != self.fingerprint
                    {
                        return Err(invalid());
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
                    .transact(Txn { conditions, ops })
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

//! Immutable full-ack publications that are waiting at one router.
//! A shared snapshot does not allow one caller to claim another's keys.
use super::{Blob, Catalog, HashMap, RETRIES, Snapshot, Status, Txn, contention, invalid, record};

/// A page never changes its keys between attempts. Retain at most one
/// conflict response and consume it exactly once, through the same checks
/// as an ordinary snapshot. Never expose those reads to another RPC.
pub(super) struct PageRead<'a> {
    catalog: &'a Catalog,
    keys: &'a [Vec<u8>],
    conflict: Option<super::super::client::Conflict>,
    previous_cut: i64,
}

impl<'a> PageRead<'a> {
    pub(super) fn new(catalog: &'a Catalog, keys: &'a [Vec<u8>]) -> Self {
        Self {
            catalog,
            keys,
            conflict: None,
            previous_cut: 0,
        }
    }

    pub(super) async fn snapshot(&mut self) -> Result<Snapshot, Status> {
        let snapshot = if let Some(cut) = self.conflict.take() {
            // A failed compare proves a change since the exact snapshot
            // used for that attempt. Reject an old cut before installing
            // its CONFIG, even if all returned receipts have valid seals.
            if cut.revision <= self.previous_cut {
                return Err(invalid());
            }
            self.checked_conflict(cut)?
        } else {
            let snapshot = self.catalog.snapshot(self.keys).await?;
            if snapshot.cut <= self.previous_cut {
                return Err(invalid());
            }
            snapshot
        };
        self.previous_cut = snapshot.cut;
        Ok(snapshot)
    }

    fn checked_conflict(
        &self,
        mut cut: super::super::client::Conflict,
    ) -> Result<Snapshot, Status> {
        let usage = cut.rows.pop().flatten().ok_or_else(invalid)?;
        let config = cut.rows.pop().flatten().ok_or_else(invalid)?;
        let epoch = self.catalog.install(config, usage.created)?;
        self.catalog
            .checked_snapshot(epoch, usage, cut.rows, cut.revision)
    }

    pub(super) async fn commit(&mut self, attempt: usize, txn: Txn) -> Result<bool, Status> {
        // No extra bytes on the uncontended path. The last attempt
        // cannot use a further snapshot. Only a definite compare failure
        // permits replanning, never an ambiguous transport failure.
        if attempt == 0 || attempt + 1 == RETRIES {
            return self
                .catalog
                .client
                .transact(txn)
                .await
                .map(|reply| reply.is_some());
        }
        let mut expanded;
        let keys = if self.catalog.base.striped {
            expanded = self.keys.to_vec();
            expanded.extend(super::credits::reads());
            &expanded[..]
        } else {
            self.keys
        };
        self.conflict = self.catalog.client.commit_receipts(txn, keys).await?;
        Ok(self.conflict.is_none())
    }
}

impl Catalog {
    pub(in crate::frontend::cluster) async fn publish_group(
        &self,
        revision: i64,
        batches: &[Vec<Blob>],
    ) -> Result<Vec<Result<bool, Status>>, Status> {
        // Preserve first occurrence order for the compare and write lists.
        // Multiple clients can complete the same upload concurrently.
        let mut keys = Vec::new();
        let mut positions = HashMap::new();
        for &(digest, size) in batches.iter().flatten() {
            positions.entry((digest, size)).or_insert_with(|| {
                keys.push(record::object_key(digest, size));
                keys.len() - 1
            });
        }

        let mut page_read = PageRead::new(self, &keys);
        for attempt in 0..RETRIES {
            let snapshot = page_read.snapshot().await?;
            self.validate_receipts(&snapshot)?;
            if snapshot.epoch.revision != revision {
                // A confirmed revision change sends each waiter back to its
                // own placement and receipt-serial checks, without a commit.
                return Ok(vec![Ok(false); batches.len()]);
            }
            let mut usage = snapshot.usage;
            let mut accepted = vec![false; keys.len()];
            let mut results = Vec::with_capacity(batches.len());
            for batch in batches {
                // Reserve in arrival order, atomically per caller. Neither a
                // marked batch nor a failed reservation consumes any slots.
                let result = snapshot.writable(batch).and_then(|()| {
                    let missing = batch
                        .iter()
                        .map(|item| positions[item])
                        .filter(|&i| snapshot.rows[i].is_none() && !accepted[i])
                        .count();
                    usage = usage.add_blobs(missing as u64)?;
                    for item in batch {
                        accepted[positions[item]] = true;
                    }
                    Ok(true)
                });
                results.push(result);
            }
            let writes = keys
                .iter()
                .enumerate()
                .filter(|(i, _)| accepted[*i] && snapshot.rows[*i].is_none())
                .map(|(i, key)| (i, key.clone(), record::seal(key, &self.fingerprint)))
                .collect::<Vec<_>>();
            // The transaction includes CONFIG, USAGE and each missing key.
            // Only a definite compare failure can repeat the snapshot.
            if writes.is_empty()
                || page_read
                    .commit(attempt, Self::mutation(&snapshot, writes, usage)?)
                    .await?
            {
                return Ok(results);
            }
        }
        Err(contention())
    }
}

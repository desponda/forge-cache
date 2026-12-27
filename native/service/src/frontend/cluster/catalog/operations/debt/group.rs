//! Admit one FIFO group of independently proved degraded singleton writes.
use super::*;

const GROUP_ITEMS: usize = 8;
const ITEM_BYTES: u64 = 4096;

type GroupPlan = (Vec<Result<(), Status>>, Option<Txn>);

impl Catalog {
    /// The caller keeps its publication turn and has verified two exact owner
    /// acknowledgements per item. The ordered pins name the entire triple
    /// that issued those proofs, including the missing owner.
    pub(in crate::frontend::cluster) async fn publish_degraded_group(
        &self,
        admitted: &[HeaderValue],
        revision: i64,
        items: &[Blob],
    ) -> Result<Vec<Result<(), Status>>, Status> {
        if !self.base.two_copy || self.large() {
            return Err(Status::failed_precondition(
                "degraded groups require a standard two-copy catalog",
            ));
        }
        if revision <= 0
            || admitted.len() != 3
            || !(1..=GROUP_ITEMS).contains(&items.len())
            || items.iter().enumerate().any(|(i, item)| {
                !(1..=ITEM_BYTES).contains(&item.1) || items[..i].iter().any(|v| v.0 == item.0)
            })
        {
            return Err(Status::invalid_argument("invalid degraded group admission"));
        }

        // The exact bootstrap CONFIG fence below limits this path to the
        // initial uniform placement. Compute its bucket without a new map.
        let group =
            |key: &Key| usize::from(u16::from_le_bytes([key[0], key[1]])) % self.base.groups.len();
        let slot = group(&items[0].0);
        let pins = &self.base.members.ids[3 * slot..3 * slot + 3];
        if items.iter().any(|(key, _)| group(key) != slot)
            || !pins.iter().map(member_header).eq(admitted.iter().cloned())
        {
            return Err(Status::aborted(
                "degraded group lost its ordered placement pins",
            ));
        }

        let mut keys = Vec::with_capacity(1 + items.len() * 2);
        keys.push(record::DEBT_COUNT.to_vec());
        for &(key, size) in items {
            keys.extend([record::object_key(key, size), record::ticket(key, size)]);
        }
        let mut read = publication::PageRead::new(self, &keys);
        for attempt in 0..RETRIES {
            let snapshot = read.snapshot().await?;
            require_admitted_revision(&snapshot.epoch, Some(revision))?;
            // Bootstrap bytes exclude prepares, aborts, rebuilds and turnover.
            if snapshot.epoch.origin != revision || snapshot.epoch.bytes != self.config {
                return Err(Status::aborted("degraded group lost initial CONFIG"));
            }
            let (results, mutation) = self.plan_degraded_group(&snapshot, &keys)?;
            if let Some(mutation) = mutation
                && !read.commit(attempt, mutation).await?
            {
                // Only a definitive failed compare reaches the next attempt.
                continue;
            }
            return Ok(results);
        }
        Err(contention())
    }

    fn plan_degraded_group(
        &self,
        snapshot: &Snapshot,
        keys: &[Vec<u8>],
    ) -> Result<GroupPlan, Status> {
        let (counter_row, count) = counter(snapshot)?;
        self.validate_degraded_group_rows(snapshot, counter_row, count)?;
        let mut next_count = count;
        let mut usage = snapshot.usage;
        let mut writes = Vec::with_capacity(keys.len());
        let mut receipts = Vec::new();
        let mut results = Vec::with_capacity((keys.len() - 1) / 2);
        for receipt_index in (1..keys.len()).step_by(2) {
            let ticket_index = receipt_index + 1;
            let new_ticket = snapshot.rows[ticket_index].is_none();
            if new_ticket && next_count == record::MAX_DEBT {
                results.push(Err(Status::resource_exhausted(
                    "catalog repair backlog full",
                )));
                continue;
            }

            let receipt = snapshot.rows[receipt_index].as_ref();
            match usage.add_blobs(u64::from(receipt.is_none())) {
                Ok(next_usage) => usage = next_usage,
                Err(error) if error.code() == tonic::Code::ResourceExhausted => {
                    results.push(Err(error));
                    continue;
                }
                Err(error) => return Err(error),
            }
            next_count += u64::from(new_ticket);
            if next_count > usage.blobs {
                return Err(invalid());
            }

            if let Some(receipt) = receipt {
                receipts.push(Compare::revision(&receipt.key, receipt.revision));
            } else {
                let key = &keys[receipt_index];
                writes.push((
                    receipt_index,
                    key.clone(),
                    record::seal(key, &self.fingerprint),
                ));
            }
            // A fresh proof renews an existing ticket without charging a
            // second slot. A repair already in flight cannot retire it.
            let key = &keys[ticket_index];
            writes.push((
                ticket_index,
                key.clone(),
                record::seal(key, &self.fingerprint),
            ));
            results.push(Ok(()));
        }
        if writes.is_empty() {
            return Ok((results, None));
        }
        if next_count != count {
            writes.push((0, keys[0].clone(), record::count_bytes(next_count)));
        }
        let mut txn = Self::mutation(snapshot, writes, usage)?;
        txn.conditions.extend(receipts);
        if next_count == count {
            txn.conditions
                .push(Compare::revision(record::DEBT_COUNT, counter_row.revision));
        }
        Ok((results, Some(txn)))
    }

    fn validate_degraded_group_rows(
        &self,
        snapshot: &Snapshot,
        counter_row: &Entry,
        count: u64,
    ) -> Result<(), Status> {
        if (counter_row.revision == snapshot.epoch.origin && count != 0)
            // Striped ledgers check each row at its own revision in Credits::decode.
            || (snapshot.credits.is_none()
                && snapshot.revision == snapshot.epoch.origin
                && snapshot.usage != Usage::default())
        {
            return Err(invalid());
        }
        let mut queued = 0;
        let mut without_ticket = 0;
        let (pairs, trailing) = snapshot.rows[1..].as_chunks::<2>();
        if !trailing.is_empty() {
            return Err(invalid());
        }
        for pair in pairs {
            match (&pair[0], &pair[1]) {
                (Some(receipt), Some(ticket)) => {
                    self.authenticate_ticket(&snapshot.epoch, ticket)?;
                    self.carried_receipt(ticket, Some(receipt))?;
                    queued += 1;
                }
                (Some(receipt), None) => {
                    self.authenticate_receipt(receipt)?;
                    without_ticket += 1;
                }
                (None, Some(_)) => return Err(invalid()),
                (None, None) => {}
            }
        }
        // Every ticket corresponds to one receipt. Both observed subsets
        // must fit their respective accounting totals, even for refused items.
        if queued > count || without_ticket > snapshot.usage.blobs - count {
            return Err(invalid());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frontend::cluster::catalog::{batch_wait_catalog, wire::RequestOp};
    use prost::Message;

    #[tokio::test]
    async fn quota_refusals_leave_room_for_ticket_admission_and_renewal() {
        let catalog = batch_wait_catalog(vec![[19101, 19102, 19103]], true);
        let row = |key: &[u8], created, revision, value| Entry {
            key: key.to_vec(),
            created,
            revision,
            version: i64::from(revision != created) + 1,
            value,
            lease: 0,
        };
        let epoch = catalog
            .install(row(CONFIG, 1, 1, catalog.config.clone()), 1)
            .unwrap();
        let count = record::MAX_DEBT - 1;
        let mut keys = vec![record::DEBT_COUNT.to_vec()];
        for i in 1..=4 {
            keys.extend([
                record::object_key([i; 32], ITEM_BYTES),
                record::ticket([i; 32], ITEM_BYTES),
            ]);
        }
        let existing = |i: usize, revision| {
            Some(row(
                &keys[i],
                revision,
                revision,
                record::seal(&keys[i], &catalog.fingerprint),
            ))
        };
        let mut snapshot = Snapshot {
            credits: None,
            usage: Usage {
                blobs: record::MAX_BLOBS,
                actions: 1,
                action_bytes: 8,
            },
            epoch,
            revision: 9,
            cut: 9,
            rows: vec![
                Some(row(record::DEBT_COUNT, 1, 9, record::count_bytes(count))),
                None,
                None, // needs both capacities; blob quota full
                existing(3, 5),
                None, // uses the final ticket slot
                None,
                None, // needs both capacities; debt now full
                existing(7, 6),
                existing(8, 7), // renewal needs neither slot
            ],
        };
        let (results, txn) = catalog.plan_degraded_group(&snapshot, &keys).unwrap();
        assert_eq!(results.len(), 4);
        assert_eq!(
            results[0].as_ref().unwrap_err().message(),
            "catalog blob quota"
        );
        assert!(results[1].is_ok());
        assert_eq!(
            results[2].as_ref().unwrap_err().message(),
            "catalog repair backlog full"
        );
        assert!(results[3].is_ok());
        let txn = txn.unwrap();
        let puts: Vec<_> = txn
            .ops
            .iter()
            .map(|op| {
                let Some(RequestOp::Put(put)) = &op.op else {
                    panic!("expected a put")
                };
                (put.key.as_slice(), put.value.as_slice())
            })
            .collect();
        assert_eq!(
            puts,
            [
                (
                    keys[4].as_slice(),
                    record::seal(&keys[4], &catalog.fingerprint).as_slice()
                ),
                (
                    keys[8].as_slice(),
                    record::seal(&keys[8], &catalog.fingerprint).as_slice()
                ),
                (
                    record::DEBT_COUNT,
                    record::count_bytes(record::MAX_DEBT).as_slice()
                ),
                (USAGE_KEY, snapshot.usage.encode().as_slice()),
            ]
        );
        let conditions: Vec<_> = txn.conditions.iter().map(Message::encode_to_vec).collect();
        for exact in [
            Compare::revision(&keys[3], 5),
            Compare::missing(&keys[4]),
            Compare::revision(&keys[7], 6),
            Compare::revision(&keys[8], 7),
            Compare::revision(record::DEBT_COUNT, 9),
        ] {
            assert!(conditions.contains(&exact.encode_to_vec()));
        }
        snapshot.usage.blobs = count;
        assert_eq!(
            catalog
                .plan_degraded_group(&snapshot, &keys)
                .err()
                .unwrap()
                .code(),
            tonic::Code::DataLoss
        );
        snapshot.usage.blobs = record::MAX_BLOBS;
        snapshot.rows[7] = None;
        assert_eq!(
            catalog
                .plan_degraded_group(&snapshot, &keys)
                .err()
                .unwrap()
                .code(),
            tonic::Code::DataLoss
        );
    }
}

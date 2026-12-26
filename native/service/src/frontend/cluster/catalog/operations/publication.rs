//! Immutable full-ack publications that are waiting at one router.
//! A shared snapshot does not allow one caller to claim another's keys.
use super::{Blob, Catalog, HashMap, RETRIES, Status, contention, record};

impl Catalog {
    pub(super) async fn publish_group(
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

        for _ in 0..RETRIES {
            let snapshot = self.blobs(&keys).await?;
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
            if writes.is_empty() || self.commit(&snapshot, writes, usage).await? {
                return Ok(results);
            }
        }
        Err(contention())
    }
}

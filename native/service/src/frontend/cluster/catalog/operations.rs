use super::{
    CONFIG, Catalog,
    client::LIMIT,
    record::{self, Key, USAGE_KEY, Usage},
    wire::{Compare, Entry, Op, Txn},
};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use tonic::Status;

type Blob = (Key, u64);
const RETRIES: usize = 8;

fn contention() -> Status {
    Status::aborted("concurrent metadata publication")
}
fn invalid() -> Status {
    Status::data_loss("inconsistent catalog snapshot")
}

struct Snapshot {
    usage: Usage,
    origin: i64,
    revision: i64,
    rows: Vec<Option<Entry>>,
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

impl Catalog {
    async fn snapshot(&self, keys: &[Vec<u8>]) -> Result<Snapshot, Status> {
        // Bootstrap ties the exact configuration to the creation of usage
        // in one transaction. For reads, the pinned response identity
        // and immutable revision suffice after that first snapshot.
        let origin = self.origin.get().copied();
        let mut ops = Vec::with_capacity(keys.len() + 2);
        ops.extend(keys.iter().map(|key| Op::get(key)));
        let guard = if let Some(revision) = origin {
            Compare::revision(CONFIG, revision)
        } else {
            ops.push(Op::get(CONFIG));
            Compare::value(CONFIG, &self.config)
        };
        ops.push(Op::get(USAGE_KEY));
        let mut rows = self
            .client
            .transact(Txn {
                conditions: vec![guard],
                ops,
            })
            .await?
            .ok_or_else(|| Status::failed_precondition("catalog configuration mismatch"))?;
        let row = rows.pop().flatten().ok_or_else(invalid)?;
        let usage = Usage::decode(&row.value)?;
        if origin.is_none() {
            let config = rows.pop().flatten().ok_or_else(invalid)?;
            if config.version != 1
                || config.revision != config.created
                || config.created != row.created
                || config.value != self.config
            {
                return Err(invalid());
            }
        }
        if rows
            .iter()
            .flatten()
            .any(|v| v.created <= row.created || v.revision > row.revision)
            || *self.origin.get_or_init(|| row.created) != row.created
        {
            return Err(invalid());
        }
        Ok(Snapshot {
            usage,
            origin: row.created,
            revision: row.revision,
            rows,
        })
    }

    pub(in super::super) async fn ready(&self) -> Result<(), Status> {
        self.snapshot(&[]).await.map(|_| ())
    }

    async fn commit(
        &self,
        snapshot: &Snapshot,
        writes: Vec<(usize, Vec<u8>, Vec<u8>)>,
        usage: Usage,
    ) -> Result<bool, Status> {
        let mut conditions = vec![
            // Revision numbers can coincide across clusters. If an endpoint
            // changes after the snapshot the reply identity check comes too
            // late to prevent a mutation against a different topology.
            Compare::value(CONFIG, &self.config),
            Compare::revision(CONFIG, snapshot.origin),
            Compare::revision(USAGE_KEY, snapshot.revision),
        ];
        let mut ops = Vec::with_capacity(writes.len() + 1);
        for (index, key, value) in writes {
            conditions.push(match &snapshot.rows[index] {
                Some(row) => Compare::revision(&key, row.revision),
                None => Compare::missing(&key),
            });
            ops.push(Op::put(key, value));
        }
        ops.push(Op::put(USAGE_KEY.to_vec(), usage.encode()));
        // Only a definite compare failure is safe to re-plan. A lost
        // response might mean that a different action already superseded us.
        Ok(self
            .client
            .transact(Txn { conditions, ops })
            .await?
            .is_some())
    }

    async fn blobs(&self, keys: &[Vec<u8>]) -> Result<Snapshot, Status> {
        let snapshot = self.snapshot(keys).await?;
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
        Ok(snapshot)
    }

    async fn inspect(&self, items: &[Blob]) -> Result<(HashSet<Blob>, Option<Usage>), Status> {
        let mut missing = HashSet::new();
        let mut usage = None;
        let mut observed = 0u64;
        for page in distinct(items).chunks(LIMIT) {
            let keys: Vec<_> = page
                .iter()
                .map(|&(k, n)| record::object_key(k, n))
                .collect();
            let snapshot = self.blobs(&keys).await?;
            // Every earlier page's distinct immutable receipts must still
            // be included in the latest linearizable usage count.
            observed += snapshot.rows.iter().flatten().count() as u64;
            if observed > snapshot.usage.blobs {
                return Err(invalid());
            }
            usage = Some(snapshot.usage);
            for (blob, row) in page.iter().zip(snapshot.rows) {
                if row.is_none() {
                    missing.insert(*blob);
                }
            }
        }
        Ok((missing, usage))
    }

    pub(in super::super) async fn missing(&self, items: &[Blob]) -> Result<HashSet<Blob>, Status> {
        self.inspect(items).await.map(|(missing, _)| missing)
    }

    /// Check the entire validated request before allowing any owner I/O.
    /// Receipts are immutable. A concurrent publication of an earlier key
    /// can make this estimate conservative. This is not a reservation, so
    /// each commit still checks the latest counters and their revision.
    /// Return only keys whose receipts may still need publication. Always
    /// resend the payload to the owners, even for an immutable receipt.
    pub(in super::super) async fn preflight(
        &self,
        items: &[Blob],
    ) -> Result<HashSet<Blob>, Status> {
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
        let (missing, usage) = self.inspect(items).await?;
        let Some(usage) = usage else {
            self.ready().await?;
            return Ok(missing);
        };
        usage.add_blobs(missing.len() as u64)?;
        Ok(missing)
    }

    pub(in super::super) async fn require(&self, items: &[Blob]) -> Result<(), Status> {
        if self.missing(items).await?.is_empty() {
            Ok(())
        } else {
            Err(Status::not_found("object is not published"))
        }
    }

    pub(in super::super) async fn publish(&self, items: &[Blob]) -> Result<(), Status> {
        // Leave room under the default transaction limit for the config,
        // the usage compare and the corresponding usage update.
        for page in distinct(items).chunks(LIMIT - 4) {
            let keys: Vec<_> = page
                .iter()
                .map(|&(k, n)| record::object_key(k, n))
                .collect();
            for attempt in 0..RETRIES {
                let snapshot = self.blobs(&keys).await?;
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

    pub(in super::super) async fn action(&self, key: Key, size: u64) -> Result<Vec<u8>, Status> {
        let snapshot = self.snapshot(&[record::action_key(key, size)]).await?;
        let row = snapshot.rows[0]
            .as_ref()
            .ok_or_else(|| Status::not_found("missing action"))?;
        let data = record::open(&row.key, &row.value)?;
        // Apply the same residual quota invariant as an unchanged update.
        let len = data.len() as u64;
        snapshot.usage.put_action(Some(len), len)?;
        Ok(data.to_vec())
    }

    pub(in super::super) async fn put_action(
        &self,
        digest: Key,
        size: u64,
        data: &[u8],
    ) -> Result<(), Status> {
        let key = record::action_key(digest, size);
        for _ in 0..RETRIES {
            let snapshot = self.snapshot(std::slice::from_ref(&key)).await?;
            let previous = snapshot.rows[0]
                .as_ref()
                .map(|row| record::open(&key, &row.value))
                .transpose()?;
            let usage = snapshot
                .usage
                .put_action(previous.map(|v| v.len() as u64), data.len() as u64)?;
            if previous == Some(data) {
                return Ok(());
            }
            let writes = vec![(0, key.clone(), record::seal(&key, data))];
            if self.commit(&snapshot, writes, usage).await? {
                return Ok(());
            }
        }
        Err(contention())
    }
}

#[cfg(test)]
mod tests;

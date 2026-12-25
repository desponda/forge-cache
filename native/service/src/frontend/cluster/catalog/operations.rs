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
    fn guard(&self) -> Compare {
        Compare::value(CONFIG, &self.config)
    }

    async fn snapshot(&self, keys: &[Vec<u8>]) -> Result<Snapshot, Status> {
        let mut ops = Vec::with_capacity(keys.len() + 1);
        ops.extend(keys.iter().map(|key| Op::get(key)));
        ops.push(Op::get(USAGE_KEY));
        let mut rows = self
            .client
            .transact(Txn {
                conditions: vec![self.guard()],
                ops,
            })
            .await?
            .ok_or_else(|| Status::failed_precondition("catalog configuration mismatch"))?;
        let row = rows.pop().flatten().ok_or_else(invalid)?;
        let usage = Usage::decode(&row.value)?;
        if rows.iter().flatten().any(|v| v.revision > row.revision) {
            return Err(invalid());
        }
        Ok(Snapshot {
            usage,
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
            self.guard(),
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
        for page in distinct(items).chunks(LIMIT) {
            let keys: Vec<_> = page
                .iter()
                .map(|&(k, n)| record::object_key(k, n))
                .collect();
            let snapshot = self.blobs(&keys).await?;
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
    pub(in super::super) async fn preflight(&self, items: &[Blob]) -> Result<(), Status> {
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
            return self.ready().await;
        };
        usage.add_blobs(missing.len() as u64)?;
        Ok(())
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
        if snapshot.usage.actions == 0 || snapshot.usage.action_bytes < data.len() as u64 {
            return Err(invalid());
        }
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

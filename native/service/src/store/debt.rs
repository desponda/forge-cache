//! Durable repair work on the action authority. This index records only
//! digests and lengths. No queued entry establishes that bytes are present.
use super::*;
use std::ops::Bound::{Excluded, Unbounded};

const LIMIT: u64 = 65_536;
pub(super) const REPAIRS: TableDefinition<&Key, (u64, &Key)> = TableDefinition::new("repairs.v1");

fn checksum(key: Key, size: u64) -> Key {
    Sha256::new()
        .chain_update(b"forge-repair-v1\0")
        .chain_update(key)
        .chain_update(size.to_be_bytes())
        .finalize()
        .into()
}

fn valid(key: Key, size: u64) -> bool {
    size <= OBJECT_LIMIT as u64 && (size != 0 || key == digest(b""))
}

fn checked(key: Key, (size, hash): (u64, &Key)) -> io::Result<u64> {
    if !valid(key, size) || checksum(key, size) != *hash {
        return Err(corrupt());
    }
    Ok(size)
}

fn scan(
    tx: &redb::ReadTransaction,
    after: Option<Key>,
    limit: usize,
    mut visit: impl FnMut(Key, u64),
) -> io::Result<()> {
    let table = match tx.open_table(REPAIRS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(()),
        Err(error) => return Err(Error::other(error)),
    };
    if table.len().map_err(Error::other)? > LIMIT {
        return Err(corrupt());
    }
    let start = after.as_ref().map_or(Unbounded, Excluded);
    let rows = table
        .range::<&Key>((start, Unbounded))
        .map_err(Error::other)?;
    for row in rows.take(limit) {
        let (key, value) = row.map_err(Error::other)?;
        let id = *key.value();
        visit(id, checked(id, value.value())?);
    }
    Ok(())
}

pub(super) fn audit(tx: &redb::ReadTransaction) -> io::Result<()> {
    scan(tx, None, LIMIT as usize, |_, _| {})
}

impl Store {
    /// One immediate transaction per changed batch. On capacity, invalid
    /// input or damaged metadata, no prefix of this batch is published.
    pub fn queue_repairs(&mut self, items: &[(Key, u64)]) -> io::Result<()> {
        if items.len() > 4096 || items.iter().any(|&(key, size)| !valid(key, size)) {
            return Err(Error::new(ErrorKind::InvalidInput, "invalid repair batch"));
        }
        let mut tx = self.index()?.begin_write().map_err(Error::other)?;
        tx.set_durability(Durability::Immediate);
        {
            let mut table = tx.open_table(REPAIRS).map_err(Error::other)?;
            let mut count = table.len().map_err(Error::other)?;
            if count > LIMIT {
                return Err(corrupt());
            }
            let initial = count;
            for &(key, size) in items {
                if let Some(existing) = table.get(&key).map_err(Error::other)? {
                    if checked(key, existing.value())? != size {
                        return Err(Error::new(
                            ErrorKind::InvalidInput,
                            "conflicting repair size",
                        ));
                    }
                    continue;
                }
                if count == LIMIT {
                    return Err(Error::new(ErrorKind::StorageFull, "repair backlog full"));
                }
                table
                    .insert(&key, (size, &checksum(key, size)))
                    .map_err(Error::other)?;
                count += 1;
            }
            if count == initial {
                return Ok(());
            }
        }
        self.commit(tx)
    }

    /// A degraded upload-status reply may confirm only an acknowledged
    /// upload with a matching durable recovery obligation.
    pub fn repair_pending(&self, key: Key, size: u64) -> io::Result<bool> {
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        let table = match tx.open_table(REPAIRS) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(false),
            Err(e) => return Err(Error::other(e)),
        };
        let Some(row) = table.get(&key).map_err(Error::other)? else {
            return Ok(false);
        };
        Ok(checked(key, row.value())? == size)
    }

    /// Fetch at most 16 entries strictly after the last attempted digest.
    /// Wrap to None after an empty page to include earlier insertions.
    pub fn pending_repairs(&self, after: Option<Key>) -> io::Result<Vec<(Key, u64)>> {
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        let mut page = Vec::with_capacity(16);
        scan(&tx, after, 16, |key, size| page.push((key, size)))?;
        Ok(page)
    }

    /// Call after verifying all replicas. A previously completed entry is
    /// harmless. Never consume a different length or a damaged record.
    pub fn complete_repair(&mut self, key: Key, size: u64) -> io::Result<()> {
        if !valid(key, size) {
            return Err(Error::new(ErrorKind::InvalidInput, "invalid repair digest"));
        }
        let mut tx = self.index()?.begin_write().map_err(Error::other)?;
        tx.set_durability(Durability::Immediate);
        {
            let mut table = tx.open_table(REPAIRS).map_err(Error::other)?;
            let Some(row) = table.remove(&key).map_err(Error::other)? else {
                return Ok(());
            };
            if checked(key, row.value())? != size {
                return Err(Error::new(
                    ErrorKind::InvalidInput,
                    "conflicting repair size",
                ));
            }
        }
        self.commit(tx)
    }
}

//! Durable repair work on the action authority. This index records only
//! digests and lengths. No queued entry establishes that bytes are present.
use super::*;
use std::ops::Bound::{Excluded, Unbounded};
use std::time::Instant;

const PAGE_SIZE: usize = 16;
const LIMIT: u64 = 65_536;
// Read one additional row to reject an inconsistent length at the cap.
const FULL_SCAN: usize = LIMIT as usize + 1;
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
    deadline: Option<Instant>,
    mut visit: impl FnMut(Key, u64),
) -> io::Result<()> {
    let check_deadline = || {
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Err(Error::new(ErrorKind::TimedOut, "repair snapshot timed out"));
        }
        Ok(())
    };
    check_deadline()?;
    let table = tx.open_table(REPAIRS);
    check_deadline()?;
    let table = match table {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(()),
        Err(error) => return Err(Error::other(error)),
    };
    let count = table.len().map_err(Error::other)?;
    if count > LIMIT {
        return Err(corrupt());
    }
    let start = after.as_ref().map_or(Unbounded, Excluded);
    check_deadline()?;
    let mut rows = table
        .range::<&Key>((start, Unbounded))
        .map_err(Error::other)?
        .take(limit);
    let mut seen = 0;
    loop {
        check_deadline()?;
        let Some(row) = rows.next() else {
            break;
        };
        seen += 1;
        if seen > count {
            return Err(corrupt());
        }
        let (key, value) = row.map_err(Error::other)?;
        let id = *key.value();
        visit(id, checked(id, value.value())?);
    }
    if after.is_none() && limit == FULL_SCAN && seen != count {
        return Err(corrupt());
    }
    Ok(())
}

pub(super) fn audit(tx: &redb::ReadTransaction) -> io::Result<()> {
    scan(tx, None, FULL_SCAN, None, |_, _| {})
}

/// Read access to the current database without holding the outer store lock.
pub struct RepairReader(Arc<Database>);

impl RepairReader {
    pub fn snapshot(&self) -> io::Result<RepairSnapshot> {
        Ok(RepairSnapshot(self.0.begin_read().map_err(Error::other)?))
    }
}

/// A single committed index revision. Drop promptly to let redb reuse pages.
pub struct RepairSnapshot(redb::ReadTransaction);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RepairCount {
    pub entries: u64,
    pub logical_bytes: u64,
}

impl RepairSnapshot {
    pub const CAPACITY: u64 = LIMIT;

    /// Group validated rows with the caller's committed placement map.
    pub fn counts(
        self,
        groups: usize,
        deadline: Instant,
        route: impl Fn(&[u8; 32]) -> usize,
    ) -> io::Result<Vec<RepairCount>> {
        if !(1..=8).contains(&groups) {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "invalid repair group count",
            ));
        }
        let mut counts = vec![RepairCount::default(); groups];
        let mut invalid_route = false;
        scan(&self.0, None, FULL_SCAN, Some(deadline), |key, size| {
            if let Some(group) = counts.get_mut(route(&key)) {
                group.entries += 1;
                group.logical_bytes += size;
            } else {
                invalid_route = true;
            }
        })?;
        if invalid_route {
            return Err(corrupt());
        }
        Ok(counts)
    }
}

impl Store {
    pub fn repair_reader(&self) -> io::Result<RepairReader> {
        self.index()?;
        Ok(RepairReader(self.db.clone()))
    }

    /// Recheck after creating the snapshot outside the store lock. A
    /// concurrent failed commit could have fenced the database in between.
    pub fn confirm_repair_reader(&self, reader: &RepairReader) -> io::Result<()> {
        self.index()?;
        if !Arc::ptr_eq(&self.db, &reader.0) {
            return Err(Error::other("repair reader belongs to a different store"));
        }
        Ok(())
    }

    /// One immediate transaction per changed batch. On capacity, invalid
    /// input or damaged metadata, no prefix of this batch is published.
    pub fn queue_repairs(&mut self, items: &[(Key, u64)]) -> io::Result<()> {
        self.index_mutation(|store| store.insert_repairs(items))
    }

    fn insert_repairs(&mut self, items: &[(Key, u64)]) -> io::Result<()> {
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
        let mut page = Vec::with_capacity(PAGE_SIZE);
        scan(&tx, after, PAGE_SIZE, None, |key, size| {
            page.push((key, size))
        })?;
        Ok(page)
    }

    /// Call after verifying all replicas. A previously completed entry is
    /// harmless. Never consume a different length or a damaged record.
    pub fn complete_repair(&mut self, key: Key, size: u64) -> io::Result<()> {
        self.complete_repairs(&[(key, size)])
    }

    /// Retire at most one verified page in one immediate transaction.
    /// Validate duplicate lengths first, even for already retired keys.
    pub fn complete_repairs(&mut self, items: &[(Key, u64)]) -> io::Result<()> {
        self.index_mutation(|store| store.remove_repairs(items))
    }

    fn remove_repairs(&mut self, items: &[(Key, u64)]) -> io::Result<()> {
        if items.len() > PAGE_SIZE {
            return Err(Error::new(ErrorKind::InvalidInput, "oversized repair page"));
        }
        for (i, &(key, size)) in items.iter().enumerate() {
            if !valid(key, size) || items[..i].iter().any(|&(k, n)| k == key && n != size) {
                return Err(Error::new(ErrorKind::InvalidInput, "invalid repair digest"));
            }
        }
        let index = self.index()?;
        if items.is_empty() {
            return Ok(());
        }
        // A pre-replacement worker may still own an old-generation proof.
        // Preserve every ticket until the durable replacement is resolved.
        self.require_no_replacement()?;
        let mut tx = index.begin_write().map_err(Error::other)?;
        tx.set_durability(Durability::Immediate);
        let mut changed = false;
        {
            let mut table = tx.open_table(REPAIRS).map_err(Error::other)?;
            for &(key, size) in items {
                let Some(row) = table.remove(&key).map_err(Error::other)? else {
                    continue;
                };
                if checked(key, row.value())? != size {
                    return Err(Error::new(
                        ErrorKind::InvalidInput,
                        "conflicting repair size",
                    ));
                }
                changed = true;
            }
        }
        if changed { self.commit(tx) } else { Ok(()) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::cas_dir::Dir;
    use std::time::Duration;

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(10)
    }

    fn snapshot(store: &Store) -> RepairSnapshot {
        let reader = store.repair_reader().unwrap();
        let snapshot = reader.snapshot().unwrap();
        store.confirm_repair_reader(&reader).unwrap();
        snapshot
    }

    #[test]
    fn repair_snapshot_uses_one_revision_and_rejects_corruption() {
        let dir = Dir::new();
        let mut store = Store::open(&dir.0, 1024, 4, 8).unwrap();
        let route = |key: &Key| usize::from(key[0] & 1);
        let a = [4; 32];
        let b = [5; 32];
        let c = [6; 32];
        assert_eq!(
            snapshot(&store).counts(2, deadline(), route).unwrap(),
            [RepairCount::default(); 2]
        );
        store.queue_repairs(&[(a, 13), (b, 7), (a, 13)]).unwrap();
        let previous = snapshot(&store);
        store.complete_repair(a, 13).unwrap();
        store.queue_repairs(&[(c, 3)]).unwrap();
        let expected = |entries, logical_bytes| RepairCount {
            entries,
            logical_bytes,
        };
        assert_eq!(
            previous.counts(2, deadline(), route).unwrap(),
            [expected(1, 13), expected(1, 7)]
        );
        assert_eq!(
            snapshot(&store).counts(2, deadline(), route).unwrap(),
            [expected(1, 3), expected(1, 7)]
        );
        let tx = store.db.begin_write().unwrap();
        tx.open_table(REPAIRS)
            .unwrap()
            .insert(&b, (8, &checksum(b, 7)))
            .unwrap();
        tx.commit().unwrap();
        let error = snapshot(&store).counts(2, deadline(), route).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }

    #[test]
    fn repair_snapshot_counts_full_queue_and_rejects_over_capacity() {
        let dir = Dir::new();
        let store = Store::open(&dir.0, 1024, 4, 8).unwrap();
        let insert = |start: u32, end: u32| {
            let tx = store.db.begin_write().unwrap();
            {
                let mut table = tx.open_table(REPAIRS).unwrap();
                for i in start..end {
                    let mut key = [0; 32];
                    key[..4].copy_from_slice(&i.to_be_bytes());
                    let size = OBJECT_LIMIT as u64;
                    table.insert(&key, (size, &checksum(key, size))).unwrap();
                }
            }
            tx.commit().unwrap();
        };
        insert(0, 65_536);
        assert_eq!(
            snapshot(&store).counts(1, deadline(), |_| 0).unwrap(),
            [RepairCount {
                entries: 65_536,
                logical_bytes: 1 << 40
            }]
        );
        insert(65_536, 65_537);
        let error = snapshot(&store).counts(1, deadline(), |_| 0).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }

    #[test]
    fn repair_snapshot_does_not_hold_the_store_lock_and_stops_on_deadline() {
        use std::{
            sync::{RwLock, mpsc},
            thread,
        };

        let dir = Dir::new();
        let mut store = Store::open(&dir.0, 1024, 4, 8).unwrap();
        store.queue_repairs(&[([1; 32], 15)]).unwrap();
        let store = RwLock::new(store);
        let reader = store.read().unwrap().repair_reader().unwrap();
        let pending = reader.snapshot().unwrap();
        store
            .read()
            .unwrap()
            .confirm_repair_reader(&reader)
            .unwrap();
        let (scanning, entered) = mpsc::channel();
        let (resume, paused) = mpsc::channel();
        thread::scope(|scope| {
            let task = scope.spawn(move || {
                pending.counts(1, deadline(), |_| {
                    scanning.send(()).unwrap();
                    paused.recv_timeout(Duration::from_secs(5)).unwrap();
                    0
                })
            });
            entered.recv_timeout(Duration::from_secs(5)).unwrap();
            let written = store.try_write().unwrap().queue_repairs(&[([2; 32], 20)]);
            resume.send(()).unwrap();
            written.unwrap();
            assert_eq!(
                task.join().unwrap().unwrap(),
                [RepairCount {
                    entries: 1,
                    logical_bytes: 15
                }]
            );
        });
        let error = reader
            .snapshot()
            .unwrap()
            .counts(1, Instant::now(), |_| 0)
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::TimedOut);
        assert_eq!(
            snapshot(&store.read().unwrap())
                .counts(1, deadline(), |_| 0)
                .unwrap(),
            [RepairCount {
                entries: 2,
                logical_bytes: 35
            }]
        );
    }
}

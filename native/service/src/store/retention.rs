//! Volatile read popularity for an exclusively owned, audited store.
//! A caller must opt in before any automatic victim selection is possible.
use super::*;
use std::collections::{BTreeMap, VecDeque};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetentionPolicy {
    Fifo,
    SecondChance,
}

#[derive(Debug, PartialEq, Eq)]
pub struct RetentionResult {
    pub placement: Placement,
    pub attempts: u64,
    pub rotations: u64,
}

enum Attempt<'a> {
    Direct,
    RefusedSingleton,
    RefusedBatch(&'a [Key]),
}

/// A bounded queue containing every nonempty CAS object exactly once.
/// Only the writer changes membership. Readers can set one volatile bit.
pub struct RetainingStore {
    store: Store,
    policy: RetentionPolicy,
    queue: VecDeque<Key>,
    visited: BTreeMap<Key, AtomicBool>,
    reopen: bool,
    monitor: RetentionMonitor,
}

impl Store {
    /// Audit ownership with the trusted action decoder. Start all objects
    /// cold in digest order. No access history is persisted across restarts.
    pub fn into_retaining(
        self,
        decode: Decode,
        policy: RetentionPolicy,
    ) -> io::Result<RetainingStore> {
        self.into_retaining_after_audit(decode, policy, || {})
    }

    /// Observe the boundary between the required audit and cold queue rebuild.
    #[doc(hidden)]
    pub fn into_retaining_after_audit(
        mut self,
        decode: Decode,
        policy: RetentionPolicy,
        after_audit: impl FnOnce(),
    ) -> io::Result<RetainingStore> {
        self.enable_ownership_with_actions(decode)?;
        after_audit();
        // Every resident consumes a part. The audit caps max_parts at 262144.
        // Allocate once to keep queue growth out of the writer's critical path.
        let mut queue = VecDeque::with_capacity(self.max_objects.min(self.max_parts) as usize);
        let mut visited = BTreeMap::new();
        {
            let snapshot = self.index()?.begin_read().map_err(Error::other)?;
            let objects = snapshot.open_table(OBJECTS).map_err(Error::other)?;
            for row in objects.iter().map_err(Error::other)? {
                let (key, _) = row.map_err(Error::other)?;
                let key = *key.value();
                queue.push_back(key);
                visited.insert(key, AtomicBool::new(false));
            }
        }
        Ok(RetainingStore {
            store: self,
            policy,
            queue,
            visited,
            reopen: false,
            monitor: RetentionMonitor::default(),
        })
    }
}

impl RetainingStore {
    /// Limit optional grouping from the first flush, including after
    /// reopen. Charge complete inputs against the append allowance.
    /// Sharing and gaps may make separate turns conservative. The
    /// transactional admission checks remain authoritative.
    pub fn grouping_budget(&self) -> u64 {
        let Some(owners) = &self.store.owners else {
            return 0;
        };
        self.store
            .max_bytes
            .saturating_sub(self.store.payload.len())
            .saturating_sub(owners.action_bytes)
    }

    pub fn monitor(&self) -> RetentionMonitor {
        self.monitor.clone()
    }

    /// Inspect metadata or perform a read that does not contribute to popularity.
    pub fn store(&self) -> &Store {
        &self.store
    }

    pub fn get(&self, key: Key, size: u64) -> io::Result<Option<Vec<u8>>> {
        self.record_read(key, size, self.store.get(key, size)?)
    }

    pub fn get_range(
        &self,
        key: Key,
        size: u64,
        range: Range<usize>,
    ) -> io::Result<Option<Vec<u8>>> {
        self.record_read(key, size, self.store.get_range(key, size, range)?)
    }

    fn record_read(
        &self,
        key: Key,
        size: u64,
        data: Option<Vec<u8>>,
    ) -> io::Result<Option<Vec<u8>>> {
        if self.policy == RetentionPolicy::SecondChance && size != 0 && data.is_some() {
            // Popularity conveys no payload or publication state.
            let bit = self.visited.get(&key).ok_or_else(corrupt)?;
            if !bit.load(Ordering::Relaxed) {
                bit.store(true, Ordering::Relaxed);
            }
        }
        Ok(data)
    }

    /// A failed replacement may have committed its removal. Reopen before
    /// mutating again so the queue is rebuilt from the authoritative index.
    pub fn requires_reopen(&self) -> bool {
        self.reopen
    }

    fn ensure_ready(&self) -> io::Result<()> {
        if self.reopen {
            return Err(Error::other("reopen after a failed replacement"));
        }
        Ok(())
    }

    pub fn put_action(&mut self, key: Key, size: u64, data: &[u8]) -> io::Result<()> {
        self.ensure_ready()?;
        self.store.put_action(key, size, data)
    }

    fn register(&mut self, key: Key) {
        if let std::collections::btree_map::Entry::Vacant(entry) = self.visited.entry(key) {
            self.queue.push_back(key);
            entry.insert(AtomicBool::new(false));
        }
    }

    /// Keep the normal grouped commit, then retry only the first per-item
    /// capacity refusal. All successful keys in this flush remain protected.
    /// A retry error can follow a durable first pass. Such errors propagate
    /// to the whole caller, including filesystem StorageFull errors.
    pub fn put_batch(&mut self, items: &[(Key, &[u8])]) -> io::Result<Vec<io::Result<()>>> {
        self.ensure_ready()?;
        let mut results = self.store.put_batch(items)?;
        let retry = results.iter().position(|r| {
            r.as_ref()
                .is_err_and(|e| e.kind() == ErrorKind::StorageFull)
        });
        let mut counts = RetentionCounters::default();
        let mut protected = Vec::new();
        for (&(key, data), result) in items.iter().zip(&results) {
            match result {
                Ok(()) => counts.stored += 1,
                Err(e) if e.kind() == ErrorKind::StorageFull => counts.full += 1,
                Err(_) => counts.invalid += 1,
            }
            if result.is_ok() && !data.is_empty() {
                self.register(key);
                if retry.is_some() {
                    protected.push(key);
                }
            }
        }
        if let Some(i) = retry {
            // At most 4,096 keys, allocated only under pressure. Duplicates
            // protect a single resident regardless of submission order.
            protected.sort_unstable();
            protected.dedup();
            let (key, data) = items[i];
            // Replace the initial refusal with its final outcome exactly once.
            counts.full -= 1;
            let attempt = if items.len() == 1 {
                Attempt::RefusedSingleton
            } else {
                Attempt::RefusedBatch(&protected)
            };
            let (outcome, inspected) = self.place(key, data, attempt)?;
            counts.observe(&outcome, inspected);
            if outcome.placement != Placement::Full {
                results[i] = Ok(());
            }
        }
        self.monitor.add(counts);
        Ok(results)
    }

    /// Inspect at most eight entries, offering at most four distinct cold candidates.
    /// On Full the queue may advance, but the persisted store is unchanged.
    /// A replacement error requires reopening because removal may have committed.
    pub fn put(&mut self, key: Key, data: &[u8]) -> io::Result<RetentionResult> {
        self.ensure_ready()?;
        let (result, inspected) = self.place(key, data, Attempt::Direct)?;
        let mut counts = RetentionCounters::default();
        counts.observe(&result, inspected);
        self.monitor.add(counts);
        Ok(result)
    }

    fn place(
        &mut self,
        key: Key,
        data: &[u8],
        attempt: Attempt<'_>,
    ) -> io::Result<(RetentionResult, u64)> {
        let protected = match attempt {
            Attempt::RefusedBatch(keys) => keys,
            _ => &[],
        };
        let mut pending = None;
        let mut rotations = 0;
        let mut attempts = 0;
        let mut offered = [[0; 32]; 4];
        let mut inspected = 0;
        let limit = (self.queue.len() - protected.len()).min(offered.len()) as u64;
        let candidates = std::iter::from_fn(|| {
            if let Some(old) = pending.take() {
                self.queue.push_back(old);
            }
            while attempts < limit && inspected < 8 {
                let old = self.queue.pop_front()?;
                inspected += 1;
                if protected.binary_search(&old).is_ok()
                    || offered[..attempts as usize].contains(&old)
                {
                    // A rotated queue can revisit a rejected candidate in
                    // the same turn. Spend attempts only on distinct keys.
                    self.queue.push_back(old);
                    continue;
                }
                let bit = self
                    .visited
                    .get_mut(&old)
                    .expect("queued key has a popularity bit")
                    .get_mut();
                if std::mem::take(bit) {
                    self.queue.push_back(old);
                    rotations += 1;
                    continue;
                }
                offered[attempts as usize] = old;
                attempts += 1;
                pending = Some(old);
                return Some(old);
            }
            None
        });
        // Only a rejected singleton guarantees the first transaction
        // published no siblings. Batch admission never tries a tracked gap.
        let result = if matches!(attempt, Attempt::RefusedSingleton)
            && self.store.owners.as_ref().is_some_and(|o| o.gap.is_none())
        {
            self.store
                .replace_after_refusal(key, data, candidates, true)
        } else {
            self.store.put_with_coalescing(key, data, candidates)
        };
        let placement = match result {
            Ok(result) => result,
            Err(error) => {
                // No later mutation can rely on a queue whose last candidate
                // may have disappeared in a separate transaction.
                self.reopen = pending.is_some();
                return Err(error);
            }
        };
        match placement {
            Placement::Tail(old) | Placement::Gap(old) => {
                debug_assert_eq!(pending, Some(old));
                self.visited.remove(&old);
            }
            Placement::Full => {
                if let Some(old) = pending {
                    self.queue.push_back(old);
                }
            }
            Placement::Stored => {}
        }
        if !data.is_empty() && placement != Placement::Full {
            self.register(key);
        }
        Ok((
            RetentionResult {
                placement,
                attempts,
                rotations,
            },
            inspected,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::cas_dir::Dir;

    #[test]
    fn range_hits_record_the_resident_blob_only_under_second_chance() {
        let data = b"resident";
        let key = digest(data);
        let size = data.len() as u64;
        for policy in [RetentionPolicy::Fifo, RetentionPolicy::SecondChance] {
            let dir = Dir::new();
            let mut store = Store::open(&dir.0, 4096, 4, 8).unwrap();
            store.put(key, data).unwrap();
            let db = store.into_retaining(|_| unreachable!(), policy).unwrap();
            let visited = db.visited.get(&key).unwrap();
            assert_eq!(db.get_range(key, size + 1, 1..3).unwrap(), None);
            assert!(!visited.load(Ordering::Relaxed));
            assert_eq!(db.get_range(digest(b""), 0, 0..0).unwrap(), Some(vec![]));
            assert_eq!(
                db.get_range(key, size, 1..3).unwrap().as_deref(),
                Some(&data[1..3])
            );
            assert_eq!(
                visited.swap(false, Ordering::Relaxed),
                policy == RetentionPolicy::SecondChance
            );
            assert_eq!(
                db.get_range(key, size, data.len()..data.len()).unwrap(),
                Some(vec![])
            );
            assert_eq!(
                visited.load(Ordering::Relaxed),
                policy == RetentionPolicy::SecondChance
            );
        }
    }

    #[test]
    fn retention_startup_notifies_once_after_a_successful_audit() {
        let good = Dir::new();
        let mut store = Store::open(&good.0, 4096, 4, 8).unwrap();
        let data = b"resident";
        let key = digest(data);
        store.put(key, data).unwrap();
        let mut notified = 0;
        let ready = store
            .into_retaining_after_audit(|_| unreachable!(), RetentionPolicy::Fifo, || notified += 1)
            .unwrap();
        assert_eq!(notified, 1);
        assert_eq!(
            ready.get(key, data.len() as u64).unwrap().as_deref(),
            Some(data.as_slice())
        );

        let invalid = Dir::new();
        let store = Store::open(&invalid.0, 4096, 4, 262_145).unwrap();
        let result = store.into_retaining_after_audit(
            |_| unreachable!(),
            RetentionPolicy::Fifo,
            || panic!("failed audit reported completion"),
        );
        assert!(matches!(result, Err(e) if e.kind() == ErrorKind::InvalidInput));
    }
}

#[cfg(test)]
#[path = "retention/pressure_tests.rs"]
mod pressure_tests;

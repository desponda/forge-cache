//! Volatile read popularity for an exclusively owned, audited store.
//! A caller must opt in before any automatic victim selection is possible.
use super::*;
use std::collections::{BTreeMap, VecDeque};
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
    pressure_seen: bool,
    monitor: RetentionMonitor,
}

impl Store {
    /// Audit ownership with the trusted action decoder. Start all objects
    /// cold in digest order. No access history is persisted across restarts.
    pub fn into_retaining(
        mut self,
        decode: Decode,
        policy: RetentionPolicy,
    ) -> io::Result<RetainingStore> {
        self.enable_ownership_with_actions(decode)?;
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
            pressure_seen: false,
            monitor: RetentionMonitor::default(),
        })
    }
}

impl RetainingStore {
    /// Upper bound for optimistically combining independent RPCs. Once a
    /// replacement or refusal occurs, avoid giving several large puts a
    /// single replacement opportunity when the tail has little room.
    /// This hint ignores action bytes, sharing and gaps. It never admits data.
    pub fn grouping_budget(&self) -> u64 {
        if self.pressure_seen {
            self.store
                .max_bytes
                .saturating_sub(self.store.payload.len())
        } else {
            u64::MAX
        }
    }

    pub fn monitor(&self) -> RetentionMonitor {
        self.monitor.clone()
    }

    /// Inspect metadata or perform a read that does not contribute to popularity.
    pub fn store(&self) -> &Store {
        &self.store
    }

    pub fn get(&self, key: Key, size: u64) -> io::Result<Option<Vec<u8>>> {
        let data = self.store.get(key, size)?;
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
        self.record(counts);
        Ok(results)
    }

    /// Inspect at most eight entries, offering at most four cold candidates.
    /// On Full the queue may advance, but the persisted store is unchanged.
    /// A replacement error requires reopening because removal may have committed.
    pub fn put(&mut self, key: Key, data: &[u8]) -> io::Result<RetentionResult> {
        self.ensure_ready()?;
        let (result, inspected) = self.place(key, data, Attempt::Direct)?;
        let mut counts = RetentionCounters::default();
        counts.observe(&result, inspected);
        self.record(counts);
        Ok(result)
    }

    fn record(&mut self, counts: RetentionCounters) {
        // A retry can fill an existing gap while a sibling remains refused.
        // Observe the final outcomes of the entire flush.
        self.pressure_seen |= counts.full != 0 || counts.gap != 0 || counts.tail != 0;
        self.monitor.add(counts);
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
        let mut inspected = 0;
        let limit = (self.queue.len() - protected.len()).min(4) as u64;
        let candidates = std::iter::from_fn(|| {
            if let Some(old) = pending.take() {
                self.queue.push_back(old);
            }
            while attempts < limit && inspected < 8 {
                let old = self.queue.pop_front()?;
                inspected += 1;
                if protected.binary_search(&old).is_ok() {
                    // A flush pin is independent of the read popularity bit.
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

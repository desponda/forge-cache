//! Volatile direct output → action keys. Only checksummed, decoded results
//! enter this index. The adapter remains responsible for payload verification.
use super::*;
use std::collections::{BTreeMap, BTreeSet};

type Action = (Key, u64);
pub(super) type Decode = fn(&[u8]) -> io::Result<Vec<(Key, u64)>>;
const MAX_OUTPUTS: usize = 4098;
const MAX_FANOUT: usize = 4096;
const MAX_EDGES: usize = 262144;

pub(super) struct Dependencies {
    decode: Decode,
    // One ordered set avoids a separate tree allocation for every singleton.
    edges: BTreeSet<(Key, Action)>,
    counts: BTreeMap<Key, u32>,
}

pub(super) struct Change {
    action: Action,
    remove: Vec<Key>,
    add: Vec<Key>,
}

impl Dependencies {
    pub(super) fn new(decode: Decode) -> Self {
        Self {
            decode,
            edges: BTreeSet::new(),
            counts: BTreeMap::new(),
        }
    }

    pub(super) fn count(&self, key: &Key) -> u64 {
        u64::from(self.counts.get(key).copied().unwrap_or(0))
    }

    // Deduplicate exact pairs before lookup. Conflicting sizes must still fail.
    fn outputs(
        &self,
        objects: &impl ReadableTable<&'static Key, (u32, &'static [u8])>,
        data: &[u8],
    ) -> io::Result<BTreeSet<Key>> {
        let mut outputs = (self.decode)(data)?;
        if outputs.len() > MAX_OUTPUTS {
            return Err(full());
        }
        outputs.sort_unstable();
        outputs.dedup();
        let mut keys = BTreeSet::new();
        for (hash, size) in outputs {
            if size == 0 && hash == digest(&[]) {
                continue;
            }
            let row = objects
                .get(&hash)
                .map_err(Error::other)?
                .ok_or_else(corrupt)?;
            if size == 0 || u64::from(row.value().0) != size {
                return Err(corrupt());
            }
            keys.insert(hash);
        }
        Ok(keys)
    }

    pub(super) fn stage(
        &self,
        objects: &impl ReadableTable<&'static Key, (u32, &'static [u8])>,
        action: Action,
        old: Option<&[u8]>,
        data: &[u8],
    ) -> io::Result<Change> {
        let old = old
            .map(|v| self.outputs(objects, v))
            .transpose()?
            .unwrap_or_default();
        let new = self.outputs(objects, data)?;
        if old.iter().any(|k| !self.edges.contains(&(*k, action))) {
            return Err(corrupt());
        }
        let remove: Vec<_> = old.difference(&new).copied().collect();
        let add: Vec<_> = new.difference(&old).copied().collect();
        if self.edges.len() - remove.len() + add.len() > MAX_EDGES
            || add.iter().any(|k| self.count(k) >= MAX_FANOUT as u64)
        {
            return Err(full());
        }
        Ok(Change {
            action,
            remove,
            add,
        })
    }

    pub(super) fn apply(&mut self, change: Change) {
        for key in change.remove {
            assert!(self.edges.remove(&(key, change.action)));
            let count = self.counts.get_mut(&key).expect("staged dependency");
            *count -= 1;
            if *count == 0 {
                self.counts.remove(&key);
            }
        }
        for key in change.add {
            assert!(self.edges.insert((key, change.action)));
            *self.counts.entry(key).or_default() += 1;
        }
    }
}

#[cfg(test)]
mod tests;

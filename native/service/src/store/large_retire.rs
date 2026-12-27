//! An offline retirement holds both files exclusively across the catalog
//! barrier. No currently serving reader can span a change in reachability.
use super::{
    ACTIONS, CHUNKS, Key, LARGE_OBJECT_LIMIT, OBJECTS, OpenMode, Store, StoreFormat, USAGE,
    action_usage, corrupt, debt, large_recovery, member,
};
use forge_storage::segment::Location;
use redb::{Durability, ReadTransaction, ReadableTable, ReadableTableMetadata, TableHandle};
use std::{
    collections::HashSet,
    io::{self, Error, ErrorKind},
    ops::Range,
    path::Path,
};

pub(super) const MAX_PARTS: u64 = 262_144;
const BLOCK: u64 = 4096;

fn invalid() -> io::Error {
    Error::new(
        ErrorKind::InvalidInput,
        "expected a dedicated large CAS member and a sorted cohort of 1 to 16 exact items",
    )
}

// Reject roles we cannot prove free of additional references, even if
// their index happens to contain ordinary CAS tables as well.
fn check_tables(tx: &ReadTransaction) -> io::Result<()> {
    if tx
        .list_multimap_tables()
        .map_err(Error::other)?
        .next()
        .is_some()
    {
        return Err(invalid());
    }
    for table in tx.list_tables().map_err(Error::other)? {
        let name = table.name();
        if name == ACTIONS.name() {
            if !tx
                .open_table(ACTIONS)
                .map_err(Error::other)?
                .is_empty()
                .map_err(Error::other)?
            {
                return Err(invalid());
            }
        } else if name == debt::REPAIRS.name() {
            if !tx
                .open_table(debt::REPAIRS)
                .map_err(Error::other)?
                .is_empty()
                .map_err(Error::other)?
            {
                return Err(invalid());
            }
        } else if ![
            OBJECTS.name(),
            CHUNKS.name(),
            USAGE.name(),
            member::MEMBER.name(),
        ]
        .contains(&name)
        {
            return Err(invalid());
        }
    }
    let usage = tx.open_table(USAGE).map_err(Error::other)?;
    if action_usage(&usage)? != (0, 0)
        || usage.len().map_err(Error::other)?
            != 1 + u64::from(usage.get(1).map_err(Error::other)?.is_some())
    {
        return Err(invalid());
    }
    Ok(())
}

/// Reconstruct a single gap only from a fully authenticated, exclusively
/// opened revision. No online operation can turn live blocks into free ones.
pub(super) fn reopen(
    payload: &mut forge_storage::segment::Segment,
    tx: &ReadTransaction,
    parts: u64,
    end: u64,
) -> io::Result<Range<u64>> {
    check_tables(tx)?;
    let extents = large_recovery::validated_locations(payload, tx, parts, end, true)?;
    let mut best = 0..0;
    let mut previous = 0u64;
    for loc in extents {
        let start = previous
            .checked_next_multiple_of(BLOCK)
            .ok_or_else(corrupt)?;
        let stop = loc.offset / BLOCK * BLOCK;
        if stop.saturating_sub(start) > best.end - best.start {
            best = start..stop;
        }
        previous = loc.offset + u64::from(loc.len);
    }
    if payload.len() > end {
        payload.discard_unpublished_tail(end)?;
    }
    Ok(best)
}

/// A verified plan. Dropping it before apply leaves the files unchanged.
pub struct LargeRetirement {
    owner: Store,
    member: Key,
    objects: Vec<Key>,
    chunks: Vec<Location>,
    parts: u64,
    end: u64,
}

impl LargeRetirement {
    /// Verify the exact member and all live manifests. Never trim as a side
    /// effect of planning, including when an earlier operation left a tail.
    pub fn inspect(
        dir: &Path,
        member: Key,
        max_bytes: u64,
        max_objects: u64,
        max_parts: u64,
        items: &[(Key, u64)],
    ) -> io::Result<Self> {
        if member == [0; 32]
            || !(1..=16).contains(&items.len())
            || items
                .iter()
                .any(|&(_, n)| !(1..=LARGE_OBJECT_LIMIT as u64).contains(&n))
            || items.windows(2).any(|pair| pair[0].0 >= pair[1].0)
        {
            return Err(invalid());
        }
        for name in ["placement.v1", "members.v1"] {
            match dir.join(name).symlink_metadata() {
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(e),
                Ok(_) => return Err(invalid()),
            }
        }
        let owner = Store::open_mode(
            dir,
            max_bytes,
            max_objects,
            max_parts.min(MAX_PARTS),
            OpenMode::Retiring { expected: member },
            StoreFormat::Large,
            debt::Policy::Standard,
        )?;
        let tx = owner.index()?.begin_read().map_err(Error::other)?;
        check_tables(&tx)?;
        let usage = tx.open_table(USAGE).map_err(Error::other)?;
        let (parts, end) = usage
            .get(0)
            .map_err(Error::other)?
            .ok_or_else(corrupt)?
            .value();
        let sparse = member::sparse_large(&tx)?.is_some();
        let mut chunks =
            large_recovery::validated_locations(&owner.payload, &tx, parts, end, sparse)?;
        let table = tx.open_table(OBJECTS).map_err(Error::other)?;
        let mut objects = Vec::with_capacity(items.len());
        let mut live = HashSet::new();
        live.try_reserve(chunks.len()).map_err(Error::other)?;
        let mut kept = 0u64;
        for row in table.iter().map_err(Error::other)? {
            let (key, value) = row.map_err(Error::other)?;
            let (size, manifest) = value.value();
            let key = *key.value();
            if let Ok(i) = items.binary_search_by_key(&key, |item| item.0) {
                if u64::from(size) != items[i].1 {
                    return Err(invalid());
                }
                objects.push(key);
            } else {
                // The complete audit above checked every digest and boundary.
                let (keys, _) = manifest.as_chunks::<32>();
                kept = kept.checked_add(keys.len() as u64).ok_or_else(corrupt)?;
                live.extend(keys.iter().copied());
            }
        }
        let mut next = 0;
        chunks.retain(|loc| {
            if live.contains(&loc.digest) {
                next = loc.offset + u64::from(loc.len);
                false
            } else {
                true
            }
        });
        Ok(Self {
            owner,
            member,
            objects,
            chunks,
            parts: kept,
            end: next,
        })
    }

    /// Commit removal first. A failed or interrupted trim is retried by
    /// sparse reopen only after authenticating the surviving revision.
    pub fn apply(mut self) -> io::Result<(usize, u64)> {
        self.owner.payload.validate_for_maintenance()?;
        let trimmed = self
            .owner
            .payload
            .len()
            .checked_sub(self.end)
            .ok_or_else(corrupt)?;
        if !self.objects.is_empty() {
            let mut tx = self.owner.index()?.begin_write().map_err(Error::other)?;
            tx.set_durability(Durability::Immediate);
            member::stage_sparse_large(&tx, self.member)?;
            {
                let mut objects = tx.open_table(OBJECTS).map_err(Error::other)?;
                for key in &self.objects {
                    objects
                        .remove(key)
                        .map_err(Error::other)?
                        .ok_or_else(corrupt)?;
                }
                let mut chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
                for loc in &self.chunks {
                    let old = chunks
                        .remove(&loc.digest)
                        .map_err(Error::other)?
                        .ok_or_else(corrupt)?;
                    if old.value() != (loc.offset, loc.len) {
                        return Err(corrupt());
                    }
                }
                tx.open_table(USAGE)
                    .map_err(Error::other)?
                    .insert(0, (self.parts, self.end))
                    .map_err(Error::other)?;
            }
            self.owner.commit(tx)?;
        }
        if trimmed != 0 {
            self.owner.payload.discard_unpublished_tail(self.end)?;
        }
        Ok((self.objects.len(), trimmed))
    }
}

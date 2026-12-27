//! Integrity checks and capacity recovery. Never apply a report after releasing exclusive
//! ownership. A mutation must recheck the snapshot under the writer lock.
use super::*;
use std::collections::BTreeMap;

// Bound owner tracking and logical verification even with a larger Store limit.
pub(super) const MAX_ROWS: u64 = 262144;

#[derive(Debug)]
pub struct Audit {
    indexed_bytes: u64,
    gap: Option<(u64, u64)>,
    relocation: (Vec<(Location, u64)>, u64),
    pub parts: u64,
    pub end: u64,
    pub actions: u64,
    pub action_bytes: u64,
    pub victim: Option<Victim>,
}

#[derive(Debug)]
pub struct Victim {
    pub parts: u64,
    pub exclusive: Vec<Key>,
    pub remaining_end: u64,
}

impl Victim {
    fn exclusive_bytes(
        &self,
        chunks: &redb::ReadOnlyTable<&'static Key, (u64, u32)>,
    ) -> io::Result<u64> {
        let mut exclusive_bytes = 0;
        for hash in &self.exclusive {
            let (_, len) = chunks
                .get(hash)
                .map_err(Error::other)?
                .ok_or_else(corrupt)?
                .value();
            exclusive_bytes += u64::from(len);
        }
        Ok(exclusive_bytes)
    }
}

// The full audit proves each chunk has a unique end. Count repeated references,
// so removing one manifest never requires finding its other owners.
fn victim_plan(refs: &Extents, parts: &mut [(u64, Key, u32)]) -> io::Result<Victim> {
    parts.sort_unstable();
    let mut ends = refs.keys().rev().copied();
    let mut remaining_end = ends.next().unwrap_or(0);
    let mut exclusive = Vec::new();
    for group in parts.chunk_by(|a, b| a.0 == b.0).rev() {
        let (stop, key, len) = group[0];
        let extent = refs.get(&stop).ok_or_else(corrupt)?;
        extent.check(key, len)?;
        let count = extent.count as usize;
        if count < group.len() || group.last() != group.first() {
            return Err(corrupt());
        }
        if count == group.len() {
            exclusive.push(key);
            if stop == remaining_end {
                remaining_end = ends.next().unwrap_or(0);
            }
        }
    }
    exclusive.sort_unstable();
    Ok(Victim {
        parts: parts.len() as u64,
        exclusive,
        remaining_end,
    })
}

fn manifest_keys(size: usize, manifest: &[u8]) -> io::Result<&[Key]> {
    let (keys, extra) = manifest.as_chunks::<32>();
    if !(1..=OBJECT_LIMIT).contains(&size)
        || keys.is_empty()
        || !extra.is_empty()
        || keys.len() > size.div_ceil(16 << 10)
    {
        return Err(corrupt());
    }
    Ok(keys)
}

impl Store {
    pub(super) fn require_maintenance(&self) -> io::Result<()> {
        if self.format == StoreFormat::Large {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "maintenance requires a standard store",
            ));
        }
        Ok(())
    }

    // read_many checks every ordered chunk against its digest. Always recheck
    // the complete object and canonical boundaries before destructive maintenance.
    fn verified_locations(
        &self,
        key: Key,
        size: usize,
        keys: &[Key],
        chunks: &redb::ReadOnlyTable<&'static Key, (u64, u32)>,
    ) -> io::Result<Vec<Location>> {
        let mut locations = Vec::with_capacity(keys.len());
        for hash in keys {
            let (offset, len) = chunks
                .get(hash)
                .map_err(Error::other)?
                .ok_or_else(corrupt)?
                .value();
            locations.push(Location {
                offset,
                len,
                digest: *hash,
            });
        }
        let data = self.payload.read_many(&locations, size)?;
        if digest(&data) != key
            || split(&data)
                .map(|p| p.len())
                .ne(locations.iter().map(|l| l.len as usize))
        {
            return Err(corrupt());
        }
        Ok(locations)
    }

    pub fn audit(&self, victim: Option<Key>) -> io::Result<Audit> {
        self.audit_with_actions(victim, |_, _, _| Ok(()))
    }

    /// Stage dependency decisions from checksummed action bytes. Discard all
    /// decisions on error. Protobuf decoding belongs to the adapter.
    pub fn audit_with_actions(
        &self,
        victim: Option<Key>,
        visit: impl FnMut(Key, u64, &[u8]) -> io::Result<()>,
    ) -> io::Result<Audit> {
        self.audit_owners(victim, visit).map(|(report, _)| report)
    }

    fn maintenance_snapshot(&self) -> io::Result<redb::ReadTransaction> {
        use redb::TableHandle;

        self.require_maintenance()?;
        self.payload.validate_for_maintenance()?;
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        member::read_for(&tx, self.format)?;
        placement::read(&tx)?;
        if placement::replacement::state(&tx)?.active.is_some() {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "an unresolved mirror replacement fences maintenance",
            ));
        }
        debt::audit(&tx, self.repair_policy)?;
        let known = [
            OBJECTS.name(),
            CHUNKS.name(),
            USAGE.name(),
            ACTIONS.name(),
            member::MEMBER.name(),
            placement::RECEIPT.name(),
            placement::replacement::REPLACEMENTS.name(),
            placement::replacement::CANDIDATES.name(),
            debt::REPAIRS.name(),
        ];
        if tx
            .list_tables()
            .map_err(Error::other)?
            .any(|t| !known.contains(&t.name()))
            || tx
                .list_multimap_tables()
                .map_err(Error::other)?
                .next()
                .is_some()
        {
            return Err(corrupt());
        }
        Ok(tx)
    }

    fn audit_owners(
        &self,
        victim: Option<Key>,
        mut visit: impl FnMut(Key, u64, &[u8]) -> io::Result<()>,
    ) -> io::Result<(Audit, Extents)> {
        let tx = self.maintenance_snapshot()?;
        let usage = tx.open_table(USAGE).map_err(Error::other)?;
        let objects = tx.open_table(OBJECTS).map_err(Error::other)?;
        let chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
        let (parts, end) = usage
            .get(0)
            .map_err(Error::other)?
            .ok_or_else(corrupt)?
            .value();
        let (actions, action_bytes) = action_usage(&usage)?;
        let total = parts.checked_add(actions).ok_or_else(corrupt)?;
        if total > MAX_ROWS
            || total > self.max_parts
            || objects
                .len()
                .map_err(Error::other)?
                .checked_add(actions)
                .is_none_or(|n| n > self.max_objects)
            || self
                .payload
                .len()
                .checked_add(action_bytes)
                .is_none_or(|n| n > self.max_bytes)
        {
            return Err(full());
        }
        if usage.len().map_err(Error::other)?
            != 1 + u64::from(usage.get(1).map_err(Error::other)?.is_some())
            || end > self.payload.len()
            || chunks.len().map_err(Error::other)? > parts
            || objects.len().map_err(Error::other)? > parts
        {
            return Err(corrupt());
        }

        let mut refs = BTreeMap::new();
        let mut victim_parts = Vec::new();
        let mut left = parts;
        for row in objects.iter().map_err(Error::other)? {
            let (key, value) = row.map_err(Error::other)?;
            let (size, manifest) = value.value();
            let size = size as usize;
            let keys = manifest_keys(size, manifest)?;
            left = left.checked_sub(keys.len() as u64).ok_or_else(corrupt)?;
            let selected = Some(*key.value()) == victim;
            for loc in self.verified_locations(*key.value(), size, keys, &chunks)? {
                // read_many validated each end. The part budget bounds each count.
                let stop = loc.offset + u64::from(loc.len);
                let extent = refs.entry(stop).or_insert(Extent {
                    digest: loc.digest,
                    len: loc.len,
                    count: 0,
                });
                extent.check(loc.digest, loc.len)?;
                extent.count += 1;
                if selected {
                    victim_parts.push((stop, loc.digest, loc.len));
                }
            }
        }
        if left != 0 || refs.len() as u64 != chunks.len().map_err(Error::other)? {
            return Err(corrupt());
        }
        let mut ranges = Vec::with_capacity(refs.len());
        for row in chunks.iter().map_err(Error::other)? {
            let (key, value) = row.map_err(Error::other)?;
            let (offset, len) = value.value();
            if ranges.len() >= refs.len() {
                return Err(corrupt());
            }
            let stop = offset.checked_add(u64::from(len)).ok_or_else(corrupt)?;
            ranges.push((offset, stop, *key.value()));
            refs.get(&stop)
                .ok_or_else(corrupt)?
                .check(*key.value(), len)?;
        }
        ranges.sort_unstable();
        if ranges.len() != refs.len()
            || ranges.windows(2).any(|w| w[0].1 > w[1].0)
            || ranges.last().map_or(0, |r| r.1) != end
        {
            return Err(corrupt());
        }
        let mut bytes = 0u64;
        let mut rows = actions;
        match tx.open_table(ACTIONS) {
            Ok(table) => {
                if table.len().map_err(Error::other)? != actions {
                    return Err(corrupt());
                }
                for row in table.iter().map_err(Error::other)? {
                    let (key, value) = row.map_err(Error::other)?;
                    rows = rows.checked_sub(1).ok_or_else(corrupt)?;
                    let (hash, size) = key.value();
                    let (checksum, data) = value.value();
                    if data.len() > ACTION_LIMIT || action_digest(*hash, size, data) != *checksum {
                        return Err(corrupt());
                    }
                    bytes += data.len() as u64;
                    if bytes > action_bytes {
                        return Err(corrupt());
                    }
                    visit(*hash, size, data)?;
                }
            }
            Err(redb::TableError::TableDoesNotExist(_)) if actions == 0 => {}
            Err(redb::TableError::TableDoesNotExist(_)) => return Err(corrupt()),
            Err(e) => return Err(Error::other(e)),
        }
        if rows != 0 || bytes != action_bytes {
            return Err(corrupt());
        }
        let report = Audit {
            // Sorted and disjoint within the committed extent.
            indexed_bytes: ranges.iter().map(|(start, stop, _)| stop - start).sum(),
            relocation: plan(&ranges),
            gap: gaps(&ranges).max_by_key(|&(lo, hi)| (hi - lo, std::cmp::Reverse(lo))),
            parts,
            end,
            actions,
            action_bytes,
            victim: (!victim_parts.is_empty())
                .then(|| victim_plan(&refs, &mut victim_parts))
                .transpose()?,
        };
        Ok((report, refs))
    }

    /// Rebuild volatile counts under exclusive ownership from a full audit.
    pub fn enable_ownership(&mut self) -> io::Result<()> {
        self.rebuild_ownership(None)
    }

    /// Use the same deterministic decoder for rebuild and subsequent replacements.
    pub fn enable_ownership_with_actions(&mut self, decode: Decode) -> io::Result<()> {
        self.rebuild_ownership(Some(Dependencies::new(decode)))
    }

    fn rebuild_ownership(&mut self, mut actions: Option<Dependencies>) -> io::Result<()> {
        self.require_maintenance()?;
        self.owners = None;
        if self.max_parts > MAX_ROWS {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "ownership part limit exceeded",
            ));
        }
        let (audit, refs) = if let Some(index) = &mut actions {
            let snapshot = self.index()?.begin_read().map_err(Error::other)?;
            let objects = snapshot.open_table(OBJECTS).map_err(Error::other)?;
            self.audit_owners(None, |key, size, data| {
                let change = index.stage(&objects, (key, size), None, data)?;
                index.apply(change);
                Ok(())
            })?
        } else {
            self.audit_owners(None, |_, _, _| Ok(()))?
        };
        self.indexed_bytes = Some(audit.indexed_bytes);
        self.owners = Some(Box::new(Owners {
            action_bytes: audit.action_bytes,
            parts: audit.parts,
            gap: audit.gap,
            refs,
            actions,
        }));
        Ok(())
    }

    /// Inspect one manifest using the audited end offsets. No payload reads.
    pub fn ownership(&self, key: Key) -> io::Result<Option<Ownership>> {
        let owners = self.owners.as_ref().ok_or(ErrorKind::Unsupported)?;
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        let objects = tx.open_table(OBJECTS).map_err(Error::other)?;
        let Some(row) = objects.get(&key).map_err(Error::other)? else {
            return Ok(None);
        };
        let (size, manifest) = row.value();
        let keys = manifest_keys(size as usize, manifest)?;
        let chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
        let mut parts = Vec::with_capacity(keys.len());
        let mut left = size;
        for hash in keys {
            let (offset, len) = chunks
                .get(hash)
                .map_err(Error::other)?
                .ok_or_else(corrupt)?
                .value();
            let end = offset.checked_add(u64::from(len)).ok_or_else(corrupt)?;
            if !(1..=256 << 10).contains(&len) || end > self.payload.len() {
                return Err(corrupt());
            }
            left = left.checked_sub(len).ok_or_else(corrupt)?;
            parts.push((end, *hash, len));
        }
        if left != 0 {
            return Err(corrupt());
        }
        let victim = victim_plan(&owners.refs, &mut parts)?;
        let exclusive_bytes = victim.exclusive_bytes(&chunks)?;
        Ok(Some(Ownership {
            parts: victim.parts,
            exclusive_chunks: victim.exclusive.len() as u64,
            exclusive_bytes,
            dependent_actions: owners.actions.as_ref().map(|index| index.count(&key)),
        }))
    }
}

/// Offline estimate from a fresh audit. No authority to delete or truncate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EvictionPreview {
    /// Ordered manifest references, including repeats.
    pub parts: u64,
    pub exclusive_chunks: u64,
    /// Distinct chunks losing their final reference, including interior extents.
    pub exclusive_bytes: u64,
    pub invalidations: u64,
    /// Encoded action results removed from the logical quota.
    pub action_bytes: u64,
    /// Segment truncation, including exposed gaps and any unpublished suffix.
    pub reclaimable_bytes: u64,
}

struct EvictionPlan {
    victim: Victim,
    doomed: Vec<(Key, u64)>,
    action_bytes: u64,
    remaining_parts: u64,
    remaining_actions: (u64, u64),
}

#[derive(Debug)]
struct Eviction {
    pub invalidations: u64,
    pub remaining_end: u64,
}

impl Store {
    /// Re-audit after any interrupted eviction. Never use an end supplied by a caller.
    pub fn trim(&mut self) -> io::Result<u64> {
        let end = self.audit(None)?.end;
        self.payload.discard_unpublished_tail(end)
    }

    /// Trim a dedicated standard CAS after tracked removal. Requires the
    /// ownership audit from this locked Store session, with action tracking
    /// enabled. Recheck the current extent index without reading payloads.
    /// This reuses the prior integrity audit and does not replace a scrub.
    pub fn trim_tracked_dedicated_cas(&mut self) -> io::Result<u64> {
        if self.format != StoreFormat::Standard {
            return Err(ErrorKind::Unsupported.into());
        }
        let owners = self
            .owners
            .as_ref()
            .filter(|owners| owners.actions.is_some())
            .ok_or(ErrorKind::Unsupported)?;
        let tx = self.maintenance_snapshot()?;
        let usage = tx.open_table(USAGE).map_err(Error::other)?;
        let (parts, end) = usage
            .get(0)
            .map_err(Error::other)?
            .ok_or_else(corrupt)?
            .value();
        let actions = match tx.open_table(ACTIONS) {
            Ok(table) => table.len().map_err(Error::other)?,
            Err(redb::TableError::TableDoesNotExist(_)) => 0,
            Err(error) => return Err(Error::other(error)),
        };
        let chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
        let objects = tx.open_table(OBJECTS).map_err(Error::other)?;
        let count = objects.len().map_err(Error::other)?;
        let segment_len = self.payload.len();
        if actions != 0
            || action_usage(&usage)? != (0, 0)
            || usage.len().map_err(Error::other)?
                != 1 + u64::from(usage.get(1).map_err(Error::other)?.is_some())
            || parts != owners.parts
            || parts > MAX_ROWS.min(self.max_parts)
            || count > parts.min(self.max_objects)
            || chunks.len().map_err(Error::other)? != owners.refs.len() as u64
            || end != owners.refs.last_key_value().map_or(0, |(&stop, _)| stop)
            || end > segment_len
            || segment_len > self.max_bytes
        {
            return Err(corrupt());
        }

        // Do not authorize a truncate from the cached end and table count
        // alone. Even a same-count row change can redirect a live chunk.
        let mut indexed = 0u64;
        for row in chunks.iter().map_err(Error::other)? {
            let (key, extent) = row.map_err(Error::other)?;
            let (offset, len) = extent.value();
            let stop = offset.checked_add(u64::from(len)).ok_or_else(corrupt)?;
            owners
                .refs
                .get(&stop)
                .ok_or_else(corrupt)?
                .check(*key.value(), len)?;
            indexed += u64::from(len);
        }
        if self.indexed_bytes != Some(indexed) || indexed > end {
            return Err(corrupt());
        }
        drop((objects, chunks, usage, tx));
        self.payload.discard_unpublished_tail(end)
    }

    /// Offline only, on a freshly opened authoritative store. A trusted adapter
    /// must preflight and decode every supported output, including stdout/stderr.
    /// Close and reopen on any error. Never trim from a saved report.
    pub fn evict(
        &mut self,
        key: Key,
        dependencies: impl FnMut(&[u8]) -> io::Result<Vec<(Key, u64)>>,
    ) -> io::Result<Option<(u64, u64)>> {
        let Some(e) = self.evict_metadata(key, dependencies)? else {
            return Ok(None);
        };
        let reclaimed = self.payload.discard_unpublished_tail(e.remaining_end)?;
        Ok(Some((e.invalidations, reclaimed)))
    }

    /// Read-only, with the same offline ownership and dependency contract as [Self::evict].
    pub fn preview_eviction(
        &self,
        key: Key,
        dependencies: impl FnMut(&[u8]) -> io::Result<Vec<(Key, u64)>>,
    ) -> io::Result<Option<EvictionPreview>> {
        let Some(plan) = self.plan_eviction(key, dependencies)? else {
            return Ok(None);
        };
        let snapshot = self.index()?.begin_read().map_err(Error::other)?;
        let chunks = snapshot.open_table(CHUNKS).map_err(Error::other)?;
        let exclusive_bytes = plan.victim.exclusive_bytes(&chunks)?;
        Ok(Some(EvictionPreview {
            parts: plan.victim.parts,
            exclusive_chunks: plan.victim.exclusive.len() as u64,
            exclusive_bytes,
            invalidations: plan.doomed.len() as u64,
            action_bytes: plan.action_bytes,
            reclaimable_bytes: self.payload.len() - plan.victim.remaining_end,
        }))
    }

    // The private redb handle and segment lock exclude cooperating writers
    // throughout planning and the caller's subsequent reads or commit.
    fn plan_eviction(
        &self,
        key: Key,
        mut dependencies: impl FnMut(&[u8]) -> io::Result<Vec<(Key, u64)>>,
    ) -> io::Result<Option<EvictionPlan>> {
        let mut doomed = Vec::new();
        let mut bytes = 0u64;
        let mut budget = MAX_ROWS;
        let snapshot = self.index()?.begin_read().map_err(Error::other)?;
        let objects = snapshot.open_table(OBJECTS).map_err(Error::other)?;
        let report = self.audit_with_actions(Some(key), |action, size, data| {
            let outputs = dependencies(data)?;
            if outputs.len() > 4098 {
                return Err(corrupt());
            }
            budget = budget.checked_sub(outputs.len() as u64).ok_or_else(full)?;
            let mut affected = false;
            for (hash, len) in outputs {
                if len == 0 && hash == digest(&[]) {
                    continue;
                }
                if objects
                    .get(&hash)
                    .map_err(Error::other)?
                    .is_none_or(|row| u64::from(row.value().0) != len)
                {
                    return Err(corrupt());
                }
                affected |= hash == key;
            }
            if affected {
                doomed.push((action, size));
                bytes += data.len() as u64;
            }
            Ok(())
        })?;
        Ok(report.victim.map(|victim| EvictionPlan {
            remaining_parts: report.parts - victim.parts,
            remaining_actions: (
                report.actions - doomed.len() as u64,
                report.action_bytes - bytes,
            ),
            victim,
            doomed,
            action_bytes: bytes,
        }))
    }

    fn evict_metadata(
        &mut self,
        key: Key,
        dependencies: impl FnMut(&[u8]) -> io::Result<Vec<(Key, u64)>>,
    ) -> io::Result<Option<Eviction>> {
        let Some(plan) = self.plan_eviction(key, dependencies)? else {
            return Ok(None);
        };
        let invalidations = plan.doomed.len() as u64;
        let remaining_end = plan.victim.remaining_end;
        let (tx, removed) = self.stage_eviction(key, plan)?;
        let indexed = self.indexed_bytes.take();
        self.owners = None;
        self.commit(tx)?;
        self.indexed_bytes = indexed.and_then(|n| n.checked_sub(removed));
        Ok(Some(Eviction {
            invalidations,
            remaining_end,
        }))
    }

    fn stage_eviction(
        &mut self,
        key: Key,
        plan: EvictionPlan,
    ) -> io::Result<(redb::WriteTransaction, u64)> {
        self.index_mutation(|store| store.write_eviction_rows(key, plan))
    }

    fn write_eviction_rows(
        &self,
        key: Key,
        plan: EvictionPlan,
    ) -> io::Result<(redb::WriteTransaction, u64)> {
        let mut removed = 0u64;
        let mut tx = self.index()?.begin_write().map_err(Error::other)?;
        tx.set_durability(Durability::Immediate);
        tx.set_two_phase_commit(true);
        {
            tx.open_table(OBJECTS)
                .map_err(Error::other)?
                .remove(&key)
                .map_err(Error::other)?
                .ok_or_else(corrupt)?;
            let mut chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
            for hash in plan.victim.exclusive {
                let (_, len) = chunks
                    .remove(&hash)
                    .map_err(Error::other)?
                    .ok_or_else(corrupt)?
                    .value();
                removed += u64::from(len);
            }
            let mut usage = tx.open_table(USAGE).map_err(Error::other)?;
            usage
                .insert(0, (plan.remaining_parts, plan.victim.remaining_end))
                .map_err(Error::other)?;
            if !plan.doomed.is_empty() {
                let mut actions = tx.open_table(ACTIONS).map_err(Error::other)?;
                for (action, size) in plan.doomed {
                    actions
                        .remove((&action, size))
                        .map_err(Error::other)?
                        .ok_or_else(corrupt)?;
                }
                usage
                    .insert(1, plan.remaining_actions)
                    .map_err(Error::other)?;
            }
        }
        Ok((tx, removed))
    }
}

#[path = "tracked_eviction.rs"]
mod tracked_eviction;

fn whole_blocks(start: u64, end: u64) -> Option<(u64, u64)> {
    let lo = start.checked_next_multiple_of(4096)?;
    let hi = end / 4096 * 4096;
    (lo < hi).then_some((lo, hi))
}

fn gaps(ranges: &[(u64, u64, Key)]) -> impl Iterator<Item = (u64, u64)> {
    let mut prev = 0u64;
    ranges.iter().filter_map(move |&(start, end, _)| {
        let gap = whole_blocks(prev, start);
        prev = end;
        gap
    })
}

// Consume only whole free 4 KiB blocks in the first 64 gaps. Destinations
// stay below the entire source suffix. No chained moves or partial chunks.
fn plan(ranges: &[(u64, u64, Key)]) -> (Vec<(Location, u64)>, u64) {
    let mut holes: Vec<_> = gaps(ranges).take(64).collect();
    let mut moves = Vec::new();
    let mut budget = 4u64 << 20;
    let mut occupied = 0;
    let mut moved_end = 0;
    for &(offset, end, digest) in ranges.iter().rev().take(64) {
        let len = end - offset;
        let padded = len.next_multiple_of(4096);
        if len > budget || occupied > offset {
            break;
        }
        let Some((lo, _)) = holes
            .iter_mut()
            .find(|&&mut (lo, hi)| hi.min(offset).saturating_sub(lo) >= padded)
        else {
            break;
        };
        moves.push((
            Location {
                offset,
                len: len as u32,
                digest,
            },
            *lo,
        ));
        moved_end = moved_end.max(*lo + len);
        *lo += padded;
        occupied = occupied.max(*lo);
        budget -= len;
    }
    let end = ranges[..ranges.len() - moves.len()]
        .last()
        .map_or(0, |r| r.1);
    (moves, end.max(moved_end))
}

impl Store {
    /// One bounded offline pass. Consumes ownership so any uncertain commit
    /// requires reopening before any further maintenance or admission.
    pub fn compact(self) -> io::Result<(u64, u64)> {
        self.compact_inner(|_| Ok(()))
    }

    fn compact_inner(
        mut self,
        mut checkpoint: impl FnMut(bool) -> io::Result<()>,
    ) -> io::Result<(u64, u64)> {
        let report = self.audit(None)?;
        let (moves, end) = report.relocation;
        if moves.is_empty() {
            return Ok((0, 0));
        }
        let moved = moves.iter().map(|(src, _)| u64::from(src.len)).sum();
        let tx = self.index_mutation(|store| {
            let mut tx = store.index()?.begin_write().map_err(Error::other)?;
            tx.set_durability(Durability::Immediate);
            tx.set_two_phase_commit(true);
            {
                let mut chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
                for (src, dest) in &moves {
                    let old = chunks
                        .insert(&src.digest, (*dest, src.len))
                        .map_err(Error::other)?
                        .ok_or_else(corrupt)?;
                    if old.value() != (src.offset, src.len) {
                        return Err(corrupt());
                    }
                }
                let mut usage = tx.open_table(USAGE).map_err(Error::other)?;
                if usage
                    .insert(0, (report.parts, end))
                    .map_err(Error::other)?
                    .ok_or_else(corrupt)?
                    .value()
                    != (report.parts, report.end)
                {
                    return Err(corrupt());
                }
            }
            Ok(tx)
        })?;
        self.payload.copy_to_verified_gaps(&moves)?;
        checkpoint(false)?;
        self.commit(tx)?;
        checkpoint(true)?;
        Ok((moved, self.payload.discard_unpublished_tail(end)?))
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;

#[cfg(test)]
#[path = "tests/tracked_trim.rs"]
mod tracked_trim;

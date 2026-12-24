use super::*;

#[path = "admission.rs"]
mod admission;
use admission::Demand;

enum Target<'a> {
    Admission(&'a Demand, bool),
    Historical,
    Tail,
    Gap,
}

// The startup audit establishes disjoint extents. Only bytes losing their
// last reference in this commit are candidates. Never bridge an unknown hole
// or shared chunk. A repeated reference contributes its physical range once.
fn released_gap(
    mut locations: Vec<Location>,
    exclusive: &[Key],
    mut cursor: Option<(u64, u64)>,
) -> Option<(u64, u64)> {
    locations.retain(|loc| exclusive.binary_search(&loc.digest).is_ok());
    locations.sort_unstable_by_key(|loc| loc.offset);
    locations.dedup_by_key(|loc| loc.offset);
    let runs = locations.chunk_by(|a, b| a.offset + u64::from(a.len) == b.offset);
    let rank = |(lo, hi): (u64, u64)| (hi - lo, std::cmp::Reverse(lo));
    let mut best = None;
    for run in runs {
        let last = &run[run.len() - 1];
        let Some((lo, hi)) = whole_blocks(run[0].offset, last.offset + u64::from(last.len)) else {
            continue;
        };
        // Disjoint runs can touch the cursor on either side. Round
        // each run inward first to exclude partially reserved blocks.
        if let Some((start, stop)) = &mut cursor {
            if hi == *start {
                *start = lo;
            } else if lo == *stop {
                *stop = hi;
            }
        }
        if best.is_none_or(|old| rank((lo, hi)) > rank(old)) {
            best = Some((lo, hi));
        }
    }
    best.into_iter()
        .chain(cursor)
        .max_by_key(|&span| rank(span))
}

impl Store {
    /// Evict one explicitly chosen blob only if its removal frees at least
    /// min_bytes at the tail. Requires exclusive ownership and complete action
    /// tracking from a trusted decoder. Reopen after a commit or trim error.
    pub fn evict_tail(&mut self, key: Key, min_bytes: u64) -> io::Result<Option<u64>> {
        self.evict_tracked(key, min_bytes, Target::Tail)
            .map(|r| r.map(|(bytes, _)| bytes))
    }

    /// Remove a selected interior blob only if its exclusive chunks create
    /// a new whole-block span suitable for put_reusing_gap. Returns the size
    /// of the largest such span. The same ownership and recovery rules as
    /// evict_tail apply. Hold exclusive access across eviction and reuse.
    pub fn evict_for_gap(&mut self, key: Key, min_bytes: u64) -> io::Result<Option<u64>> {
        if min_bytes > 4 << 20 {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.evict_tracked(key, min_bytes, Target::Gap)
            .map(|r| r.map(|(bytes, _)| bytes))
    }

    /// Retire one verified historical manifest under exclusive ownership.
    /// Requires audited action tracking and a dedicated CAS. Never trim the
    /// segment here, even if the last reference was at the published end.
    pub fn remove_dedicated_cas(&mut self, key: Key) -> io::Result<bool> {
        self.evict_tracked(key, 1, Target::Historical)
            .map(|r| r.is_some())
    }

    fn evict_tracked(
        &mut self,
        key: Key,
        min_bytes: u64,
        target: Target<'_>,
    ) -> io::Result<Option<(u64, Placement)>> {
        if min_bytes == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        let owners = self.owners.as_ref().ok_or(ErrorKind::Unsupported)?;
        let dependents = owners.actions.as_ref().ok_or(ErrorKind::Unsupported)?;
        self.payload.validate_for_maintenance()?;
        if dependents.count(&key) != 0
            || (matches!(target, Target::Gap)
                && owners.gap.is_some_and(|(lo, hi)| hi - lo >= min_bytes))
        {
            return Ok(None);
        }

        let snapshot = self.index()?.begin_read().map_err(Error::other)?;
        let usage = snapshot.open_table(USAGE).map_err(Error::other)?;
        let (parts, end) = usage
            .get(0)
            .map_err(Error::other)?
            .ok_or_else(corrupt)?
            .value();
        let remaining_actions = action_usage(&usage)?;
        let (actions, action_bytes) = remaining_actions;
        let action_rows = match snapshot.open_table(ACTIONS) {
            Ok(table) => table.len().map_err(Error::other)?,
            Err(redb::TableError::TableDoesNotExist(_)) => 0,
            Err(e) => return Err(Error::other(e)),
        };
        let chunks = snapshot.open_table(CHUNKS).map_err(Error::other)?;
        let objects = snapshot.open_table(OBJECTS).map_err(Error::other)?;
        let indexed = self.indexed_bytes.ok_or_else(corrupt)?;
        let object_count = objects.len().map_err(Error::other)?;
        if parts != owners.parts
            || actions != action_rows
            || actions > self.max_parts.saturating_sub(parts)
            || object_count
                .checked_add(actions)
                .is_none_or(|n| n > self.max_objects)
            || action_bytes > self.max_bytes.saturating_sub(self.payload.len())
            || chunks.len().map_err(Error::other)? != owners.refs.len() as u64
            || object_count > parts
            || end != owners.refs.keys().next_back().copied().unwrap_or(0)
            || indexed > end
            || end > self.payload.len()
        {
            return Err(corrupt());
        }
        let historical = matches!(target, Target::Historical);
        if historical && actions != 0 {
            return Err(corrupt());
        }
        // A pre-existing unpublished suffix must be recovered separately.
        if !historical && end != self.payload.len() {
            return Ok(None);
        }
        let Some(row) = objects.get(&key).map_err(Error::other)? else {
            return Ok(None);
        };
        let (size, manifest) = row.value();
        let keys = manifest_keys(size as usize, manifest)?;
        let locations = self.verified_locations(key, size as usize, keys, &chunks)?;
        let mut references: Vec<_> = locations
            .iter()
            .map(|loc| (loc.offset + u64::from(loc.len), loc.digest, loc.len))
            .collect();
        let victim = victim_plan(&owners.refs, &mut references)?;
        let remaining_end = victim.remaining_end;
        let remaining_parts = parts.checked_sub(victim.parts).ok_or_else(corrupt)?;
        let needed = if let Target::Admission(demand, _) = target {
            let free_parts = self.max_parts - actions - remaining_parts;
            let Some(bytes) = demand.after_removal(&victim, free_parts) else {
                return Ok(None);
            };
            bytes
        } else {
            min_bytes
        };
        // A reservation may use either release, but never combines holes
        // or counts space that was already available at the tail.
        let gap = if historical {
            // No physical reuse is authorized by a placement change.
            None
        } else if end == remaining_end {
            if matches!(target, Target::Tail) {
                return Ok(None);
            }
            let cursor = if matches!(target, Target::Admission(_, true)) {
                owners.gap
            } else {
                None
            };
            let gap = released_gap(locations, &victim.exclusive, cursor);
            if gap.is_none_or(|(lo, hi)| hi - lo < needed) {
                return Ok(None);
            }
            gap
        } else {
            if matches!(target, Target::Gap)
                || end.checked_sub(remaining_end).ok_or_else(corrupt)? < needed
            {
                return Ok(None);
            }
            None
        };
        let plan = EvictionPlan {
            victim,
            remaining_parts,
            remaining_actions,
            action_bytes: 0,
            doomed: Vec::new(),
        };
        let (tx, removed) = self.stage_eviction(key, plan)?;
        let remaining_bytes = indexed
            .checked_sub(removed)
            .filter(|&n| n <= remaining_end)
            .ok_or_else(corrupt)?;

        // A failed commit may have published either revision. Invalidate
        // volatile state first and leave the old payload intact on error.
        let mut owners = self.owners.take().unwrap();
        self.indexed_bytes = None;
        self.commit(tx)?;
        owners.gap = gap;
        owners.parts = remaining_parts;
        for (stop, _, _) in references {
            let extent = owners
                .refs
                .get_mut(&stop)
                .expect("validated by victim_plan");
            extent.count -= 1;
            if extent.count == 0 {
                owners.refs.remove(&stop);
            }
        }
        let freed = match gap {
            None if historical => 0,
            Some((lo, hi)) => hi - lo,
            None => self.payload.discard_unpublished_tail(remaining_end)?,
        };
        self.indexed_bytes = Some(remaining_bytes);
        self.owners = Some(owners);
        Ok(Some((
            freed,
            if gap.is_some() {
                Placement::Gap(key)
            } else {
                Placement::Tail(key)
            },
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exclusive_half_blocks_match_a_bitmap_in_reverse_manifest_order() {
        // Each bit represents a 2 KiB extent. The oracle uses pairs of bits
        // instead of calculating the alignment of contiguous chunk runs.
        for bits in 0u16..1024 {
            let mut exclusive = Vec::new();
            let mut locations = Vec::new();
            for i in 0..10u8 {
                let digest = [i; 32];
                if bits & (1 << i) != 0 {
                    exclusive.push(digest);
                }
                let loc = Location {
                    offset: u64::from(i) * 2048,
                    len: 2048,
                    digest,
                };
                locations.push(loc.clone());
                locations.push(loc);
            }
            locations.reverse();
            let mut best = 0;
            let mut stop = 0;
            let mut run = 0;
            for block in 0..5 {
                if bits >> (block * 2) & 3 == 3 {
                    run += 1;
                    if run > best {
                        best = run;
                        stop = block + 1;
                    }
                } else {
                    run = 0;
                }
            }
            assert_eq!(
                released_gap(locations, &exclusive, None),
                (best > 0).then_some(((stop - best) * 4096, stop * 4096)),
                "bitmap {bits:010b}"
            );
        }
    }
    #[test]
    fn cursor_and_exclusive_runs_match_whole_block_union() {
        // Six blocks. Enumerate all cursor intervals and every remaining
        // block's ownership. Compare against all subranges of a bitmap.
        for start in 0..6 {
            for stop in start + 1..=6 {
                for mask in 0..64 {
                    let mut locations = Vec::new();
                    let mut free = [false; 6];
                    for (i, block) in free.iter_mut().enumerate() {
                        if (start..stop).contains(&i) {
                            *block = true;
                        } else if mask & (1 << i) != 0 {
                            *block = true;
                            locations.push(Location {
                                offset: i as u64 * 4096,
                                len: 4096,
                                digest: [1; 32],
                            });
                        }
                    }
                    let mut expected = None;
                    for len in (1..=6).rev() {
                        if let Some(i) = free.windows(len).position(|w| w.iter().all(|&b| b)) {
                            expected = Some((i as u64 * 4096, (i + len) as u64 * 4096));
                            break;
                        }
                    }
                    let cursor = Some((start as u64 * 4096, stop as u64 * 4096));
                    assert_eq!(released_gap(locations, &[[1; 32]], cursor), expected);
                }
            }
        }
    }
}

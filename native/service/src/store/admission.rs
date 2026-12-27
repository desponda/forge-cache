use super::*;

// Demand needs chunk hashes even if every candidate is refused. Defer the
// refill's whole-object check until a candidate actually frees space.
struct Refill<'a> {
    object: (Key, &'a [u8]),
    chunks: Vec<(Key, &'a [u8])>,
}

impl Input for Refill<'_> {
    fn object(&self) -> (Key, &[u8]) {
        self.object
    }
    fn valid(&self) -> bool {
        self.object.valid()
    }
    fn chunks(&self) -> impl Iterator<Item = (Key, &[u8])> {
        self.chunks.iter().copied()
    }
}

#[derive(Default)]
pub(super) struct Demand {
    parts: u64,
    missing: u64,
    chunks: usize,
    reused: BTreeMap<Key, u64>,
    // Unique chunks in manifest order for the disposable placement
    // preview. A victim may own the last reference to an incoming chunk.
    ordered: Vec<(Key, u64)>,
}

impl Demand {
    pub(super) fn fits_released_gap(
        &self,
        victim: &Victim,
        gap: Option<(u64, u64)>,
        append: u64,
        needed: u64,
    ) -> bool {
        gap_reuse::split_refill(
            gap,
            append,
            needed,
            self.ordered.iter().filter_map(|(hash, len)| {
                (!self.reused.contains_key(hash) || victim.exclusive.binary_search(hash).is_ok())
                    .then_some(*len)
            }),
        )
        .is_some()
    }

    // A chunk already in the store can become missing when the selected
    // object leaves. Count distinct payloads once and ordered parts in full.
    pub(super) fn after_removal(&self, victim: &Victim, free_parts: u64) -> Option<u64> {
        if self.parts > free_parts {
            return None;
        }
        let mut bytes = self.missing;
        let mut chunks = self.chunks;
        for hash in &victim.exclusive {
            if let Some(len) = self.reused.get(hash) {
                chunks += 1;
                bytes += len;
            }
        }
        (chunks <= 64).then_some(bytes)
    }
}

impl Store {
    fn replacement_demand(&self, input: &mut Refill<'_>) -> io::Result<Option<Demand>> {
        let owners = self.owners.as_ref().ok_or(ErrorKind::Unsupported)?;
        owners.actions.as_ref().ok_or(ErrorKind::Unsupported)?;
        let snapshot = self.index()?.begin_read().map_err(Error::other)?;
        let chunks = snapshot.open_table(CHUNKS).map_err(Error::other)?;
        let usage = snapshot.open_table(USAGE).map_err(Error::other)?;
        let (_, action_bytes) = action_usage(&usage)?;
        let mut demand = Demand::default();
        let mut seen = HashSet::new();
        for part in split(input.object.1) {
            let hash = digest(part);
            #[cfg(test)]
            self.input_work.chunk(part.len(), true);
            input.chunks.push((hash, part));
            demand.parts += 1;
            if !seen.insert(hash) {
                continue;
            }
            if self.format == StoreFormat::Disposable {
                demand.ordered.push((hash, part.len() as u64));
            }
            if let Some(row) = chunks.get(&hash).map_err(Error::other)? {
                self.verify_reused(hash, part, row.value())?;
                demand.reused.insert(hash, part.len() as u64);
            } else {
                demand.missing += part.len() as u64;
                demand.chunks += 1;
            }
        }
        // Ordinary volumes never sacrifice an object just for metadata.
        // A typed one-copy volume can spend an object or part slot, but
        // only after an item-level refusal and a complete demand check.
        let append = self
            .max_bytes
            .saturating_sub(action_bytes)
            .saturating_sub(self.payload.len());
        if demand.chunks > 64 {
            return Ok(None);
        }
        if self.format == StoreFormat::Disposable {
            if demand.missing <= append
                || owners.gap.is_some_and(|(lo, hi)| hi - lo >= demand.missing)
            {
                let objects = snapshot.open_table(OBJECTS).map_err(Error::other)?;
                if objects.len().map_err(Error::other)? < self.max_objects
                    && demand.parts <= self.max_parts.saturating_sub(owners.parts)
                {
                    return Ok(None);
                }
            }
        } else if demand.missing <= append
            || owners.gap.is_some_and(|(lo, hi)| hi - lo >= demand.missing)
        {
            return Ok(None);
        }
        Ok(Some(demand))
    }

    /// Try normal placement first. On payload pressure, consider at most four
    /// caller-selected objects under exclusive ownership with action tracking.
    /// Replacement accepts up to 4 MiB and 64 distinct missing chunks. Full
    /// leaves victims intact. Removal and refill commit separately, so an I/O
    /// error can leave the victim absent. Reopen before retrying on error.
    pub fn put_with_reclamation(
        &mut self,
        key: Key,
        data: &[u8],
        candidates: impl IntoIterator<Item = Key>,
    ) -> io::Result<Placement> {
        self.replace_one(key, data, candidates, false)
    }

    /// Like [Self::put_with_reclamation], but an interior release may extend
    /// the remembered gap with adjacent, newly exclusive whole blocks.
    /// Recovery and candidate limits are identical. Never spans a live block.
    pub fn put_with_coalescing(
        &mut self,
        key: Key,
        data: &[u8],
        candidates: impl IntoIterator<Item = Key>,
    ) -> io::Result<Placement> {
        self.replace_one(key, data, candidates, true)
    }

    fn replace_one(
        &mut self,
        key: Key,
        data: &[u8],
        candidates: impl IntoIterator<Item = Key>,
        join: bool,
    ) -> io::Result<Placement> {
        let gap = self.owners.as_ref().and_then(|o| o.gap);
        // Only a per-item capacity refusal permits eviction. Propagate even
        // StorageFull from the underlying filesystem without trying a victim.
        match self.admit(&[(key, data)], gap)?.remove(0) {
            Ok(()) => return Ok(Placement::Stored),
            Err(e) if e.kind() == ErrorKind::StorageFull => {}
            Err(e) => return Err(e),
        }
        self.replace_after_refusal(key, data, candidates, join)
    }

    // Requires a per-item capacity refusal for these bytes, with no
    // intervening mutation and no untried gap. Demand must still verify
    // every reused chunk because append admission can stop at a prefix.
    pub(in crate::store) fn replace_after_refusal(
        &mut self,
        key: Key,
        data: &[u8],
        candidates: impl IntoIterator<Item = Key>,
        join: bool,
    ) -> io::Result<Placement> {
        if data.len() > 4 << 20 {
            return Ok(Placement::Full);
        }
        // Only the input is immutable across eviction. Reuse its CDC work,
        // never a decision about which chunks are still resident.
        let mut input = Refill {
            object: (key, data),
            chunks: Vec::new(),
        };
        let Some(demand) = self.replacement_demand(&mut input)? else {
            return Ok(Placement::Full);
        };
        let target = if self.format == StoreFormat::Disposable {
            Target::Disposable(&demand)
        } else {
            Target::Admission(&demand, join)
        };
        for candidate in candidates.into_iter().take(4) {
            if let Some((_, placement)) = self.evict_tracked(candidate, demand.missing, target)? {
                self.refill_gap(input)?;
                return Ok(placement);
            }
        }
        Ok(Placement::Full)
    }
}

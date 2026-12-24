use super::*;

#[derive(Default)]
pub(super) struct Demand {
    parts: u64,
    missing: u64,
    chunks: usize,
    reused: BTreeMap<Key, u64>,
}

impl Demand {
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
    fn replacement_demand(&self, data: &[u8]) -> io::Result<Option<Demand>> {
        if data.len() > 4 << 20 {
            return Ok(None);
        }
        let owners = self.owners.as_ref().ok_or(ErrorKind::Unsupported)?;
        owners.actions.as_ref().ok_or(ErrorKind::Unsupported)?;
        let snapshot = self.index()?.begin_read().map_err(Error::other)?;
        let chunks = snapshot.open_table(CHUNKS).map_err(Error::other)?;
        let usage = snapshot.open_table(USAGE).map_err(Error::other)?;
        let (_, action_bytes) = action_usage(&usage)?;
        let mut demand = Demand::default();
        let mut seen = HashSet::new();
        for part in split(data) {
            demand.parts += 1;
            let hash = digest(part);
            if !seen.insert(hash) {
                continue;
            }
            if let Some(row) = chunks.get(&hash).map_err(Error::other)? {
                self.verify_reused(hash, part, row.value())?;
                demand.reused.insert(hash, part.len() as u64);
            } else {
                demand.missing += part.len() as u64;
                demand.chunks += 1;
            }
        }
        // Don't delete an object solely to make space in the metadata.
        let append = self
            .max_bytes
            .saturating_sub(action_bytes)
            .saturating_sub(self.payload.len());
        if demand.chunks > 64
            || demand.missing <= append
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
        let Some(demand) = self.replacement_demand(data)? else {
            return Ok(Placement::Full);
        };
        for candidate in candidates.into_iter().take(4) {
            if let Some((_, placement)) =
                self.evict_tracked(candidate, demand.missing, Target::Admission(&demand, join))?
            {
                self.put_reusing_gap(key, data)?;
                return Ok(placement);
            }
        }
        Ok(Placement::Full)
    }
}

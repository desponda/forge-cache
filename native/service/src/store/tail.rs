use super::*;

impl Store {
    /// Evict one explicitly chosen blob only if its removal frees at least
    /// min_bytes at the tail. Requires exclusive ownership and complete action
    /// tracking from a trusted decoder. Reopen after a commit or trim error.
    pub fn evict_tail(&mut self, key: Key, min_bytes: u64) -> io::Result<Option<u64>> {
        if min_bytes == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        let owners = self.owners.as_ref().ok_or(ErrorKind::Unsupported)?;
        let dependents = owners.actions.as_ref().ok_or(ErrorKind::Unsupported)?;
        self.payload.validate_for_maintenance()?;
        if dependents.count(&key) != 0 {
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
        // A pre-existing unpublished suffix must be recovered separately.
        if end != self.payload.len() {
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
            .map(|loc| (loc.offset + u64::from(loc.len), loc.digest))
            .collect();
        let victim = victim_plan(&owners.refs, &mut references)?;
        let remaining_end = victim.remaining_end;
        if end.checked_sub(remaining_end).ok_or_else(corrupt)? < min_bytes {
            return Ok(None);
        }
        let remaining_parts = parts.checked_sub(victim.parts).ok_or_else(corrupt)?;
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
        owners.gap = None;
        owners.parts = remaining_parts;
        for (stop, _) in references {
            let count = owners
                .refs
                .get_mut(&stop)
                .expect("validated by victim_plan");
            *count -= 1;
            if *count == 0 {
                owners.refs.remove(&stop);
            }
        }
        let freed = self.payload.discard_unpublished_tail(remaining_end)?;
        self.indexed_bytes = Some(remaining_bytes);
        self.owners = Some(owners);
        Ok(Some(freed))
    }
}

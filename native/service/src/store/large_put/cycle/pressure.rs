//! Only model bounded cuts in memory. Never mutate a victim or its counts
//! until both the exact metadata cost and an actual write extent fit.
use super::*;
use std::{
    collections::HashSet,
    ops::Bound::{Excluded, Unbounded},
};

const INSPECT: usize = 8;
const VICTIMS: usize = 4;
const BLOCK: u64 = 4096;

// Share the pressure ceiling across every item of a unary call. Even
// after exhaustion, duplicates and objects fitting free space may succeed.
pub(super) struct Budget {
    inspections: usize,
    victims: usize,
}
impl Budget {
    pub(super) fn new() -> Self {
        Self {
            inspections: INSPECT,
            victims: VICTIMS,
        }
    }
}

pub(super) struct Placement {
    plan: Plan,
    victims: Vec<Key>,
    end: u64,
    gap: Range<u64>,
    interior: Plan,
}

impl Live {
    pub(super) fn place(
        &mut self,
        store: &Store,
        size: u64,
        plan: &Plan,
        layout: &[Part],
        budget: &mut Budget,
    ) -> io::Result<Placement> {
        if let Some(place) = self.fit(store, plan, layout, &[])? {
            return Ok(place);
        }
        if budget.victims == 0 {
            return Err(full());
        }
        let mut candidates = Vec::new();
        let lower = self.cursor.map_or(Unbounded, Excluded);
        for (&key, object) in self
            .objects
            .range((lower, Unbounded))
            .chain(self.objects.iter())
            .take(budget.inspections.min(self.objects.len()))
        {
            budget.inspections -= 1;
            self.cursor = Some(key);
            if !object.hot.swap(false, Relaxed) && Arc::strong_count(&object.hot) == 1 {
                candidates.push(key);
                if candidates.len() == budget.victims {
                    break;
                }
            }
        }
        // Prefer a like-sized victim over losing a large output for a log.
        candidates.sort_by_key(|key| size.abs_diff(u64::from(self.objects[key].size)));
        for key in &candidates {
            if let Some(place) = self.fit(store, plan, layout, std::slice::from_ref(key))? {
                budget.victims -= place.victims.len();
                return Ok(place);
            }
        }
        for n in 2..=candidates.len() {
            if let Some(place) = self.fit(store, plan, layout, &candidates[..n])? {
                budget.victims -= place.victims.len();
                return Ok(place);
            }
        }
        Err(full())
    }

    fn fit(
        &self,
        store: &Store,
        plan: &Plan,
        layout: &[Part],
        victims: &[Key],
    ) -> io::Result<Option<Placement>> {
        if (self.objects.len() - victims.len()) as u64 >= store.max_objects {
            return Ok(None);
        }
        let mut counts = BTreeMap::<u64, u32>::new();
        let mut parts = self.parts;
        for key in victims {
            let resident = &self.objects[key];
            parts = parts
                .checked_sub(resident.ends.len() as u64)
                .ok_or_else(corrupt)?;
            for end in &resident.ends {
                *counts.entry(*end).or_default() += 1;
            }
        }
        if parts + layout.len() as u64 > store.max_parts {
            return Ok(None);
        }
        let mut freed = HashSet::new();
        let mut end = self.end();
        let mut gap = self.gap.clone();
        // Each released chunk sees its nearest surviving left neighbor.
        // Skip a maximal run once, including any pre-existing holes within it.
        let mut skip_through = 0;
        for (&stop, &count) in &counts {
            let extent = self.refs.get(&stop).ok_or_else(corrupt)?;
            if count > extent.count {
                return Err(corrupt());
            }
            if count != extent.count {
                continue;
            }
            freed.insert(extent.digest);
            if stop <= skip_through {
                continue;
            }
            let left = self.refs.range(..stop).next_back().map_or(0, |(&n, _)| n);
            let right = self
                .refs
                .range(stop..)
                .find(|(n, e)| counts.get(*n) != Some(&e.count));
            if let Some((&next, extent)) = right {
                let start = left.next_multiple_of(BLOCK);
                let limit = (next - u64::from(extent.len)) / BLOCK * BLOCK;
                skip_through = next;
                if limit.saturating_sub(start) > gap.end - gap.start {
                    gap = start..limit;
                }
            } else {
                end = left;
                if gap.end > end {
                    gap = 0..0;
                }
                skip_through = u64::MAX;
            }
        }
        // A final reference may also be needed by the new manifest. Such
        // chunks have to be restaged after retirement, exactly once each.
        let mut missing = plan.missing.clone();
        let mut missing_bytes = plan.missing_bytes;
        for part in layout {
            if freed.remove(&part.hash) {
                missing.push(part.clone());
                missing_bytes += part.len as u64;
            }
        }
        // Prefer a single sync. Split only when neither region can hold all
        // missing bytes. Never split a chunk or span an occupied block.
        let mut interior = Plan::default();
        let available = gap.end - gap.start;
        if missing_bytes <= available || missing_bytes > store.max_bytes - end {
            for part in &missing {
                if interior.missing_bytes + part.len as u64 > available {
                    break;
                }
                interior.missing_bytes += part.len as u64;
                interior.missing.push(part.clone());
            }
            missing.drain(..interior.missing.len());
            missing_bytes -= interior.missing_bytes;
        }
        if missing_bytes > store.max_bytes - end {
            return Ok(None);
        }
        if end != store.payload.len() {
            match store.payload.validate_for_maintenance() {
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(None),
                result => result?,
            }
        }
        Ok(Some(Placement {
            plan: Plan {
                missing,
                missing_bytes,
                manifest: plan.manifest.clone(),
            },
            victims: victims.to_vec(),
            end,
            gap,
            interior,
        }))
    }
}

impl Placement {
    pub(super) fn inserted(&self) -> u64 {
        self.plan.missing_bytes + self.interior.missing_bytes
    }

    pub(super) fn retire(&self, store: &mut Store, live: &mut Live) -> io::Result<()> {
        if self.victims.is_empty() {
            return Ok(());
        }
        let mut tx = store.index()?.begin_write().map_err(Error::other)?;
        tx.set_durability(Durability::Immediate);
        {
            let mut objects = tx.open_table(OBJECTS).map_err(Error::other)?;
            let mut chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
            for key in &self.victims {
                let object = live.objects.remove(key).ok_or_else(corrupt)?;
                let row = objects
                    .remove(key)
                    .map_err(Error::other)?
                    .ok_or_else(corrupt)?;
                let (size, manifest) = row.value();
                if object.size != size
                    || manifest.len() != object.ends.len() * 32
                    || Arc::strong_count(&object.hot) != 1
                {
                    return Err(corrupt());
                }
                for (&hash, end) in manifest.as_chunks::<32>().0.iter().zip(object.ends) {
                    let extent = live.refs.get_mut(&end).ok_or_else(corrupt)?;
                    let expected = (end - u64::from(extent.len), extent.len);
                    if extent.digest != hash
                        || chunks
                            .get(&hash)
                            .map_err(Error::other)?
                            .ok_or_else(corrupt)?
                            .value()
                            != expected
                    {
                        return Err(corrupt());
                    }
                    extent.count -= 1;
                    live.parts -= 1;
                    if extent.count == 0 {
                        live.indexed -= u64::from(extent.len);
                        live.refs.remove(&end);
                        chunks
                            .remove(&hash)
                            .map_err(Error::other)?
                            .ok_or_else(corrupt)?;
                    }
                }
            }
            if live.end() != self.end {
                return Err(corrupt());
            }
            tx.open_table(USAGE)
                .map_err(Error::other)?
                .insert(0, (live.parts, self.end))
                .map_err(Error::other)?;
        }
        store.commit(tx)?;
        if store.payload.len() != self.end {
            store.payload.discard_unpublished_tail(self.end)?;
        }
        Ok(())
    }

    pub(super) fn publish(
        &self,
        store: &mut Store,
        live: &mut Live,
        key: Key,
        size: u32,
        reader: &mut (impl Read + Seek),
    ) -> io::Result<()> {
        let mut tx = store.index()?.begin_write().map_err(Error::other)?;
        tx.set_durability(Durability::Immediate);
        {
            let mut chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
            store_missing(
                &mut store.payload,
                reader,
                &self.interior,
                &mut chunks,
                Some(self.gap.start),
            )?;
            store_missing(&mut store.payload, reader, &self.plan, &mut chunks, None)?;
            live.record(key, size, &self.plan.manifest, &chunks)?;
            if live.end() != store.payload.len() {
                return Err(corrupt());
            }
            tx.open_table(OBJECTS)
                .map_err(Error::other)?
                .insert(&key, (size, self.plan.manifest.as_flattened()))
                .map_err(Error::other)?;
            tx.open_table(USAGE)
                .map_err(Error::other)?
                .insert(0, (live.parts, live.end()))
                .map_err(Error::other)?;
        }
        store.commit(tx)?;
        live.gap = self.gap.clone();
        live.gap.start += self.interior.missing_bytes.next_multiple_of(BLOCK);
        Ok(())
    }
}

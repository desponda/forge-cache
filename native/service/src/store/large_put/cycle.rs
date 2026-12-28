//! Fresh, disposable CAS only. Never expose the underlying Store: doing so
//! could create an untracked snapshot or publish outside the victim index.
use super::*;
use crate::store::{
    Extent, Extents, LargeRead, OpenMode, STORE_SEGMENT_FILE, StoreFormat, debt, large_retire,
    member,
};
use std::{
    collections::BTreeMap,
    fs,
    ops::Range,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
};

#[cfg(test)]
mod batch_tests;
mod pressure;
#[cfg(test)]
mod tests;
#[cfg(all(test, panic = "unwind"))]
mod unwind;

pub(in crate::store) const INDEX: &str = "index.cycle.v1.redb";

pub struct LargeCycle {
    store: Store,
    id: Key,
    live: Live,
}

struct Resident {
    size: u32,
    // One end offset per reference, including repeats.
    ends: Vec<u64>,
    hot: Arc<AtomicBool>,
}

#[derive(Default)]
struct Live {
    refs: Extents,
    objects: BTreeMap<Key, Resident>,
    cursor: Option<Key>,
    parts: u64,
    indexed: u64,
    gap: Range<u64>,
}

/// Keeps the entire manifest ineligible until the last reader drops.
/// The underlying segment lease also prevents any reopen while held.
pub struct CycleRead {
    stream: LargeRead,
    _pin: Arc<AtomicBool>,
}

impl CycleRead {
    pub fn next_chunk(&mut self) -> io::Result<Option<Vec<u8>>> {
        self.stream.next_chunk()
    }
}

impl LargeCycle {
    /// Initialize an empty dedicated directory. Never adopt an existing pair.
    pub fn create(dir: &Path, bytes: u64, objects: u64, parts: u64) -> io::Result<Self> {
        Self::load(dir, None, [bytes, objects, parts])
    }

    /// Reopen with the exact original identity and all three admission limits.
    pub fn open(
        dir: &Path,
        expected: Key,
        bytes: u64,
        objects: u64,
        parts: u64,
    ) -> io::Result<Self> {
        Self::load(dir, Some(expected), [bytes, objects, parts])
    }

    /// Check the cycle admission limits without opening or creating any files.
    pub fn validate_quotas([bytes, objects, parts]: [u64; 3]) -> io::Result<()> {
        if [bytes, objects, parts].contains(&0)
            || bytes > i64::MAX as u64
            || parts > large_retire::MAX_PARTS
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(())
    }

    fn load(dir: &Path, expected: Option<Key>, limits: [u64; 3]) -> io::Result<Self> {
        Self::validate_quotas(limits)?;
        let [bytes, objects, parts] = limits;
        if !dir.symlink_metadata()?.is_dir() {
            return Err(ErrorKind::InvalidInput.into());
        }
        for entry in fs::read_dir(dir)? {
            let name = entry?.file_name();
            if expected.is_none() || (name != INDEX && name != STORE_SEGMENT_FILE) {
                return Err(ErrorKind::InvalidInput.into());
            }
        }
        let mut store = Store::open_mode(
            dir,
            bytes,
            objects,
            parts,
            OpenMode::Cycle { expected },
            StoreFormat::Cycle,
            debt::Policy::Standard,
        )?;
        let tx = store.index()?.begin_read().map_err(Error::other)?;
        let id = member::cycle(&tx, limits)?;
        if tx.list_tables().map_err(Error::other)?.take(5).count() != 4 {
            return Err(corrupt());
        }
        let usage = tx.open_table(USAGE).map_err(Error::other)?;
        let (count, end) = usage
            .get(0)
            .map_err(Error::other)?
            .ok_or_else(corrupt)?
            .value();
        // Audit every boundary, digest and counter before recovering the suffix.
        let gap = large_retire::reopen(&mut store.payload, &tx, count, end)?;
        let mut live = Live {
            gap,
            ..Live::default()
        };
        let chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
        for row in tx
            .open_table(OBJECTS)
            .map_err(Error::other)?
            .iter()
            .map_err(Error::other)?
        {
            let (key, value) = row.map_err(Error::other)?;
            let (size, manifest) = value.value();
            live.record(*key.value(), size, manifest.as_chunks::<32>().0, &chunks)?;
        }
        if live.parts != count || live.end() != end {
            return Err(corrupt());
        }
        Ok(Self { store, id, live })
    }

    pub fn member_id(&self) -> Key {
        self.id
    }

    pub fn set_min_free_bytes(&mut self, bytes: u64) {
        self.store.set_min_free_bytes(bytes)
    }

    /// Signal the owner to stop after an uncertain mutation, including
    /// a failed payload replay after durable retirement. Never retry in place.
    pub fn on_commit_failure(&mut self, signal: impl FnOnce() + Send + Sync + 'static) {
        // The store sets its sticky fence and takes this one-shot callback
        // before invoking it. A notification failure must never replace the
        // original storage error or panic. Even its payload may panic on drop.
        self.store.on_commit_failure(move || {
            if let Err(payload) = catch_unwind(AssertUnwindSafe(signal)) {
                if !payload.is::<&'static str>() && !payload.is::<String>() {
                    std::mem::forget(payload);
                }
            }
        })
    }

    pub fn inventory_summary(&self) -> io::Result<crate::store::inventory::Summary> {
        let mut summary = self.store.inventory_summary()?;
        summary.indexed_bytes = Some(self.live.indexed);
        Ok(summary)
    }

    pub fn inventory_files(&self) -> &crate::store::inventory::InventoryFiles {
        self.store.inventory_files()
    }

    /// Read a complete small object into an owned buffer. Larger objects
    /// require the streamed API even when only a small range is wanted.
    pub fn get(&self, key: Key, size: u64) -> io::Result<Option<Vec<u8>>> {
        if size > OBJECT_LIMIT as u64 {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.store.index()?;
        let result = self.store.get(key, size)?;
        if result.is_some() && size != 0 {
            self.live.hit(&key)?;
        }
        Ok(result)
    }

    /// Full verification and pin acquisition share the same borrow. Once
    /// the writer holds exclusive access, outstanding pins can only drop.
    pub fn large_read_while(
        &self,
        key: Key,
        size: u64,
        range: Range<usize>,
        live: impl Fn() -> bool,
    ) -> io::Result<Option<CycleRead>> {
        let Some(stream) = self.store.large_read_while(key, size, range, live)? else {
            return Ok(None);
        };
        Ok(Some(CycleRead {
            stream,
            _pin: self.live.hit(&key)?.clone(),
        }))
    }

    /// Exact committed presence only. Never extend popularity on metadata probes.
    pub fn contains(&self, key: Key, size: u64) -> io::Result<bool> {
        self.store.index()?;
        self.store.contains(key, size)
    }

    /// Check exact committed presence under one immutable borrow, with at
    /// most one object table opened lazily for a batch of digests.
    pub fn presence(&self) -> impl FnMut(Key, u64) -> io::Result<bool> + '_ {
        self.presence_with(|| self.store.presence_index())
    }

    fn presence_with<'a>(
        &'a self,
        mut open: impl FnMut() -> io::Result<crate::store::PresenceIndex<'a>> + 'a,
    ) -> impl FnMut(Key, u64) -> io::Result<bool> + 'a {
        let mut index = None;
        move |key, size| {
            // Even empty and oversized digests must refuse an uncertain index.
            self.store.index()?;
            if let Some(present) =
                crate::store::presence::immediate_presence(&key, size, self.store.object_limit())
            {
                return Ok(present);
            }
            let view = match &mut index {
                Some(view) => view,
                slot => slot.insert(open()?),
            };
            view.contains_indexed(&key, size)
        }
    }

    /// Ordered, individually durable outcomes. A storage failure aborts
    /// reporting, not earlier durable commits. Never retry a failed write.
    pub fn put_batch(&mut self, items: &[(Key, &[u8])]) -> io::Result<Vec<io::Result<()>>> {
        if items.len() > 4096
            || items
                .iter()
                .try_fold(3usize << 20, |remaining, (_, data)| {
                    remaining.checked_sub(data.len())
                })
                .is_none()
        {
            return Err(Error::new(ErrorKind::InvalidInput, "batch exceeds limit"));
        }
        self.store.index()?;
        let mut budget = pressure::Budget::new();
        let mut results = Vec::with_capacity(items.len());
        // Only pin the resident tokens. Each item's read transaction ends
        // before a mutation, and the pins neither mark hits nor block trims.
        let mut pins = Vec::with_capacity(items.len());
        for &(key, data) in items {
            match self.put_small(key, data, &mut budget) {
                Ok(()) => {
                    if !data.is_empty() {
                        pins.push(self.live.objects.get(&key).ok_or_else(corrupt)?.hot.clone());
                    }
                    results.push(Ok(()));
                }
                Err(e)
                    if matches!(e.kind(), ErrorKind::InvalidInput | ErrorKind::StorageFull)
                        && !self.store.uncertain =>
                {
                    results.push(Err(e))
                }
                Err(e) => return Err(e),
            }
        }
        Ok(results)
    }

    pub fn put(&mut self, key: Key, data: &[u8]) -> io::Result<()> {
        self.put_small(key, data, &mut pressure::Budget::new())
    }

    fn put_small(
        &mut self,
        key: Key,
        data: &[u8],
        budget: &mut pressure::Budget,
    ) -> io::Result<()> {
        if data.len() > OBJECT_LIMIT {
            return Err(ErrorKind::InvalidInput.into());
        }
        let size = data.len() as u64;
        let mut input = io::Cursor::new(data);
        let layout = scan(key, size, &mut input)?;
        if size == 0 {
            self.store.index()?;
            return Ok(());
        }
        self.insert(key, size, layout, &mut input, budget)
    }

    /// Scan the existing sealed scratch before entering the writer. Replay
    /// only unique missing chunks and authenticate each packed group again.
    pub fn prepare_large<R: Read + Seek>(
        key: Key,
        size: u64,
        mut reader: R,
    ) -> io::Result<impl FnOnce(&mut Self) -> io::Result<()>> {
        validate_size(size)?;
        let layout = scan(key, size, &mut reader)?;
        Ok(move |owner: &mut Self| {
            owner.insert(key, size, layout, &mut reader, &mut pressure::Budget::new())
        })
    }

    fn insert(
        &mut self,
        key: Key,
        size: u64,
        layout: Vec<Part>,
        reader: &mut (impl Read + Seek),
        budget: &mut pressure::Budget,
    ) -> io::Result<()> {
        let live = &mut self.live;
        self.store.run_index_mutation(|store| {
            store.payload.ensure_writable()?;
            let tx = store.index()?.begin_read().map_err(Error::other)?;
            let chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
            let end = live.end();
            if end != store.payload.len()
                || tx
                    .open_table(USAGE)
                    .map_err(Error::other)?
                    .get(0)
                    .map_err(Error::other)?
                    .ok_or_else(corrupt)?
                    .value()
                    != (live.parts, end)
            {
                return Err(corrupt());
            }
            let plan = store.plan_large(layout.clone(), &chunks, end)?;
            let objects = tx.open_table(OBJECTS).map_err(Error::other)?;
            if let Some(row) = objects.get(&key).map_err(Error::other)? {
                if row.value() != (size as u32, plan.manifest.as_flattened())
                    || !plan.missing.is_empty()
                    || !live.objects.contains_key(&key)
                {
                    return Err(corrupt());
                }
                return Ok(());
            }
            if live.objects.contains_key(&key)
                || objects.len().map_err(Error::other)? != live.objects.len() as u64
            {
                return Err(corrupt());
            }
            drop((objects, chunks, tx));
            let placement = live.place(store, size, &plan, &layout, budget)?;
            store.check_space(|| (placement.inserted(), 0))?;
            // End the mutation unwind before notifying. Nobody can observe
            // partially updated ownership under this exclusive borrow.
            let result = catch_unwind(AssertUnwindSafe(|| {
                placement.retire(store, live)?;
                placement.publish(store, live, key, size as u32, reader)
            }));
            if !matches!(result, Ok(Ok(()))) {
                store.fence_index();
            }
            match result {
                // A durable retirement or partial payload write may already
                // stand. Only checks before mutation can report clean pressure.
                Ok(Err(error)) if error.kind() == ErrorKind::StorageFull => {
                    Err(Error::other(error))
                }
                Ok(outcome) => outcome,
                Err(payload) => resume_unwind(payload),
            }
        })
    }
}

impl Live {
    fn hit(&self, key: &Key) -> io::Result<&Arc<AtomicBool>> {
        let hot = &self.objects.get(key).ok_or_else(corrupt)?.hot;
        hot.store(true, Relaxed);
        Ok(hot)
    }

    fn end(&self) -> u64 {
        self.refs.last_key_value().map_or(0, |(end, _)| *end)
    }

    fn record(
        &mut self,
        key: Key,
        size: u32,
        manifest: &[Key],
        chunks: &impl ReadableTable<&'static Key, (u64, u32)>,
    ) -> io::Result<()> {
        let mut ends = Vec::with_capacity(manifest.len());
        for hash in manifest {
            let (start, len) = chunks
                .get(hash)
                .map_err(Error::other)?
                .ok_or_else(corrupt)?
                .value();
            let end = start.checked_add(u64::from(len)).ok_or_else(corrupt)?;
            let extent = self.refs.entry(end).or_insert(Extent {
                digest: *hash,
                len,
                count: 0,
            });
            extent.check(*hash, len)?;
            if extent.count == 0 {
                self.indexed += u64::from(len);
            }
            extent.count += 1;
            ends.push(end);
        }
        self.parts += ends.len() as u64;
        self.objects.insert(
            key,
            Resident {
                size,
                ends,
                hot: Arc::default(),
            },
        );
        Ok(())
    }
}

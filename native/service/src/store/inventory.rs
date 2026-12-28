//! Metadata from one redb revision. No segment reads or payload integrity claims.
//! The service bounds concurrent snapshots and releases idle cursors on expiry.
use super::{ACTION_LIMIT, ACTIONS, CHUNKS, Key, OBJECTS, Store, USAGE, action_usage, corrupt};
use redb::{ReadOnlyTable, ReadableTable, ReadableTableMetadata, TableError};
use std::fs::{File, Metadata};
use std::io::{self, Error, ErrorKind};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Cas,
    Action,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Entry {
    pub kind: Kind,
    pub digest: Key,
    /// Digest size. An action key identifies the input action, not its result.
    pub size: u64,
    /// Logical blob length or encoded action result length.
    pub bytes: u64,
    /// Quota charge, including repeated chunks or one slot per action.
    pub parts: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Summary {
    pub objects: u64,
    pub chunks: u64,
    pub actions: u64,
    pub cas_parts: u64,
    pub action_bytes: u64,
    /// Highest indexed end. May include interior holes and excludes unpublished tails.
    pub committed_end: u64,
    /// Sum of distinct indexed chunk lengths, when accounting is enabled.
    pub indexed_bytes: Option<u64>,
    /// Reservation beyond the committed end, including uncertain writes.
    pub tail_bytes: u64,
    pub segment_writable: bool,
    pub bytes_quota: Quota,
    pub objects_quota: Quota,
    pub parts_quota: Quota,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Quota {
    pub limit: u64,
    pub used: u64,
    pub remaining: u64,
}

impl Quota {
    fn new(limit: u64, used: u64) -> io::Result<Self> {
        Ok(Self {
            limit,
            used,
            remaining: limit.checked_sub(used).ok_or_else(corrupt)?,
        })
    }
}

#[derive(Clone)]
pub struct InventoryFiles {
    pub(super) segment: PathBuf,
    pub(super) index: PathBuf,
    pub(super) segment_observer: Observer,
    pub(super) index_observer: Observer,
}

// Independent of the writer's open file description. A sample can outlive
// Store without extending the writer's lock.
#[derive(Clone)]
pub(super) enum Observer {
    Bound(Option<Arc<File>>),
    Legacy,
}

impl Observer {
    pub(super) fn bind(path: &Path, metadata: io::Result<Metadata>) -> Self {
        Self::Bound(
            metadata
                .ok()
                .and_then(|expected| open_observer(path, &expected))
                .map(Arc::new),
        )
    }

    fn observe(&self, path: &Path) -> FileObservation {
        match self {
            Self::Bound(Some(file)) => observe_handle(file),
            Self::Bound(None) => FileObservation::default(),
            Self::Legacy => observe_file(path),
        }
    }
}

fn open_observer(path: &Path, expected: &Metadata) -> Option<File> {
    use rustix::fs::{Mode, OFlags, open};

    let matches = |sample: &Metadata| {
        sample.is_file() && (sample.dev(), sample.ino()) == (expected.dev(), expected.ino())
    };
    if !expected.is_file() || !matches(&path.symlink_metadata().ok()?) {
        return None;
    }
    // Linux O_PATH does not open the underlying device, including if the
    // name changes after the regular-file check. Elsewhere use a nonblocking
    // read-only open in the trusted store directory.
    #[cfg(target_os = "linux")]
    let access = OFlags::PATH;
    #[cfg(not(target_os = "linux"))]
    let access = OFlags::RDONLY | OFlags::NONBLOCK;
    let file = File::from(
        open(
            path,
            access | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .ok()?,
    );
    matches(&file.metadata().ok()?).then_some(file)
}

fn observe_handle(file: &File) -> FileObservation {
    let Ok(metadata) = file.metadata() else {
        return FileObservation::default();
    };
    #[cfg(target_os = "linux")]
    let available = rustix::fs::fstatvfs(file)
        .ok()
        .and_then(|fs| available_bytes(fs.f_bavail, fs.f_blocks, fs.f_frsize));
    #[cfg(not(target_os = "linux"))]
    let available = None;
    FileObservation {
        apparent_bytes: Some(metadata.len()),
        allocated_bytes: metadata.blocks().checked_mul(512),
        filesystem_available_bytes: available,
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FileObservation {
    pub apparent_bytes: Option<u64>,
    pub allocated_bytes: Option<u64>,
    pub filesystem_available_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageObservation {
    pub segment: FileObservation,
    pub index: FileObservation,
}

impl StorageObservation {
    /// The sum of the two file samples when both allocations are known.
    pub fn total_allocated_bytes(&self) -> Option<u128> {
        Some(u128::from(self.segment.allocated_bytes?) + u128::from(self.index.allocated_bytes?))
    }
}

impl InventoryFiles {
    /// Observe the files and their backing filesystems outside the store lock.
    /// These observations are independent of the redb revision.
    pub fn observe(&self) -> StorageObservation {
        StorageObservation {
            segment: self.segment_observer.observe(&self.segment),
            index: self.index_observer.observe(&self.index),
        }
    }
}

fn observe_file(path: &Path) -> FileObservation {
    let Ok(metadata) = path.metadata() else {
        return FileObservation::default();
    };
    if !metadata.is_file() {
        return FileObservation::default();
    }
    FileObservation {
        apparent_bytes: Some(metadata.len()),
        // st_blocks uses 512-byte units. The filesystem's allocation
        // granularity and preferred I/O size can differ.
        allocated_bytes: metadata.blocks().checked_mul(512),
        filesystem_available_bytes: super::space::filesystem_available(path).ok(),
    }
}

#[cfg(any(test, target_os = "linux"))]
pub(super) fn available_bytes(
    available_blocks: u64,
    blocks: u64,
    fragment_size: u64,
) -> Option<u64> {
    if fragment_size == 0 || available_blocks > blocks {
        return None;
    }
    available_blocks.checked_mul(fragment_size)
}

#[derive(Debug, PartialEq, Eq)]
pub struct Page {
    pub entries: Vec<Entry>,
    pub more: bool,
}

pub struct Snapshot {
    summary: Summary,
    remaining: u64,
    rows: Option<Box<dyn Iterator<Item = io::Result<Entry>> + Send>>,
}

type ActionTable = ReadOnlyTable<(&'static Key, u64), (&'static Key, &'static [u8])>;

struct InventoryRevision {
    summary: Summary,
    objects: ReadOnlyTable<&'static Key, (u32, &'static [u8])>,
    actions: Option<ActionTable>,
}

#[cfg(test)]
thread_local! {
    static INVENTORY_RANGES_OPENED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn cas_entry(key: Key, value: (u32, &[u8]), object_limit: usize) -> io::Result<Entry> {
    let (size, manifest) = value;
    if !(1..=object_limit).contains(&(size as usize))
        || manifest.is_empty()
        || !manifest.len().is_multiple_of(32)
        || manifest.len() / 32 > (size as usize).div_ceil(16 << 10)
    {
        return Err(corrupt());
    }
    Ok(Entry {
        kind: Kind::Cas,
        digest: key,
        size: u64::from(size),
        bytes: u64::from(size),
        parts: (manifest.len() / 32) as u64,
    })
}

fn action_entry((digest, size): (&Key, u64), data: &[u8]) -> io::Result<Entry> {
    if data.len() > ACTION_LIMIT {
        return Err(corrupt());
    }
    Ok(Entry {
        kind: Kind::Action,
        digest: *digest,
        size,
        bytes: data.len() as u64,
        parts: 1,
    })
}

impl Store {
    pub fn inventory_files(&self) -> &InventoryFiles {
        &self.inventory_files
    }

    /// Up to 128 CAS digests in ascending order, strictly after the supplied key.
    /// Each call sees one fresh revision. The key may have disappeared, and
    /// insertions at or before it require a new pass to discover.
    pub fn cas_page_after(&self, after: Option<[u8; 32]>) -> io::Result<Page> {
        use std::ops::Bound::{Excluded, Unbounded};

        let object_limit = self.object_limit();
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        let objects = tx.open_table(OBJECTS).map_err(Error::other)?;
        let start = after.as_ref().map_or(Unbounded, Excluded);
        let mut rows = objects
            .range::<&Key>((start, Unbounded))
            .map_err(Error::other)?;
        let mut entries = Vec::with_capacity(128);
        for row in rows.by_ref().take(128) {
            let (key, value) = row.map_err(Error::other)?;
            entries.push(cas_entry(*key.value(), value.value(), object_limit)?);
        }
        // Probe only for existence. Leave the next manifest for its own page.
        let more = rows.next().transpose().map_err(Error::other)?.is_some();
        Ok(Page { entries, more })
    }

    /// Up to 32 action entries after the full (digest, size) key. The
    /// transaction ends before returning. To authenticate a result, use
    /// `get_action` against a fresh revision.
    pub fn action_page_after(&self, after: Option<([u8; 32], u64)>) -> io::Result<Page> {
        use std::ops::Bound::{Excluded, Unbounded};

        let tx = self.index()?.begin_read().map_err(Error::other)?;
        let actions = match tx.open_table(ACTIONS) {
            Ok(table) => table,
            Err(TableError::TableDoesNotExist(_)) => {
                return Ok(Page {
                    entries: Vec::new(),
                    more: false,
                });
            }
            Err(error) => return Err(Error::other(error)),
        };
        let start = after
            .as_ref()
            .map_or(Unbounded, |(key, size)| Excluded((key, *size)));
        let mut rows = actions
            .range::<(&Key, u64)>((start, Unbounded))
            .map_err(Error::other)?;
        let mut entries = Vec::with_capacity(32);
        for row in rows.by_ref().take(32) {
            let (key, value) = row.map_err(Error::other)?;
            entries.push(action_entry(key.value(), value.value().1)?);
        }
        let more = rows.next().transpose().map_err(Error::other)?.is_some();
        Ok(Page { entries, more })
    }

    /// One metadata pass. Does not verify ownership, disjointness or payloads.
    pub fn enable_occupancy(&mut self) -> io::Result<()> {
        self.indexed_bytes = None;
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        let usage = tx.open_table(USAGE).map_err(Error::other)?;
        let (parts, end) = usage
            .get(0)
            .map_err(Error::other)?
            .ok_or_else(corrupt)?
            .value();
        let chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
        let mut left = chunks.len().map_err(Error::other)?;
        if left > parts || parts > self.max_parts || end > self.payload.len() {
            return Err(corrupt());
        }
        let mut total = 0u64;
        let mut highest = 0;
        for row in chunks.iter().map_err(Error::other)? {
            left = left.checked_sub(1).ok_or_else(corrupt)?;
            let (_, value) = row.map_err(Error::other)?;
            let (offset, len) = value.value();
            if !(1..=256 * 1024).contains(&len) {
                return Err(corrupt());
            }
            let len = u64::from(len);
            highest = highest.max(offset.checked_add(len).ok_or_else(corrupt)?);
            total = total.checked_add(len).ok_or_else(corrupt)?;
        }
        if left != 0 || highest != end || total > end {
            return Err(corrupt());
        }
        self.indexed_bytes = Some(total);
        Ok(())
    }

    // The table handles retain the transaction on which the totals depend.
    // Capture the in-memory segment charges while the caller holds the store.
    fn inventory_revision(&self) -> io::Result<InventoryRevision> {
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        let objects = tx.open_table(OBJECTS).map_err(Error::other)?;
        let actions = match tx.open_table(ACTIONS) {
            Ok(table) => Some(table),
            Err(TableError::TableDoesNotExist(_)) => None,
            Err(e) => return Err(Error::other(e)),
        };
        let usage = tx.open_table(USAGE).map_err(Error::other)?;
        let (parts, committed_end) = usage
            .get(0)
            .map_err(Error::other)?
            .ok_or_else(corrupt)?
            .value();
        let (count, action_bytes) = action_usage(&usage)?;
        let segment_end = self.payload.len();
        let object_count = objects.len().map_err(Error::other)?;
        let all_objects = object_count.checked_add(count).ok_or_else(corrupt)?;
        let summary = Summary {
            objects: object_count,
            chunks: tx
                .open_table(CHUNKS)
                .map_err(Error::other)?
                .len()
                .map_err(Error::other)?,
            actions: count,
            cas_parts: parts,
            action_bytes,
            committed_end,
            indexed_bytes: self.indexed_bytes,
            tail_bytes: segment_end.checked_sub(committed_end).ok_or_else(corrupt)?,
            segment_writable: self.payload.ensure_writable().is_ok(),
            bytes_quota: Quota::new(
                self.max_bytes,
                segment_end.checked_add(action_bytes).ok_or_else(corrupt)?,
            )?,
            objects_quota: Quota::new(self.max_objects, all_objects)?,
            parts_quota: Quota::new(
                self.max_parts,
                parts.checked_add(count).ok_or_else(corrupt)?,
            )?,
        };
        let action_count = actions
            .as_ref()
            .map(ReadableTableMetadata::len)
            .transpose()
            .map_err(Error::other)?
            .unwrap_or(0);
        if count != action_count
            || summary.objects > parts
            || summary.chunks > parts
            || summary
                .indexed_bytes
                .is_some_and(|bytes| bytes > committed_end)
        {
            return Err(corrupt());
        }
        Ok(InventoryRevision {
            summary,
            objects,
            actions,
        })
    }

    /// Read accounting at one revision. No ranges or long-lived cursor.
    pub fn inventory_summary(&self) -> io::Result<Summary> {
        Ok(self.inventory_revision()?.summary)
    }

    /// The two owned ranges pin the same revision without borrowing the writer.
    pub fn inventory(&self) -> io::Result<Snapshot> {
        let object_limit = self.object_limit();
        let InventoryRevision {
            summary,
            objects,
            actions,
        } = self.inventory_revision()?;
        let blobs = objects
            .range::<&Key>(..)
            .map_err(Error::other)?
            .map(move |row| {
                let (key, value) = row.map_err(Error::other)?;
                cas_entry(*key.value(), value.value(), object_limit)
            });
        let action_rows = actions
            .map(|t| t.range::<(&Key, u64)>(..))
            .transpose()
            .map_err(Error::other)?;
        #[cfg(test)]
        INVENTORY_RANGES_OPENED.with(|n| n.set(n.get() + 1 + usize::from(action_rows.is_some())));
        let results = action_rows.into_iter().flatten().map(|row| {
            let (key, value) = row.map_err(Error::other)?;
            action_entry(key.value(), value.value().1)
        });
        Ok(Snapshot {
            summary,
            remaining: summary.objects_quota.used,
            rows: Some(Box::new(blobs.chain(results))),
        })
    }
}

impl Snapshot {
    pub fn summary(&self) -> &Summary {
        &self.summary
    }

    /// Walk CAS digests, then action (digest, size) keys. A failed read closes
    /// the cursor, preventing a retry from silently skipping the damaged row.
    pub fn page(&mut self, limit: usize) -> io::Result<Page> {
        if !(1..=32).contains(&limit) {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "page size must be 1..=32",
            ));
        }
        let mut rows = self
            .rows
            .take()
            .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "inventory closed"))?;
        let mut entries = Vec::with_capacity(limit);
        while entries.len() < limit && self.remaining != 0 {
            entries.push(rows.next().ok_or_else(corrupt)??);
            self.remaining -= 1;
        }
        let more = self.remaining != 0;
        if more {
            self.rows = Some(rows);
        } else if rows.next().is_some() {
            return Err(corrupt());
        }
        Ok(Page { entries, more })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{OBJECTS, Store, cas_dir::Dir, digest};
    use std::io::ErrorKind;

    fn quota(limit: u64, used: u64) -> Quota {
        Quota {
            limit,
            used,
            remaining: limit - used,
        }
    }

    #[test]
    fn dropping_a_partial_snapshot_releases_the_redb_reader() {
        let dir = Dir::new();
        let mut db = Store::open(&dir.0, 64, 64, 64).unwrap();
        for byte in 0..33 {
            db.put(digest(&[byte]), &[byte]).unwrap();
        }
        let mut snapshot = db.inventory().unwrap();
        assert!(snapshot.page(32).unwrap().more);
        let index = std::sync::Arc::get_mut(&mut db.db).unwrap();
        assert!(matches!(
            index.compact(),
            Err(redb::CompactionError::TransactionInProgress)
        ));
        drop(snapshot);
        index.compact().unwrap();
        assert_eq!(db.get(digest(&[32]), 1).unwrap(), Some(vec![32]));
    }

    #[test]
    fn capacity_summary_opens_no_inventory_ranges() {
        let dir = Dir::new();
        let mut db = Store::open(&dir.0, 32, 4, 8).unwrap();
        db.enable_occupancy().unwrap();
        INVENTORY_RANGES_OPENED.set(0);

        let empty = db.inventory_summary().unwrap();
        assert_eq!(empty.objects_quota, quota(4, 0));
        assert_eq!(empty.actions, 0);
        assert_eq!(INVENTORY_RANGES_OPENED.take(), 0);
        assert_eq!(*db.inventory().unwrap().summary(), empty);
        assert_eq!(INVENTORY_RANGES_OPENED.take(), 1);

        let blob = digest(b"abc");
        db.put(blob, b"abc").unwrap();
        db.put_action(blob, 3, b"out").unwrap();
        let populated = db.inventory_summary().unwrap();
        assert_eq!(populated.objects_quota, quota(4, 2));
        assert_eq!(populated.parts_quota, quota(8, 2));
        assert_eq!(populated.bytes_quota, quota(32, 6));
        assert_eq!(populated.indexed_bytes, Some(3));
        assert_eq!(INVENTORY_RANGES_OPENED.take(), 0);
        assert_eq!(*db.inventory().unwrap().summary(), populated);
        assert_eq!(INVENTORY_RANGES_OPENED.take(), 2);
    }

    #[test]
    fn cas_pages_resume_exclusively_across_new_revisions() {
        let dir = Dir::new();
        let mut db = Store::open(&dir.0, 4096, 256, 256).unwrap();
        let empty = Page {
            entries: vec![],
            more: false,
        };
        assert_eq!(db.cas_page_after(None).unwrap(), empty);
        let data: Vec<_> = (0..131u8).map(|n| [n]).collect();
        let mut items: Vec<_> = data.iter().map(|d| (digest(d), d.as_slice())).collect();
        items.sort_unstable_by_key(|&(key, _)| key);
        assert!(
            db.put_batch(&items[1..129])
                .unwrap()
                .iter()
                .all(Result::is_ok)
        );
        let put = |db: &mut Store, i: usize| db.put(items[i].0, items[i].1).unwrap();
        put(&mut db, 128);
        let first = db.cas_page_after(None).unwrap();
        assert!(!first.more);
        assert_eq!(
            first.entries.iter().map(|e| e.digest).collect::<Vec<_>>(),
            items[1..129].iter().map(|i| i.0).collect::<Vec<_>>()
        );
        let cursor = items[128].0;
        assert_eq!(db.cas_page_after(Some(cursor)).unwrap(), empty);
        put(&mut db, 130);
        assert!(db.cas_page_after(None).unwrap().more);
        assert_eq!(
            db.cas_page_after(Some(cursor)).unwrap().entries[0].digest,
            items[130].0
        );

        drop(db);
        let mut db = Store::open(&dir.0, 4096, 256, 256).unwrap();
        assert!(db.evict(cursor, |_| unreachable!()).unwrap().is_some());
        put(&mut db, 0);
        put(&mut db, 129);
        db.put_action(items[130].0, 1, b"action").unwrap();
        let last = db.cas_page_after(Some(cursor)).unwrap();
        assert!(!last.more);
        assert_eq!(
            last.entries,
            [129usize, 130].map(|i| Entry {
                kind: Kind::Cas,
                digest: items[i].0,
                size: 1,
                bytes: 1,
                parts: 1
            })
        );
        assert_eq!(
            db.cas_page_after(None).unwrap().entries[0].digest,
            items[0].0
        );
        assert_eq!(db.cas_page_after(Some([255; 32])).unwrap(), empty);
    }

    #[test]
    fn cas_page_checks_only_returned_manifests() {
        let dir = Dir::new();
        let db = Store::open(&dir.0, 4096, 256, 256).unwrap();
        let tx = db.db.begin_write().unwrap();
        {
            let mut objects = tx.open_table(OBJECTS).unwrap();
            for n in 0..128u8 {
                objects.insert(&[n; 32], (1, &[n; 32][..])).unwrap();
            }
            objects.insert(&[128; 32], (1, &b"x"[..])).unwrap();
        }
        tx.commit().unwrap();
        let page = db.cas_page_after(None).unwrap();
        assert!(page.more);
        assert_eq!(page.entries.len(), 128);
        assert_eq!(
            db.cas_page_after(Some([127; 32])).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }

    #[test]
    fn cas_inventory_uses_the_store_limit_for_pages_and_pinned_rows() {
        const LARGE: u64 = 128 << 20;
        const PARTS: u64 = 8192;
        let manifest = vec![3u8; PARTS as usize * 32];
        let (exact, over) = ([1; 32], [2; 32]);
        for large in [false, true] {
            let dir = Dir::new();
            let store = if large {
                Store::open_large(&dir.0, LARGE, 8, 2 * PARTS, false).unwrap()
            } else {
                Store::open(&dir.0, LARGE, 8, 2 * PARTS).unwrap()
            };
            let tx = store.db.begin_write().unwrap();
            tx.open_table(OBJECTS)
                .unwrap()
                .insert(&exact, (LARGE as u32, manifest.as_slice()))
                .unwrap();
            tx.open_table(USAGE).unwrap().insert(0, (PARTS, 0)).unwrap();
            tx.commit().unwrap();
            let mut pinned = store.inventory().unwrap();
            let expected = Page {
                entries: vec![Entry {
                    kind: Kind::Cas,
                    digest: exact,
                    size: LARGE,
                    bytes: LARGE,
                    parts: PARTS,
                }],
                more: false,
            };
            if large {
                assert_eq!(store.cas_page_after(None).unwrap(), expected);
            } else {
                assert_eq!(
                    store.cas_page_after(None).unwrap_err().kind(),
                    ErrorKind::InvalidData
                );
            }

            // The new invalid row must affect the fresh sweep but not the pinned revision.
            let tx = store.db.begin_write().unwrap();
            tx.open_table(OBJECTS)
                .unwrap()
                .insert(&over, (LARGE as u32 + 1, manifest.as_slice()))
                .unwrap();
            tx.open_table(USAGE)
                .unwrap()
                .insert(0, (2 * PARTS, 0))
                .unwrap();
            tx.commit().unwrap();

            assert_eq!(
                store.cas_page_after(None).unwrap_err().kind(),
                ErrorKind::InvalidData
            );
            let mut fresh = store.inventory().unwrap();
            if large {
                assert_eq!(pinned.page(1).unwrap(), expected);
                assert_eq!(fresh.page(1).unwrap().entries[0].digest, exact);
            } else {
                assert_eq!(pinned.page(1).unwrap_err().kind(), ErrorKind::InvalidData);
            }
            assert_eq!(fresh.page(1).unwrap_err().kind(), ErrorKind::InvalidData);
            assert_eq!(fresh.page(1).unwrap_err().kind(), ErrorKind::InvalidInput);
        }
    }

    #[test]
    fn invalid_chunk_extents_disable_occupancy() {
        let dir = Dir::new();
        let mut db = Store::open(&dir.0, 1 << 20, 8, 16).unwrap();
        let key = digest(b"abc");
        db.put(key, b"abc").unwrap();
        db.enable_occupancy().unwrap();
        for location in [(0, 0), (0, 2), (1, 3), (u64::MAX, 3)] {
            let tx = db.db.begin_write().unwrap();
            tx.open_table(CHUNKS)
                .unwrap()
                .insert(&key, location)
                .unwrap();
            tx.commit().unwrap();
            assert_eq!(
                db.enable_occupancy().unwrap_err().kind(),
                ErrorKind::InvalidData
            );
            assert_eq!(db.inventory().unwrap().summary().indexed_bytes, None);
        }
    }

    #[test]
    fn pinned_metadata_survives_concurrent_changes_and_action_replacement() {
        let dir = Dir::new();
        let mut db = Store::open(&dir.0, 1 << 20, 8, 16).unwrap();
        let data = vec![7; 2 * 262144];
        let key = digest(&data);
        db.put(key, &data).unwrap();
        db.put_action(key, 1, b"one").unwrap();
        db.put_action(key, 2, b"").unwrap();
        let mut old = db.inventory().unwrap();
        let original = db.inventory_summary().unwrap();
        assert_eq!(original, *old.summary());
        assert_eq!(
            *old.summary(),
            Summary {
                objects: 1,
                chunks: 1,
                actions: 2,
                cas_parts: 2,
                action_bytes: 3,
                indexed_bytes: None,
                committed_end: 262144,
                tail_bytes: 0,
                segment_writable: true,
                bytes_quota: quota(1 << 20, 262147),
                objects_quota: quota(8, 3),
                parts_quota: quota(16, 4),
            }
        );
        let first = old.page(1).unwrap();
        assert!(first.more);
        assert_eq!(
            first.entries,
            [Entry {
                kind: Kind::Cas,
                digest: key,
                size: 524288,
                bytes: 524288,
                parts: 2
            }]
        );
        let writer = std::thread::spawn(move || {
            db.put(digest(b"new"), b"new").unwrap();
            db.put_action(key, 1, b"new action").unwrap();
            db.put_action(key, 3, b"x").unwrap();
            db
        });
        let db = writer.join().unwrap();
        assert_eq!(*old.summary(), original);
        let last = std::thread::spawn(move || old.page(2).unwrap())
            .join()
            .unwrap();
        assert!(!last.more);
        assert_eq!(
            last.entries,
            [
                Entry {
                    kind: Kind::Action,
                    digest: key,
                    size: 1,
                    bytes: 3,
                    parts: 1
                },
                Entry {
                    kind: Kind::Action,
                    digest: key,
                    size: 2,
                    bytes: 0,
                    parts: 1
                },
            ]
        );
        let mut fresh = db.inventory().unwrap();
        let live = db.inventory_summary().unwrap();
        assert_eq!(live, *fresh.summary());
        assert_eq!(
            *fresh.summary(),
            Summary {
                objects: 2,
                chunks: 2,
                actions: 3,
                cas_parts: 3,
                action_bytes: 11,
                indexed_bytes: None,
                committed_end: 262147,
                tail_bytes: 0,
                segment_writable: true,
                bytes_quota: quota(1 << 20, 262158),
                objects_quota: quota(8, 5),
                parts_quota: quota(16, 6),
            }
        );
        let all = fresh.page(32).unwrap();
        assert_eq!(all.entries.len(), 5);
        assert_eq!(all.entries[2].bytes, 10);
        assert!(!all.more);
    }

    #[test]
    fn quotas_charge_shared_parts_and_unpublished_tail_across_reopen() {
        const BLOCK: u64 = 256 << 10;
        let dir = Dir::new();
        let open = || Store::open(&dir.0, 3 * BLOCK + 12, 5, 6).unwrap();
        let mut db = open();
        db.enable_occupancy().unwrap();
        let prefix = vec![7; BLOCK as usize];
        let repeat = [prefix.as_slice(), &prefix].concat();
        let gap = vec![8; BLOCK as usize];
        let last = vec![9; BLOCK as usize];
        for data in [&prefix, &repeat, &repeat, &gap, &last] {
            db.put(digest(data), data).unwrap();
        }
        let action = digest(b"compile");
        db.put_action(action, 7, b"v1").unwrap();
        let mut pinned = db.inventory().unwrap();
        let before = *pinned.summary();
        assert_eq!(before.indexed_bytes, Some(3 * BLOCK));
        assert_eq!(before.bytes_quota, quota(3 * BLOCK + 12, 3 * BLOCK + 2));
        assert_eq!(before.objects_quota, quota(5, 5));
        assert_eq!(before.parts_quota, quota(6, 6));
        db.put_action(action, 7, b"next").unwrap();
        db.evict(digest(&gap), |_| Ok(vec![])).unwrap();
        db.payload.append(b"orphaned").unwrap();
        assert_eq!(
            db.put(digest(b"x"), b"x").unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        let after = *db.inventory().unwrap().summary();
        assert_eq!(after.indexed_bytes, Some(2 * BLOCK));
        assert_eq!(after.committed_end, 3 * BLOCK);
        assert_eq!(after.tail_bytes, 8);
        assert_eq!(after.action_bytes, 4);
        assert_eq!(after.bytes_quota, quota(3 * BLOCK + 12, 3 * BLOCK + 12));
        assert_eq!(after.objects_quota, quota(5, 4));
        assert_eq!(after.parts_quota, quota(6, 5));
        assert_eq!(
            db.inventory_files().observe().segment.apparent_bytes,
            Some(3 * BLOCK + 8)
        );
        assert_eq!(*pinned.summary(), before);
        let old_action = pinned.page(32).unwrap().entries.pop().unwrap();
        assert_eq!(old_action.bytes, 2);
        drop(pinned);
        drop(db);
        let mut db = open();
        db.enable_occupancy().unwrap();
        assert_eq!(*db.inventory().unwrap().summary(), after);
    }

    #[test]
    fn empty_store_and_metadata_only_snapshot_after_payload_loss() {
        let dir = Dir::new();
        let mut db = Store::open(&dir.0, 1024, 10, 10).unwrap();
        let mut empty = db.inventory().unwrap();
        db.put(digest(b"abc"), b"abc").unwrap();
        assert_eq!(
            empty.page(1).unwrap(),
            Page {
                entries: vec![],
                more: false
            }
        );
        std::fs::write(dir.0.join("payload.v1.seg"), b"").unwrap();
        assert!(db.get(digest(b"abc"), 3).is_err());
        let observed = db.inventory_files().observe();
        assert_eq!(observed.segment.apparent_bytes, Some(0));
        let index = dir.0.join("index.v1.redb").metadata().unwrap();
        assert_eq!(observed.index.apparent_bytes, Some(index.len()));
        assert_eq!(observed.index.allocated_bytes, Some(index.blocks() * 512));
        assert_eq!(
            observe_file(&dir.0.join("missing")),
            FileObservation::default()
        );
        assert_eq!(observe_file(&dir.0), FileObservation::default());
        assert_eq!(
            db.cas_page_after(None).unwrap().entries[0].digest,
            digest(b"abc")
        );
        let mut page = db.inventory().unwrap();
        assert_eq!(page.summary().bytes_quota, quota(1024, 3));
        assert_eq!(page.page(1).unwrap().entries[0].digest, digest(b"abc"));
    }

    #[test]
    fn capacity_observers_follow_growth_without_holding_store_locks() {
        let dir = Dir::new();
        let mut db = Store::open(&dir.0, 4096, 16, 16).unwrap();
        let files = db.inventory_files().clone();
        assert_eq!(files.observe().segment.apparent_bytes, Some(0));
        db.put(digest(b"abc"), b"abc").unwrap();
        assert_eq!(files.observe().segment.apparent_bytes, Some(3));
        drop(db);

        let reopened = Store::open_existing(&dir.0, 4096, 16, 16).unwrap();
        assert_eq!(
            reopened.get(digest(b"abc"), 3).unwrap(),
            Some(b"abc".to_vec())
        );
        assert_eq!(files.observe().segment.apparent_bytes, Some(3));
        drop(reopened);

        #[cfg(target_os = "linux")]
        {
            let pins = [&files.segment, &files.index].map(|path| File::open(path).unwrap());
            let db = Store::open_pinned(&dir.0, 4096, 16, 16, pins).unwrap();
            let pinned = db.inventory_files().clone();
            let prior = pinned.observe().index.apparent_bytes.unwrap();
            let parked = dir.0.join("parked-index");
            std::fs::rename(&files.index, &parked).unwrap();
            File::create_new(&files.index)
                .unwrap()
                .set_len(prior + 1)
                .unwrap();
            assert_eq!(pinned.observe().index.apparent_bytes, Some(prior));
            std::fs::rename(parked, &files.index).unwrap();
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn ordinary_strict_reopen_reports_its_original_index_after_path_swap() {
        let dir = Dir::new();
        let digest = digest(b"abc");
        let mut store = Store::open(&dir.0, 4096, 16, 16).unwrap();
        store.put(digest, b"abc").unwrap();
        drop(store);

        let store = Store::open_existing(&dir.0, 4096, 16, 16).unwrap();
        let files = store.inventory_files().clone();
        let initial = files.observe().index;
        let length = initial.apparent_bytes.unwrap();
        assert!(initial.filesystem_available_bytes.is_some());
        let parked = dir.0.join("original");
        std::fs::rename(&files.index, &parked).unwrap();
        File::create_new(&files.index)
            .unwrap()
            .set_len(length + 4096)
            .unwrap();
        assert_eq!(files.observe().index.apparent_bytes, Some(length));
        assert_eq!(store.get(digest, 3).unwrap().as_deref(), Some(&b"abc"[..]));
        std::fs::rename(parked, &files.index).unwrap();

        drop(store);
        let reopened = Store::open_existing(&dir.0, 4096, 16, 16).unwrap();
        assert_eq!(
            reopened.get(digest, 3).unwrap().as_deref(),
            Some(&b"abc"[..])
        );
        assert!(files.observe().index.apparent_bytes.is_some());
    }

    #[test]
    fn allocated_total_requires_both_samples_and_preserves_the_full_sum() {
        let mut files = StorageObservation {
            segment: FileObservation::default(),
            index: FileObservation::default(),
        };
        assert_eq!(files.total_allocated_bytes(), None);
        files.segment.allocated_bytes = Some(0);
        assert_eq!(files.total_allocated_bytes(), None);
        files.index.allocated_bytes = Some(0);
        assert_eq!(files.total_allocated_bytes(), Some(0));
        files.segment.allocated_bytes = Some(u64::MAX - 511);
        files.index.allocated_bytes = Some(u64::MAX - 511);
        assert_eq!(files.total_allocated_bytes(), Some((1u128 << 65) - 1024));
    }

    #[test]
    fn filesystem_headroom_preserves_zero_and_rejects_invalid_counts() {
        assert_eq!(available_bytes(0, 4096, 512), Some(0));
        assert_eq!(available_bytes(123, 999, 4096), Some(503808));
        assert_eq!(available_bytes(1, 3, 0), None);
        assert_eq!(available_bytes(3, 1, 512), None);
        assert_eq!(available_bytes(u64::MAX, u64::MAX, 512), None);
    }

    #[test]
    fn bounded_page_never_decodes_the_next_manifest() {
        let dir = Dir::new();
        let mut db = Store::open(&dir.0, 1024, 64, 64).unwrap();
        let data: Vec<_> = (0..33u8).map(|n| [n]).collect();
        let items: Vec<_> = data.iter().map(|d| (digest(d), d.as_slice())).collect();
        assert!(db.put_batch(&items).unwrap().iter().all(Result::is_ok));
        let mut keys: Vec<_> = items.iter().map(|(k, _)| *k).collect();
        keys.sort_unstable();
        let tx = db.db.begin_write().unwrap();
        tx.open_table(OBJECTS)
            .unwrap()
            .insert(&keys[32], (1, &b"x"[..]))
            .unwrap();
        tx.commit().unwrap();
        let summary = db.inventory_summary().unwrap();
        assert_eq!(summary.objects, 33);
        let mut snapshot = db.inventory().unwrap();
        assert_eq!(*snapshot.summary(), summary);
        for n in [0, 33, usize::MAX] {
            assert_eq!(
                snapshot.page(n).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
        }
        let first = snapshot.page(32).unwrap();
        assert!(first.more);
        assert_eq!(
            first.entries.iter().map(|r| r.digest).collect::<Vec<_>>(),
            keys[..32]
        );
        assert_eq!(snapshot.page(1).unwrap_err().kind(), ErrorKind::InvalidData);
    }
}

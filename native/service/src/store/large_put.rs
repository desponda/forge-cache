//! Verify and plan an upload in one pass, then replay only missing chunks.

use super::{
    CHUNKS, Key, LARGE_OBJECT_LIMIT, OBJECT_LIMIT, OBJECTS, Store, USAGE, action_usage,
    chunk_window::ChunkWindow, corrupt, digest, full,
};
use forge_storage::segment::Location;
use redb::{Durability, ReadableTable, ReadableTableMetadata};
mod layout;
use layout::Layout;

#[cfg(test)]
mod repeat_tests;
use std::{
    collections::HashMap,
    io::{self, Error, ErrorKind, Read, Seek, SeekFrom},
};

const FRAME: usize = 64 << 10;
const GROUP_BYTES: usize = 4 << 20;
const GROUP_CHUNKS: usize = 64;

pub(super) mod cycle;

#[derive(Clone)]
struct Part {
    hash: Key,
    offset: u64,
    len: usize,
}

#[derive(Default)]
struct Plan {
    manifest: Vec<Key>,
    missing: Vec<Part>,
    missing_bytes: u64,
}

enum Source<'a, R> {
    Unverified(&'a mut R),
    Staged(&'a mut R, Vec<Part>),
    Repeat(Vec<Part>),
}

/// Verify a possible duplicate of a large object without retaining its body.
/// No content can be inserted through this path. A caller that needs to admit
/// new objects must use a replayable source such as [Store::prepare_large].
pub struct LargeRepeat {
    key: Key,
    size: u64,
    layout: Layout,
}

impl LargeRepeat {
    pub fn new(key: Key, size: u64) -> io::Result<Self> {
        validate_size(size)?;
        Ok(Self {
            key,
            size,
            layout: Layout::new(key, size),
        })
    }

    /// Supply consecutive bytes in request order. Any error is terminal.
    pub fn push(&mut self, frame: &[u8]) -> io::Result<()> {
        self.layout.push(frame)
    }

    /// After clean EOF, finish the incoming digest and chunk layout. The
    /// returned operation rechecks the manifest and stored extents against
    /// that layout under the same admission rules as a staged duplicate.
    pub fn prepare(self) -> io::Result<impl FnOnce(&mut Store) -> io::Result<()>> {
        let Self { key, size, layout } = self;
        let layout = layout.finish()?;
        Ok(move |store: &mut Store| {
            store.require_large_append_only()?;
            store.run_index_mutation(|store| {
                store.admit_large(key, size, Source::<io::Empty>::Repeat(layout))
            })
        })
    }
}

impl Store {
    /// Verify and append a sealed scratch object, replaying only missing chunks.
    /// The reader must allow absolute seeks and the input must stay immutable.
    /// An error after append starts may leave a charged, unpublished suffix.
    pub fn put_large(
        &mut self,
        key: Key,
        size: u64,
        mut reader: impl Read + Seek,
    ) -> io::Result<()> {
        self.require_large_append_only()?;
        validate_size(size)?;
        self.run_index_mutation(|store| {
            store.admit_large(key, size, Source::Unverified(&mut reader))
        })
    }

    /// Authenticate the entire upload and record its chunk layout before
    /// taking the store's writer lock. The returned operation owns its input
    /// and resolves every chunk against the current store when invoked.
    /// Replayed bytes must match the digest and length recorded by the scan.
    pub fn prepare_large<R: Read + Seek>(
        key: Key,
        size: u64,
        mut reader: R,
    ) -> io::Result<impl FnOnce(&mut Self) -> io::Result<()>> {
        validate_size(size)?;
        let layout = scan(key, size, &mut reader)?;
        Ok(move |store: &mut Self| {
            store.require_large_append_only()?;
            store.run_index_mutation(|store| {
                store.admit_large(key, size, Source::Staged(&mut reader, layout))
            })
        })
    }

    fn admit_large<R: Read + Seek>(
        &mut self,
        key: Key,
        size: u64,
        source: Source<'_, R>,
    ) -> io::Result<()> {
        self.payload.ensure_writable()?;
        let start = self.payload.len();
        let inserted;
        let reused;
        let mut tx = self.index()?.begin_write().map_err(Error::other)?;
        tx.set_durability(Durability::Immediate);
        {
            let mut objects = tx.open_table(OBJECTS).map_err(Error::other)?;
            let mut usage = tx.open_table(USAGE).map_err(Error::other)?;
            let mut chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
            let (actions, action_bytes) = action_usage(&usage)?;
            let (parts, committed_end) = usage
                .get(0)
                .map_err(Error::other)?
                .ok_or_else(corrupt)?
                .value();
            self.require_clean_large_tail(committed_end)?;
            let (layout, reader) = match source {
                Source::Unverified(reader) => (scan(key, size, reader)?, Some(reader)),
                Source::Staged(reader, layout) => (layout, Some(reader)),
                Source::Repeat(layout) => (layout, None),
            };
            let plan = self.plan_large(layout, &chunks, committed_end)?;
            self.check_space(|| (plan.missing_bytes, 0))?;
            if let Some(existing) = objects.get(&key).map_err(Error::other)? {
                let (len, manifest) = existing.value();
                if u64::from(len) != size
                    || manifest != plan.manifest.as_flattened()
                    || !plan.missing.is_empty()
                {
                    return Err(corrupt());
                }
                return Ok(());
            }
            // No manifest means no acknowledgement for a scratch-free stream.
            // Even if every extent is resident, only a staged upload can publish.
            let reader = reader.ok_or_else(corrupt)?;
            if objects.len().map_err(Error::other)? >= self.max_objects.saturating_sub(actions) {
                return Err(full());
            }
            let next_parts = parts
                .checked_add(plan.manifest.len() as u64)
                .filter(|&n| n <= self.max_parts.saturating_sub(actions))
                .ok_or_else(full)?;
            inserted = plan.missing_bytes;
            // An exclusively audited gap was already free before this owner
            // started serving. A current read can reach only live blocks.
            let offset = self.large_gap.as_ref().and_then(|gap| {
                (inserted != 0 && inserted.next_multiple_of(4096) <= gap.end - gap.start)
                    .then_some(gap.start)
            });
            reused = offset.map(|start| start + inserted.next_multiple_of(4096));
            let end = start
                .checked_add(if offset.is_some() { 0 } else { inserted })
                .filter(|&n| {
                    n <= self.max_bytes.saturating_sub(action_bytes) && n <= i64::MAX as u64
                })
                .ok_or_else(full)?;
            store_missing(&mut self.payload, reader, &plan, &mut chunks, offset)?;
            objects
                .insert(&key, (size as u32, plan.manifest.as_flattened()))
                .map_err(Error::other)?;
            usage.insert(0, (next_parts, end)).map_err(Error::other)?;
        }
        let indexed = self.indexed_bytes.take();
        self.commit(tx)?;
        if let (Some(gap), Some(next)) = (&mut self.large_gap, reused) {
            gap.start = next;
        }
        self.indexed_bytes = indexed.and_then(|n| n.checked_add(inserted));
        Ok(())
    }

    fn plan_large(
        &self,
        layout: Vec<Part>,
        chunks: &impl ReadableTable<&'static Key, (u64, u32)>,
        committed_end: u64,
    ) -> io::Result<Plan> {
        let mut plan = Plan::default();
        let mut seen = HashMap::new();
        for part in layout {
            let Part { hash, len, .. } = part;
            plan.manifest.push(hash);
            if let Some(previous) = seen.insert(hash, len) {
                if previous != len {
                    return Err(corrupt());
                }
            } else if let Some(row) = chunks.get(&hash).map_err(Error::other)? {
                let (offset, stored_len) = row.value();
                if stored_len as usize != len
                    || offset
                        .checked_add(u64::from(stored_len))
                        .is_none_or(|end| end > committed_end)
                {
                    return Err(corrupt());
                }
                // A verified layout binds the incoming bytes to this digest
                // and length. Re-read and verify the actual stored extent.
                self.payload.read(&Location {
                    offset,
                    len: stored_len,
                    digest: hash,
                })?;
            } else {
                plan.missing.push(part);
                plan.missing_bytes += len as u64;
            }
        }
        Ok(plan)
    }
}

fn validate_size(size: u64) -> io::Result<()> {
    if size <= OBJECT_LIMIT as u64 || size > LARGE_OBJECT_LIMIT as u64 {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            "invalid large object length",
        ));
    }
    Ok(())
}

fn scan(key: Key, size: u64, reader: &mut (impl Read + Seek)) -> io::Result<Vec<Part>> {
    seek(reader, 0)?;
    let mut layout = Layout::new(key, size);
    let mut frame = vec![0; FRAME];
    let mut remaining = size;
    while remaining != 0 {
        let take = remaining.min(FRAME as u64) as usize;
        let frame = &mut frame[..take];
        reader.read_exact(frame)?;
        layout.push(frame)?;
        remaining -= take as u64;
    }
    loop {
        match reader.read(&mut frame[..1]) {
            Ok(0) => break,
            Ok(_) => {
                return Err(Error::new(
                    ErrorKind::InvalidInput,
                    "excess large object data",
                ));
            }
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    layout.finish()
}

fn seek(reader: &mut impl Seek, offset: u64) -> io::Result<()> {
    if reader.seek(SeekFrom::Start(offset))? != offset {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "incorrect large object scratch offset",
        ));
    }
    Ok(())
}

fn store_missing(
    segment: &mut forge_storage::segment::Segment,
    reader: &mut (impl Read + Seek),
    plan: &Plan,
    chunks: &mut redb::Table<'_, &'static Key, (u64, u32)>,
    gap: Option<u64>,
) -> io::Result<()> {
    if plan.missing.is_empty() {
        return Ok(());
    }
    let mut offset = match gap {
        Some(start) => segment.reuse_transaction(start, plan.missing_bytes, |window| {
            replay_missing(reader, plan, window)
        })?,
        None => segment.append_transaction(plan.missing_bytes, |window| {
            replay_missing(reader, plan, window)
        })?,
    };
    // Index only a completely synchronized extent, including the final
    // partial group. No scratch bytes are read again for this step.
    for chunk in &plan.missing {
        chunks
            .insert(&chunk.hash, (offset, chunk.len as u32))
            .map_err(Error::other)?;
        offset += chunk.len as u64;
    }
    Ok(())
}

fn replay_missing(
    reader: &mut (impl Read + Seek),
    plan: &Plan,
    window: &mut forge_storage::segment::AppendWindow<'_>,
) -> io::Result<()> {
    let mut buffer = vec![0; (plan.missing_bytes as usize).min(GROUP_BYTES)];
    let mut lengths = [0; GROUP_CHUNKS];
    let mut pending = plan.missing.as_slice();
    while !pending.is_empty() {
        let mut size = 0;
        let mut count = 0;
        for chunk in pending.iter().take(GROUP_CHUNKS) {
            if chunk.len == 0 {
                return Err(corrupt());
            }
            if chunk.len > GROUP_BYTES - size {
                break;
            }
            lengths[count] = chunk.len;
            count += 1;
            size += chunk.len;
        }
        if count == 0 {
            return Err(corrupt());
        }
        let (group, rest) = pending.split_at(count);
        let packed = buffer.get_mut(..size).ok_or_else(corrupt)?;
        let mut staging = &mut *packed;
        // Reused and repeated chunks may leave holes in the scratch offsets.
        // Keep packed output in manifest order and read only contiguous runs.
        for run in group
            .chunk_by(|left, right| left.offset.checked_add(left.len as u64) == Some(right.offset))
        {
            let run_len = run.iter().map(|chunk| chunk.len).sum();
            let (run_bytes, tail) = staging.split_at_mut(run_len);
            seek(reader, run[0].offset)?;
            reader.read_exact(run_bytes)?;

            let mut verified: &[u8] = run_bytes;
            for chunk in run {
                let (part, rest) = verified.split_at(chunk.len);
                if digest(part) != chunk.hash {
                    return Err(Error::new(
                        ErrorKind::InvalidData,
                        "large object scratch changed",
                    ));
                }
                verified = rest;
            }
            staging = tail;
        }
        window.write_packed(packed, &lengths[..count])?;
        pending = rest;
    }
    Ok(())
}

#[cfg(test)]
mod packed_replay;
#[cfg(test)]
mod prepared_recovery;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{cas_dir::Dir, failed_sync::inject_with_cache_size};
    use forge_storage::{segment::Location, split};
    use sha2::{Digest, Sha256};
    use std::cell::Cell;
    use std::{
        fs::{self, OpenOptions},
        io::Cursor,
        os::unix::fs::FileExt,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering::SeqCst},
        },
    };

    const CHUNK: usize = 256 << 10;
    const SIZE: usize = OBJECT_LIMIT + 1;

    fn inventory(store: &Store, key: Key) -> (Option<Vec<u8>>, u64, (u64, u64)) {
        let tx = store.db.begin_read().unwrap();
        let objects = tx.open_table(OBJECTS).unwrap();
        let chunks = tx.open_table(CHUNKS).unwrap();
        let usage = tx.open_table(USAGE).unwrap();
        let object = objects.get(&key).unwrap().map(|row| {
            let (size, manifest) = row.value();
            assert_eq!(size, SIZE as u32);
            manifest.to_vec()
        });
        (
            object,
            chunks.len().unwrap(),
            usage.get(0).unwrap().unwrap().value(),
        )
    }

    #[test]
    fn rejects_bad_digest_or_length_before_any_append() {
        let dir = Dir::new();
        let mut store = Store::open_large(&dir.0, 64 << 20, 2, 128, false).unwrap();
        let data = vec![7; SIZE];
        let key = digest(&data);
        for (key, size, error) in [
            ([0; 32], SIZE as u64, ErrorKind::InvalidInput),
            (key, SIZE as u64 + 1, ErrorKind::UnexpectedEof),
            (key, SIZE as u64 - 1, ErrorKind::InvalidInput),
            (key, LARGE_OBJECT_LIMIT as u64 + 1, ErrorKind::InvalidInput),
        ] {
            assert_eq!(
                store
                    .put_large(key, size, Cursor::new(&data))
                    .unwrap_err()
                    .kind(),
                error
            );
            assert_eq!(store.payload.len(), 0);
            assert_eq!(inventory(&store, key), (None, 0, (0, 0)));
        }
        // A valid declared size above the small limit with trailing data.
        let mut overlong = data;
        overlong.push(7);
        assert_eq!(
            store
                .put_large(key, SIZE as u64, Cursor::new(overlong))
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(store.payload.len(), 0);
        assert_eq!(inventory(&store, key), (None, 0, (0, 0)));
    }

    struct Counted<'a> {
        input: Cursor<&'a [u8]>,
        bytes: &'a Cell<usize>,
    }

    impl Read for Counted<'_> {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            let n = self.input.read(buffer)?;
            self.bytes.set(self.bytes.get() + n);
            Ok(n)
        }
    }

    impl Seek for Counted<'_> {
        fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
            self.input.seek(from)
        }
    }

    #[test]
    fn prepared_upload_scans_once_and_replays_only_missing_bytes() {
        let dir = Dir::new();
        let mut store = Store::open_large(&dir.0, 64 << 20, 4, 128, false).unwrap();
        let data = vec![7; SIZE];
        let key = digest(&data);
        let established = &data[..CHUNK];
        let shared = digest(established);
        let tail = digest(&[7]);

        let bytes = Cell::new(0);
        let source = || Counted {
            input: Cursor::new(&data),
            bytes: &bytes,
        };
        let commit = Store::prepare_large(key, SIZE as u64, source()).unwrap();
        assert_eq!(bytes.get(), SIZE);
        assert_eq!(inventory(&store, key), (None, 0, (0, 0)));
        // A concurrent admission can supply a chunk after preparation.
        store.put(shared, established).unwrap();
        commit(&mut store).unwrap();
        assert_eq!(bytes.get(), SIZE + 1);
        let manifest = [vec![shared; 64], vec![tail]].concat();
        let end = CHUNK as u64 + 1;
        assert_eq!(
            inventory(&store, key),
            (Some(manifest.as_flattened().to_vec()), 2, (66, end))
        );
        assert_eq!(store.payload.len(), end);

        bytes.set(0);
        let duplicate = Store::prepare_large(key, SIZE as u64, source()).unwrap();
        duplicate(&mut store).unwrap();
        assert_eq!(bytes.get(), SIZE);
        assert_eq!(store.payload.len(), end);

        let check_reused = Store::prepare_large(key, SIZE as u64, source()).unwrap();
        let segment = OpenOptions::new()
            .write(true)
            .open(dir.0.join("payload.v1.seg"))
            .unwrap();
        segment.write_all_at(b"x", 0).unwrap();
        assert_eq!(
            check_reused(&mut store).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(bytes.get(), 2 * SIZE);
        segment.write_all_at(&[7], 0).unwrap();
        assert_eq!(store.payload.len(), end);
        assert_eq!(
            inventory(&store, key),
            (Some(manifest.as_flattened().to_vec()), 2, (66, end))
        );
    }

    #[test]
    fn charges_every_reference_but_writes_only_new_unique_chunks() {
        let dir = Dir::new();
        let data = vec![7; SIZE];
        let key = digest(&data);
        let result = digest(&data[..CHUNK]);
        let mut store = Store::open_large(&dir.0, CHUNK as u64 + 4, 4, 70, false).unwrap();
        store.put(result, &data[..CHUNK]).unwrap();
        store.indexed_bytes = Some(CHUNK as u64);
        store.put_action(result, CHUNK as u64, b"ac").unwrap();
        store
            .put_large(key, SIZE as u64, Cursor::new(&data))
            .unwrap();
        let expected: Vec<_> = split(&data).map(digest).collect();
        assert_eq!(expected.len(), 65);
        let end = CHUNK as u64 + 1;
        assert_eq!(store.payload.len(), end);
        assert_eq!(store.indexed_bytes, Some(end));
        assert_eq!(
            inventory(&store, key),
            (Some(expected.as_flattened().to_vec()), 2, (66, end))
        );
        drop(store);

        let mut reopened = Store::open_large(&dir.0, CHUNK as u64 + 4, 4, 70, true).unwrap();
        reopened
            .put_large(key, SIZE as u64, Cursor::new(&data))
            .unwrap();
        assert_eq!(reopened.payload.len(), end);
        assert_eq!(
            reopened.get_action(result, CHUNK as u64).unwrap(),
            Some(b"ac".to_vec())
        );
        let file = OpenOptions::new()
            .write(true)
            .open(dir.0.join("payload.v1.seg"))
            .unwrap();
        file.write_all_at(b"x", end - 1).unwrap();
        assert_eq!(
            reopened
                .put_large(key, SIZE as u64, Cursor::new(&data))
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
        file.write_all_at(&[7], end - 1).unwrap();

        let tx = reopened.db.begin_write().unwrap();
        {
            let mut objects = tx.open_table(OBJECTS).unwrap();
            let mut reordered = expected;
            reordered.rotate_right(1);
            objects
                .insert(&key, (SIZE as u32, reordered.as_flattened()))
                .unwrap();
        }
        tx.commit().unwrap();
        assert_eq!(
            reopened
                .put_large(key, SIZE as u64, Cursor::new(&data))
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
    }

    #[test]
    fn refusal_preserves_payload_and_all_charges() {
        let data = vec![7; SIZE];
        let key = digest(&data);
        for (bytes, objects, parts, reserve) in [
            (CHUNK as u64 + 1, 2, 66, 0),
            (CHUNK as u64 + 2, 1, 66, 0),
            (CHUNK as u64 + 2, 2, 65, 0),
            (CHUNK as u64 + 2, 2, 66, u64::MAX),
        ] {
            let dir = Dir::new();
            let mut store = Store::open_large(&dir.0, bytes, objects, parts, false).unwrap();
            store.put_action([3; 32], 1, b"a").unwrap();
            store.set_min_free_bytes(reserve);
            assert_eq!(
                store
                    .put_large(key, SIZE as u64, Cursor::new(&data))
                    .unwrap_err()
                    .kind(),
                ErrorKind::StorageFull
            );
            assert_eq!(store.payload.len(), 0);
            assert_eq!(inventory(&store, key), (None, 0, (0, 0)));
            assert_eq!(store.get_action([3; 32], 1).unwrap(), Some(b"a".to_vec()));
        }
    }

    #[test]
    fn fully_shared_object_waits_for_tail_recovery() {
        let dir = Dir::new();
        let data = vec![7; SIZE];
        let key = digest(&data);
        let mut store = Store::open_large(&dir.0, CHUNK as u64 + 8, 3, 67, false).unwrap();
        for part in [&data[..CHUNK], &data[CHUNK..CHUNK + 1]] {
            store.put(digest(part), part).unwrap();
        }
        let committed = CHUNK as u64 + 1;
        store.payload.append(b"tail").unwrap();
        for error in [
            store.put(digest(b"x"), b"x").unwrap_err(),
            store
                .put_large(key, SIZE as u64, Cursor::new(&data))
                .unwrap_err(),
        ] {
            assert_eq!(error.kind(), ErrorKind::Other);
            assert!(error.to_string().contains("reopen"));
        }
        assert_eq!(inventory(&store, key), (None, 2, (2, committed)));
        assert_eq!(store.payload.len(), committed + 4);
        drop(store);
        let mut store = Store::open_large(&dir.0, CHUNK as u64 + 8, 3, 67, true).unwrap();
        assert_eq!(store.payload.len(), committed);
        store.indexed_bytes = Some(committed);
        store
            .put_large(key, SIZE as u64, Cursor::new(&data))
            .unwrap();
        assert_eq!(store.payload.len(), committed);
        assert_eq!(store.indexed_bytes, Some(committed));
        let (manifest, chunks, usage) = inventory(&store, key);
        assert_eq!(manifest.unwrap().len(), 65 * 32);
        assert_eq!((chunks, usage), (2, (67, committed)));
    }

    pub(super) struct ChangedScratch<'a> {
        pub(super) input: Cursor<&'a [u8]>,
        pub(super) passes: u8,
    }

    impl Seek for ChangedScratch<'_> {
        fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
            if from == SeekFrom::Start(0) {
                self.passes += 1;
            }
            self.input.seek(from)
        }
    }

    impl Read for ChangedScratch<'_> {
        fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
            let change = self.passes > 1 && self.input.position() == GROUP_BYTES as u64;
            let read = self.input.read(bytes)?;
            if change && read > 0 {
                bytes[0] ^= 1;
            }
            Ok(read)
        }
    }

    #[test]
    fn second_pass_failure_leaves_only_an_unpublished_suffix() {
        let mut data = vec![7; SIZE];
        for (index, chunk) in data.chunks_mut(CHUNK).enumerate() {
            chunk[0] = index as u8;
        }
        assert!(
            split(&data)
                .map(<[u8]>::len)
                .eq([CHUNK; 64].into_iter().chain([1]))
        );
        let key = digest(&data);
        let dir = Dir::new();
        let capacity = SIZE as u64 + 5;
        let mut store = Store::open_large(&dir.0, capacity, 2, 66, false).unwrap();
        let prior = digest(b"prior");
        store.put(prior, b"prior").unwrap();
        store.indexed_bytes = Some(5);
        let broken = ChangedScratch {
            input: Cursor::new(&data),
            passes: 0,
        };
        let commit = Store::prepare_large(key, SIZE as u64, broken).unwrap();
        assert_eq!(
            commit(&mut store).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        // The first window reached disk. Its unsynced suffix must stay
        // unpublished and the full reservation remains fenced until reopen.
        assert_eq!(
            std::fs::metadata(dir.0.join("payload.v1.seg"))
                .unwrap()
                .len(),
            GROUP_BYTES as u64 + 5
        );
        assert_eq!(store.payload.len(), capacity);
        assert!(store.payload.ensure_writable().is_err());
        assert_eq!(store.indexed_bytes, Some(5));
        assert_eq!(inventory(&store, key), (None, 1, (1, 5)));
        assert_eq!(store.get(prior, 5).unwrap(), Some(b"prior".to_vec()));
        drop(store);

        let mut reopened = Store::open_large(&dir.0, capacity, 2, 66, true).unwrap();
        assert_eq!(inventory(&reopened, key), (None, 1, (1, 5)));
        assert_eq!(reopened.get(prior, 5).unwrap(), Some(b"prior".to_vec()));
        reopened
            .put_large(key, SIZE as u64, Cursor::new(&data))
            .unwrap();
        let (manifest, count, (parts, end)) = inventory(&reopened, key);
        assert_eq!((count, parts, end), (66, 66, capacity));
        let txn = reopened.db.begin_read().unwrap();
        let chunks = txn.open_table(CHUNKS).unwrap();
        let mut reconstructed = Sha256::new();
        let manifest = manifest.unwrap();
        assert_eq!(manifest.len(), 65 * 32);
        for (hash, expected) in manifest.as_chunks::<32>().0.iter().zip(split(&data)) {
            let (offset, len) = chunks.get(hash).unwrap().unwrap().value();
            let bytes = reopened
                .payload
                .read(&Location {
                    offset,
                    len,
                    digest: *hash,
                })
                .unwrap();
            assert_eq!(bytes, expected);
            reconstructed.update(bytes);
        }
        assert_eq!(Key::from(reconstructed.finalize()), key);
    }

    #[test]
    fn post_payload_index_error_fences_large_owner_and_retry_fits_after_reopen() {
        let dir = Dir::new();
        let payload = dir.0.join("payload.v1.seg");
        let prior = b"prior";
        let prior_key = digest(prior);
        let prior_end = prior.len() as u64;
        let action = b"acknowledged action";
        let action_key = digest(b"action key");
        let data = vec![7; SIZE];
        let key = digest(&data);
        // The retry has 65 logical parts but only two unique physical chunks.
        let staged_end = prior_end + CHUNK as u64 + 1;
        let capacity = staged_end + action.len() as u64;
        let reopen = || Store::open_large(&dir.0, capacity, 3, 67, true).unwrap();
        let mut store = Store::open_large(&dir.0, capacity, 3, 67, false).unwrap();
        store.put(prior_key, prior).unwrap();
        store.put_action(action_key, 1, action).unwrap();
        store.enable_occupancy().unwrap();
        let fault = inject_with_cache_size(&mut store, &dir.0, 0);
        let notices = Arc::new(AtomicUsize::new(0));
        let signal = notices.clone();
        store.on_commit_failure(move || {
            signal.fetch_add(1, SeqCst);
        });

        let (_, syncs) = fault.io_counts();
        fault.arm_post_payload_write(&payload, staged_end);
        let error = store
            .put_large(key, SIZE as u64, Cursor::new(&data))
            .unwrap_err();
        assert!(error.to_string().contains("injected redb write"), "{error}");
        assert!(fault.write_failed());
        assert_eq!(fault.io_counts().1, syncs);
        assert_eq!(
            store.indexed_bytes,
            Some(prior_end),
            "fault reached Store::commit"
        );
        assert_eq!(fs::metadata(&payload).unwrap().len(), staged_end);
        assert_eq!(notices.load(SeqCst), 1);
        assert!(store.get(prior_key, prior_end).is_err());
        assert!(store.get_action(action_key, 1).is_err());
        assert!(
            store
                .put_large(key, SIZE as u64, Cursor::new(&data))
                .is_err()
        );
        assert_eq!(notices.load(SeqCst), 1);
        assert_eq!(fs::metadata(&payload).unwrap().len(), staged_end);
        drop(store);

        let mut store = reopen();
        assert_eq!(fs::metadata(&payload).unwrap().len(), prior_end);
        assert_eq!(inventory(&store, key), (None, 1, (1, prior_end)));
        assert_eq!(
            store.get(prior_key, prior_end).unwrap().as_deref(),
            Some(prior.as_slice())
        );
        assert_eq!(
            store.get_action(action_key, 1).unwrap().as_deref(),
            Some(action.as_slice())
        );
        store
            .put_large(key, SIZE as u64, Cursor::new(&data))
            .unwrap();
        assert_eq!(fs::metadata(&payload).unwrap().len(), staged_end);
        drop(store);

        let store = reopen();
        assert_eq!(
            store.get(prior_key, prior_end).unwrap().as_deref(),
            Some(prior.as_slice())
        );
        assert_eq!(
            store.get_action(action_key, 1).unwrap().as_deref(),
            Some(action.as_slice())
        );
        assert_eq!(inventory(&store, key).2, (66, staged_end));
        let mut reader = store
            .large_read(key, SIZE as u64, 0..SIZE)
            .unwrap()
            .unwrap();
        let mut offset = 0;
        while let Some(chunk) = reader.next_chunk().unwrap() {
            assert!(
                data[offset..].starts_with(&chunk),
                "wrong bytes at {offset}"
            );
            offset += chunk.len();
        }
        assert_eq!(offset, SIZE);
    }
}

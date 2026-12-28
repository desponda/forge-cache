//! Fresh whole-object authentication followed by bounded range delivery.
use super::{
    CHUNKS, Key, LARGE_OBJECT_LIMIT, LargeSnapshot, OBJECT_LIMIT, OBJECTS, Store, USAGE, corrupt,
    trim_range,
};
use forge_storage::{
    segment::{Location, SegmentReader},
    split,
};
use sha2::{Digest, Sha256};
use std::{
    io::{self, Error, ErrorKind},
    ops::Range,
};

const MIN_SIZE: u64 = OBJECT_LIMIT as u64 + 1;
const MAX_SIZE: u64 = LARGE_OBJECT_LIMIT as u64;
const MIN_CHUNK: usize = 16 << 10;
const MAX_CHUNK: usize = 256 << 10;
const MAX_PARTS: usize = LARGE_OBJECT_LIMIT / MIN_CHUNK;
pub const LARGE_READ_BUFFER_LIMIT: usize = 128 << 10;

/// A verified slice of an append-only object. The segment lease excludes
/// extent reuse through the last read.
pub struct LargeRead {
    reader: SegmentReader,
    locations: Vec<Location>,
    next: usize,
    offset: usize,
    range: Range<usize>,
}

impl Store {
    /// Authenticate every stored byte and canonical chunk boundary before
    /// returning a reader, including for an empty requested range.
    pub fn large_read(
        &self,
        key: Key,
        size: u64,
        range: Range<usize>,
    ) -> io::Result<Option<LargeRead>> {
        self.large_read_while(key, size, range, || true)
    }

    /// Stop verification at a chunk boundary if the consumer is gone.
    /// A cancelled scan never yields a partially authenticated reader.
    pub fn large_read_while(
        &self,
        key: Key,
        size: u64,
        range: Range<usize>,
        live: impl Fn() -> bool,
    ) -> io::Result<Option<LargeRead>> {
        ReadSource::Store(self).streamed(key, size, range, live)
    }

    /// Capture a small range from the bytes used for full authentication.
    /// The result remains private until the entire manifest and digest pass.
    pub fn large_read_buffered_while(
        &self,
        key: Key,
        size: u64,
        range: Range<usize>,
        live: impl Fn() -> bool,
    ) -> io::Result<Option<Vec<u8>>> {
        ReadSource::Store(self).buffered(key, size, range, live)
    }
}

impl LargeSnapshot {
    /// Authenticate a large read against the pinned committed prefix.
    pub fn large_read_while(
        &self,
        key: Key,
        size: u64,
        range: Range<usize>,
        live: impl Fn() -> bool,
    ) -> io::Result<Option<LargeRead>> {
        ReadSource::Snapshot(self).streamed(key, size, range, live)
    }

    /// Capture a bounded slice only after full authentication at the pinned cut.
    pub fn large_read_buffered_while(
        &self,
        key: Key,
        size: u64,
        range: Range<usize>,
        live: impl Fn() -> bool,
    ) -> io::Result<Option<Vec<u8>>> {
        ReadSource::Snapshot(self).buffered(key, size, range, live)
    }
}

enum ReadSource<'a> {
    Store(&'a Store),
    Snapshot(&'a LargeSnapshot),
}

impl ReadSource<'_> {
    fn streamed(
        self,
        key: Key,
        size: u64,
        range: Range<usize>,
        live: impl Fn() -> bool,
    ) -> io::Result<Option<LargeRead>> {
        let Some((reader, locations)) =
            self.authenticate_large_read(key, size, &range, live, |_| {})?
        else {
            return Ok(None);
        };
        Ok(Some(LargeRead {
            reader,
            locations,
            next: 0,
            offset: 0,
            range,
        }))
    }

    fn buffered(
        self,
        key: Key,
        size: u64,
        range: Range<usize>,
        live: impl Fn() -> bool,
    ) -> io::Result<Option<Vec<u8>>> {
        if range.len() > LARGE_READ_BUFFER_LIMIT {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "large read buffer limit exceeded",
            ));
        }
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(range.len()).map_err(Error::other)?;
        let mut offset = 0;
        let authenticated = self.authenticate_large_read(key, size, &range, live, |part| {
            let end = offset + part.len();
            let start = offset.max(range.start);
            let stop = end.min(range.end);
            if start < stop {
                bytes.extend_from_slice(&part[start - offset..stop - offset]);
            }
            offset = end;
        })?;
        if authenticated.is_none() {
            return Ok(None);
        }
        if bytes.len() != range.len() {
            return Err(corrupt());
        }
        Ok(Some(bytes))
    }

    fn authenticate_large_read(
        self,
        key: Key,
        size: u64,
        range: &Range<usize>,
        live: impl Fn() -> bool,
        mut capture: impl FnMut(&[u8]),
    ) -> io::Result<Option<(SegmentReader, Vec<Location>)>> {
        if !(MIN_SIZE..=MAX_SIZE).contains(&size)
            || range.start > range.end
            || range.end as u64 > size
        {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "invalid large blob size or range",
            ));
        }
        if let Self::Store(store) = &self
            && store.format != super::StoreFormat::Cycle
        {
            store.require_large_append_only()?;
        }
        let check = || {
            if live() {
                Ok(())
            } else {
                Err(Error::new(ErrorKind::Interrupted, "large read abandoned"))
            }
        };
        check()?;
        let (reader, locations) = match self {
            Self::Store(store) => {
                let tx = store.index()?.begin_read().map_err(Error::other)?;
                let end = || {
                    let end = committed_end(&tx)?;
                    if end > store.payload.len() {
                        return Err(corrupt());
                    }
                    Ok(end)
                };
                let Some((locations, end)) =
                    Self::large_locations(&tx, key, size as usize, check, end)?
                else {
                    return Ok(None);
                };
                (store.payload.indexed_reader(end)?, locations)
            }
            Self::Snapshot(snapshot) => {
                let end = committed_end(&snapshot.tx)?;
                if end != snapshot.end {
                    return Err(corrupt());
                }
                let Some((locations, _)) =
                    Self::large_locations(&snapshot.tx, key, size as usize, check, || Ok(end))?
                else {
                    return Ok(None);
                };
                (snapshot.reader.clone(), locations)
            }
        };
        let mut whole = Sha256::new();
        let mut runs = locations.chunk_by(|left, right| left == right).peekable();
        while let Some(run) = runs.next() {
            check()?;
            // The large store is append-only under the segment lease. A run
            // refers to one stored extent, but every occurrence contributes
            // its bytes to the ordered whole-object digest.
            let mut data = read_part(&reader, &run[0])?;
            let len = data.len();
            if (run.len() > 1 || runs.peek().is_some()) && len < MAX_CHUNK {
                // On an isolated chunk split() accepts EOF as a boundary.
                // Give it one extra byte so a nonfinal end must be a real
                // boundary. The byte's value cannot affect an earlier cut.
                data.try_reserve_exact(1).map_err(Error::other)?;
                data.push(0);
            }
            if split(&data).next().map(<[u8]>::len) != Some(len) {
                return Err(corrupt());
            }
            for _ in run {
                check()?;
                let part = &data[..len];
                whole.update(part);
                capture(part);
            }
        }
        check()?;
        if Key::from(whole.finalize()) != key {
            return Err(corrupt());
        }
        Ok(Some((reader, locations)))
    }

    fn large_locations(
        tx: &redb::ReadTransaction,
        key: Key,
        size: usize,
        check: impl Fn() -> io::Result<()>,
        end: impl FnOnce() -> io::Result<u64>,
    ) -> io::Result<Option<(Vec<Location>, u64)>> {
        let objects = tx.open_table(OBJECTS).map_err(Error::other)?;
        let Some(record) = objects.get(&key).map_err(Error::other)? else {
            return Ok(None);
        };
        let (indexed, manifest) = record.value();
        if indexed as usize != size {
            return Ok(None);
        }
        let (keys, trailing) = manifest.as_chunks::<32>();
        if !trailing.is_empty()
            || keys.is_empty()
            || keys.len() > MAX_PARTS.min(size.div_ceil(MIN_CHUNK))
        {
            return Err(corrupt());
        }
        let committed_end = end()?;
        let chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
        let mut locations = Vec::with_capacity(keys.len());
        let mut remaining = size;
        for (i, digest) in keys.iter().enumerate() {
            check()?;
            let (offset, len) = chunks
                .get(digest)
                .map_err(Error::other)?
                .ok_or_else(corrupt)?
                .value();
            let bytes = len as usize;
            if !(1..=MAX_CHUNK).contains(&bytes)
                || (i + 1 != keys.len() && bytes < MIN_CHUNK)
                || offset
                    .checked_add(u64::from(len))
                    .is_none_or(|end| end > committed_end)
            {
                return Err(corrupt());
            }
            remaining = remaining.checked_sub(bytes).ok_or_else(corrupt)?;
            locations.push(Location {
                offset,
                len,
                digest: *digest,
            });
        }
        if remaining != 0 {
            return Err(corrupt());
        }
        Ok(Some((locations, committed_end)))
    }
}

fn committed_end(tx: &redb::ReadTransaction) -> io::Result<u64> {
    let usage = tx.open_table(USAGE).map_err(Error::other)?;
    let (_, end) = usage
        .get(0)
        .map_err(Error::other)?
        .ok_or_else(corrupt)?
        .value();
    Ok(end)
}

impl LargeRead {
    /// Revalidate one complete intersecting chunk and return only its
    /// requested bytes. A failing read cannot advance past the bad chunk.
    pub fn next_chunk(&mut self) -> io::Result<Option<Vec<u8>>> {
        while !self.range.is_empty() && self.offset < self.range.end {
            let location = self.locations.get(self.next).ok_or_else(corrupt)?;
            let end = self.offset + location.len as usize;
            if end > self.range.start {
                let data = read_part(&self.reader, location)?;
                let start = self.range.start.saturating_sub(self.offset);
                let stop = end.min(self.range.end) - self.offset;
                self.offset = end;
                self.next += 1;
                return Ok(Some(trim_range(data, start..stop)));
            }
            self.offset = end;
            self.next += 1;
        }
        Ok(None)
    }
}

fn read_part(reader: &SegmentReader, location: &Location) -> io::Result<Vec<u8>> {
    #[cfg(test)]
    read_cost::record_extent(location.len as usize);
    reader.read(location).map_err(|error| {
        if error.kind() == ErrorKind::UnexpectedEof {
            corrupt()
        } else {
            error
        }
    })
}

#[cfg(test)]
mod read_cost;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{cas_dir::Dir, digest};
    use forge_storage::segment::Segment;
    use std::{cell::Cell, fs::OpenOptions, os::unix::fs::FileExt, path::Path};

    // Pinned by running CDC v1's published rolling rule on the xorshift
    // sequence. This is a natural boundary before the maximum chunk size.
    const EARLY: usize = 95_866;
    const REPEATS: usize = 64;
    const TAIL: [u8; 29] = [9; 29];
    const SIZE: usize = EARLY + (REPEATS + 1) * MAX_CHUNK + TAIL.len();
    const DISK_LIMIT: u64 = 2 << 20;

    fn prefix() -> Vec<u8> {
        let mut word = 0x6d2b_79f5u32;
        (0..EARLY)
            .map(|_| {
                word ^= word << 13;
                word ^= word >> 17;
                word ^= word << 5;
                word as u8
            })
            .collect()
    }

    struct Fixture {
        store: Store,
        dir: Dir,
        key: Key,
        locations: [Location; 4],
        manifest: Vec<Key>,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = Dir::new();
            let mut store = Self::open(&dir.0);
            let [early, repeated, last] = [prefix(), vec![7; MAX_CHUNK], vec![8; MAX_CHUNK]];
            let [a, b, c, d] = [&early[..], &repeated, &last, &TAIL]
                .map(|body| store.payload.append(body).unwrap());
            let mut whole = Sha256::new();
            whole.update(&early);
            for _ in 0..REPEATS {
                whole.update(&repeated);
            }
            whole.update(&last);
            whole.update(TAIL);
            let key = Key::from(whole.finalize());
            let manifest = std::iter::once(a.digest)
                .chain(std::iter::repeat_n(b.digest, REPEATS))
                .chain([c.digest, d.digest])
                .collect::<Vec<_>>();
            let mut fixture = Self {
                store,
                dir,
                key,
                locations: [a, b, c, d],
                manifest,
            };
            let locations = fixture.locations.clone();
            let manifest = fixture.manifest.clone();
            fixture.install(&locations, manifest.as_flattened());
            fixture
        }

        fn open(path: &Path) -> Store {
            Store::open_large(path, DISK_LIMIT, 8, MAX_PARTS as u64, false).unwrap()
        }

        // Install raw index rows because the ordinary admission limit still
        // rejects a large write on this branch.
        fn install(&mut self, locations: &[Location], manifest: &[u8]) {
            let tx = self.store.db.begin_write().unwrap();
            {
                let mut chunks = tx.open_table(CHUNKS).unwrap();
                for location in locations {
                    chunks
                        .insert(&location.digest, (location.offset, location.len))
                        .unwrap();
                }
                tx.open_table(OBJECTS)
                    .unwrap()
                    .insert(&self.key, (SIZE as u32, manifest))
                    .unwrap();
                tx.open_table(USAGE)
                    .unwrap()
                    .insert(0, ((manifest.len() / 32) as u64, self.store.payload.len()))
                    .unwrap();
            }
            self.store.commit(tx).unwrap();
        }

        fn overwrite(&self, loc: usize, byte: u8) {
            OpenOptions::new()
                .write(true)
                .open(self.dir.0.join("payload.v1.seg"))
                .unwrap()
                .write_all_at(&[byte], self.locations[loc].offset)
                .unwrap();
        }

        fn range(&self, range: Range<usize>) -> io::Result<Option<LargeRead>> {
            self.store.large_read(self.key, SIZE as u64, range)
        }

        fn reject(&self, range: Range<usize>) {
            let error = self
                .range(range)
                .err()
                .expect("corrupt object was accepted");
            assert_eq!(error.kind(), ErrorKind::InvalidData, "{error}");
        }
    }

    #[test]
    fn authenticates_early_boundaries_repeats_and_clipped_ranges() {
        let fixture = Fixture::new();
        let mut clipped = fixture.range(EARLY - 5..EARLY + 7).unwrap().unwrap();
        let early = prefix();
        assert_eq!(clipped.next_chunk().unwrap().unwrap(), early[EARLY - 5..]);
        assert_eq!(clipped.next_chunk().unwrap().unwrap(), [7; 7]);
        assert!(clipped.next_chunk().unwrap().is_none());

        let repeated = EARLY + 2 * MAX_CHUNK;
        let mut clipped = fixture.range(repeated - 3..repeated + 5).unwrap().unwrap();
        assert_eq!(clipped.next_chunk().unwrap().unwrap(), [7; 3]);
        assert_eq!(clipped.next_chunk().unwrap().unwrap(), [7; 5]);
        assert!(clipped.next_chunk().unwrap().is_none());

        let mut eof = fixture.range(SIZE..SIZE).unwrap().unwrap();
        assert!(eof.next_chunk().unwrap().is_none());
        assert!(eof.next_chunk().unwrap().is_none());
    }

    #[test]
    fn snapshot_keeps_committed_object_and_prefix_after_append() {
        let mut fixture = Fixture::new();
        let snapshot = fixture.store.large_snapshot().unwrap();
        let next_tail = [10; TAIL.len()];
        let location = fixture.store.payload.append(&next_tail).unwrap();
        let mut manifest = fixture.manifest.clone();
        *manifest.last_mut().unwrap() = location.digest;
        let head = prefix();
        let mut whole = Sha256::new();
        whole.update(&head);
        let repeated = vec![7; MAX_CHUNK];
        for _ in 0..REPEATS {
            whole.update(&repeated);
        }
        whole.update(vec![8; MAX_CHUNK]);
        whole.update(next_tail);
        let next_key = Key::from(whole.finalize());
        let tx = fixture.store.db.begin_write().unwrap();
        tx.open_table(CHUNKS)
            .unwrap()
            .insert(&location.digest, (location.offset, location.len))
            .unwrap();
        tx.open_table(OBJECTS)
            .unwrap()
            .insert(&next_key, (SIZE as u32, manifest.as_flattened()))
            .unwrap();
        tx.open_table(USAGE)
            .unwrap()
            .insert(0, (2 * manifest.len() as u64, fixture.store.payload.len()))
            .unwrap();
        fixture.store.commit(tx).unwrap();

        let tail = SIZE - TAIL.len()..SIZE;
        assert!(
            snapshot
                .large_read_while(next_key, SIZE as u64, tail.clone(), || true)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            fixture
                .store
                .large_read_buffered_while(next_key, SIZE as u64, tail.clone(), || true)
                .unwrap()
                .unwrap(),
            next_tail
        );
        assert_eq!(
            snapshot
                .large_read_buffered_while(fixture.key, SIZE as u64, tail.clone(), || true)
                .unwrap()
                .unwrap(),
            TAIL
        );
        let mut read = snapshot
            .large_read_while(fixture.key, SIZE as u64, tail, || true)
            .unwrap()
            .unwrap();
        drop(snapshot);
        assert_eq!(read.next_chunk().unwrap().unwrap(), TAIL);
        assert!(read.next_chunk().unwrap().is_none());
    }

    #[test]
    fn snapshot_refuses_mixed_cut_cancellation_and_corrupted_tail() {
        let fixture = Fixture::new();
        let mut snapshot = fixture.store.large_snapshot().unwrap();
        let end = snapshot.end;
        snapshot.end += 1;
        let read = |key, live| snapshot.large_read_buffered_while(key, SIZE as u64, 0..1, || live);
        assert_eq!(
            read(fixture.key, true).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(
            read([0; 32], true).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        snapshot.end = end;
        let read =
            |live| snapshot.large_read_buffered_while(fixture.key, SIZE as u64, 0..1, || live);
        assert_eq!(read(false).unwrap_err().kind(), ErrorKind::Interrupted);
        fixture.overwrite(3, 0);
        assert_eq!(read(true).unwrap_err().kind(), ErrorKind::InvalidData);
    }

    #[test]
    fn buffered_large_ranges_authenticate_once_and_copy_only_the_requested_bytes() {
        let fixture = Fixture::new();
        let head = prefix();
        let cases = [
            (0..1, head[..1].to_vec()),
            (SIZE - 1..SIZE, TAIL[TAIL.len() - 1..].to_vec()),
            (SIZE..SIZE, Vec::new()),
            (
                0..LARGE_READ_BUFFER_LIMIT,
                [head.as_slice(), &vec![7; LARGE_READ_BUFFER_LIMIT - EARLY]].concat(),
            ),
            (
                SIZE - LARGE_READ_BUFFER_LIMIT..SIZE,
                [&vec![8; LARGE_READ_BUFFER_LIMIT - TAIL.len()][..], &TAIL].concat(),
            ),
            (EARLY - 5..EARLY + 7, [&head[EARLY - 5..], &[7; 7]].concat()),
            (
                EARLY + MAX_CHUNK - 5..EARLY + MAX_CHUNK + LARGE_READ_BUFFER_LIMIT - 5,
                vec![7; LARGE_READ_BUFFER_LIMIT],
            ),
        ];
        for (range, expected) in cases {
            read_cost::take();
            let result =
                fixture
                    .store
                    .large_read_buffered_while(fixture.key, SIZE as u64, range, || true);
            assert_eq!(result.unwrap().unwrap(), expected);
            assert_eq!(
                read_cost::take(),
                (4, EARLY + 2 * MAX_CHUNK + TAIL.len()),
                "buffering must avoid the delivery reread"
            );
        }

        let wider = 0..LARGE_READ_BUFFER_LIMIT + 1;
        assert_eq!(
            fixture
                .store
                .large_read_buffered_while(fixture.key, SIZE as u64, wider.clone(), || true)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(read_cost::take(), (0, 0));
        let mut streamed = fixture.range(wider.clone()).unwrap().unwrap();
        assert_eq!(read_cost::take(), (4, EARLY + 2 * MAX_CHUNK + TAIL.len()));
        assert_eq!(streamed.next_chunk().unwrap().unwrap(), head);
        assert_eq!(
            streamed.next_chunk().unwrap().unwrap(),
            vec![7; wider.len() - EARLY]
        );
        assert!(streamed.next_chunk().unwrap().is_none());
        assert_eq!(read_cost::take(), (2, EARLY + MAX_CHUNK));

        let mut full = fixture.range(0..SIZE).unwrap().unwrap();
        assert_eq!(read_cost::take(), (4, EARLY + 2 * MAX_CHUNK + TAIL.len()));
        assert_eq!(full.next_chunk().unwrap().unwrap(), head);
        for _ in 0..REPEATS {
            let chunk = full.next_chunk().unwrap().unwrap();
            assert_eq!(chunk.len(), MAX_CHUNK);
            assert!(chunk.iter().all(|&byte| byte == 7));
        }
        assert_eq!(full.next_chunk().unwrap().unwrap(), vec![8; MAX_CHUNK]);
        assert_eq!(full.next_chunk().unwrap().unwrap(), TAIL);
        assert!(full.next_chunk().unwrap().is_none());
        assert_eq!(read_cost::take(), (REPEATS + 3, SIZE));
    }

    #[test]
    fn buffered_large_range_rejects_corruption_outside_its_slice() {
        let fixture = Fixture::new();
        fixture.overwrite(3, 0);
        read_cost::take();
        let error = fixture
            .store
            .large_read_buffered_while(fixture.key, SIZE as u64, 0..1, || true)
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(read_cost::take(), (4, EARLY + 2 * MAX_CHUNK + TAIL.len()));
    }

    #[test]
    fn interrupts_verification_within_repeated_extents() {
        let fixture = Fixture::new();
        let range = 0..7;
        let checks = Cell::new(0);
        let mut reader = fixture
            .store
            .large_read_while(fixture.key, SIZE as u64, range.clone(), || {
                checks.set(checks.get() + 1);
                true
            })
            .unwrap()
            .unwrap();
        assert!(
            checks.get() >= 2 * REPEATS,
            "both the manifest walk and hashing must check repeated inputs"
        );
        assert_eq!(
            reader.next_chunk().unwrap().unwrap(),
            prefix()[range.clone()]
        );
        assert!(reader.next_chunk().unwrap().is_none());
        drop(reader);

        // Cancel during hashing, after the manifest walk. The corrupt tail
        // is outside the requested range and follows the repeat run.
        fixture.overwrite(3, 0);
        let stop_at = checks.get() - REPEATS / 2;
        checks.set(0);
        let error = fixture
            .store
            .large_read_while(fixture.key, SIZE as u64, range.clone(), || {
                let next = checks.get() + 1;
                checks.set(next);
                next < stop_at
            })
            .err()
            .expect("cancelled verification returned a result");
        assert_eq!(error.kind(), ErrorKind::Interrupted, "{error}");
        assert_eq!(checks.get(), stop_at, "checked again after cancellation");

        let error = fixture
            .store
            .large_read_while(fixture.key, SIZE as u64, range, || true)
            .err()
            .expect("live verification accepted a corrupt tail");
        assert_eq!(error.kind(), ErrorKind::InvalidData, "{error}");
    }

    #[test]
    fn a_reader_can_outlive_its_store_and_holds_the_segment_lock() {
        let fixture = Fixture::new();
        let mut read = fixture.range(SIZE - 34..SIZE).unwrap().unwrap();
        let Fixture { store, dir, .. } = fixture;
        drop(store);
        let segment = dir.0.join("payload.v1.seg");
        let error = Segment::open(&segment, DISK_LIMIT).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::WouldBlock);
        assert_eq!(read.next_chunk().unwrap().unwrap(), [8; 5]);
        assert_eq!(read.next_chunk().unwrap().unwrap(), TAIL);
        drop(read);
        assert!(Segment::open(&segment, DISK_LIMIT).is_ok());
    }

    #[test]
    fn catches_damage_outside_range_and_rechecks_touched_bytes() {
        let fixture = Fixture::new();
        assert!(fixture.store.verify(fixture.key, SIZE as u64).unwrap());
        assert!(
            fixture
                .store
                .get(fixture.key, SIZE as u64)
                .unwrap()
                .is_none()
        );
        assert!(
            fixture
                .store
                .get_range(fixture.key, SIZE as u64, 0..1)
                .unwrap()
                .is_none()
        );
        let mut read = fixture.range(EARLY + 50..EARLY + 65).unwrap().unwrap();
        fixture.overwrite(1, 0);
        for _ in 0..2 {
            assert_eq!(
                read.next_chunk().unwrap_err().kind(),
                ErrorKind::InvalidData
            );
        }
        fixture.overwrite(1, 7);
        fixture.overwrite(3, 0);
        fixture.reject(0..16);
        fixture.reject(SIZE..SIZE);
        assert_eq!(
            fixture
                .store
                .verify(fixture.key, SIZE as u64)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
    }

    #[test]
    fn rejects_a_false_early_boundary_even_with_correct_chunk_and_object_hashes() {
        let mut fixture = Fixture::new();
        let data = prefix();
        let (first, rest) = data.split_at(MIN_CHUNK + 123);
        let left = fixture.store.payload.append(first).unwrap();
        let right = fixture.store.payload.append(rest).unwrap();
        assert_eq!(digest(first), left.digest);
        assert_eq!(digest(rest), right.digest);
        let mut manifest = fixture.manifest.clone();
        manifest.splice(..1, [left.digest, right.digest]);
        fixture.install(&[left, right], manifest.as_flattened());
        fixture.reject(0..16);
    }

    #[test]
    fn rejects_reordered_parts_and_swapped_lengths() {
        let mut fixture = Fixture::new();
        let manifest = fixture.manifest.clone();
        let mut wrong_order = manifest.clone();
        wrong_order.swap(1, REPEATS + 1);
        fixture.install(&[], wrong_order.as_flattened());
        fixture.reject(0..16);

        let [mut early, _, mut last, _] = fixture.locations.clone();
        std::mem::swap(&mut early.len, &mut last.len);
        fixture.install(&[early, last], manifest.as_flattened());
        fixture.reject(0..16);
    }

    #[test]
    fn rejects_malformed_manifest_and_an_extent_in_an_uncommitted_tail() {
        let mut fixture = Fixture::new();
        let manifest = fixture.manifest.clone();
        let mut malformed = manifest.as_flattened().to_vec();
        malformed.push(0);
        fixture.install(&[], &malformed);
        fixture.reject(0..16);

        let oversize = vec![fixture.locations[1].digest; MAX_PARTS + 1];
        fixture.install(&[], oversize.as_flattened());
        fixture.reject(0..16);

        fixture.install(&[], manifest.as_flattened());
        let uncommitted = fixture.store.payload.append(&vec![7; MAX_CHUNK]).unwrap();
        assert_eq!(uncommitted.digest, fixture.locations[1].digest);
        let tx = fixture.store.db.begin_write().unwrap();
        tx.open_table(CHUNKS)
            .unwrap()
            .insert(&uncommitted.digest, (uncommitted.offset, uncommitted.len))
            .unwrap();
        fixture.store.commit(tx).unwrap();
        fixture.reject(0..16);
    }

    #[test]
    fn distinguishes_absence_size_range_and_format_errors() {
        let fixture = Fixture::new();
        assert!(
            fixture
                .store
                .large_read(fixture.key, SIZE as u64 + 1, 0..1)
                .unwrap()
                .is_none()
        );
        assert!(
            fixture
                .store
                .large_read([0; 32], MAX_SIZE, 0..1)
                .unwrap()
                .is_none()
        );
        for (size, range) in [
            (MIN_SIZE - 1, 0..0),
            (MAX_SIZE + 1, 0..0),
            (SIZE as u64, SIZE..SIZE + 1),
        ] {
            let error = fixture
                .store
                .large_read(fixture.key, size, range)
                .err()
                .unwrap();
            assert_eq!(error.kind(), ErrorKind::InvalidInput);
        }
        let dir = Dir::new();
        let standard = Store::open(&dir.0, DISK_LIMIT, 8, MAX_PARTS as u64).unwrap();
        let error = standard
            .large_read(fixture.key, SIZE as u64, 0..1)
            .err()
            .unwrap();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
    }
}

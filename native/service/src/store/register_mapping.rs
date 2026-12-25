//! Verify arbitrary ordered CAS sources, then publish an ordinary CDC v1 object.

use super::{
    CHUNKS, Key, OBJECT_LIMIT, OBJECTS, Store, StoreFormat, USAGE, chunk_window::ChunkWindow,
    corrupt, digest, full,
};
use forge_storage::segment::{Location, SegmentReader};
use redb::{Durability, ReadOnlyTable};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    io::{self, Error, ErrorKind},
};

const MAX_SOURCES: usize = 4096;

type Objects = ReadOnlyTable<&'static Key, (u32, &'static [u8])>;
type Chunks = ReadOnlyTable<&'static Key, (u64, u32)>;

#[derive(Default)]
struct Sources {
    // Each nonempty source owns the following extents up to its exclusive end.
    // The 16 MiB sum bounds this list to 1024 CDC parts plus one per source.
    ends: Vec<(Key, usize)>,
    locations: Vec<Location>,
}

struct VerifiedExtent<'a> {
    location: &'a Location,
    bytes: Vec<u8>,
}

impl Sources {
    fn resolve(objects: &Objects, chunks: &Chunks, declared: &[(Key, u64)]) -> io::Result<Self> {
        let empty = digest(&[]);
        let mut sources = Self::default();
        for &(key, size) in declared {
            if key == empty {
                if size != 0 {
                    return Err(invalid("incorrect empty source size"));
                }
                continue;
            }
            let row = objects
                .get(&key)
                .map_err(Error::other)?
                .ok_or_else(|| Error::new(ErrorKind::NotFound, "missing mapping source"))?;
            let (stored, manifest) = row.value();
            if u64::from(stored) != size {
                return Err(invalid("mapping source size mismatch"));
            }
            let (keys, extra) = manifest.as_chunks::<32>();
            if keys.is_empty()
                || !extra.is_empty()
                || keys.len() > (stored as usize).div_ceil(16 << 10)
            {
                return Err(corrupt());
            }
            let mut remaining = size;
            for digest in keys {
                let (offset, len) = chunks
                    .get(digest)
                    .map_err(Error::other)?
                    .ok_or_else(corrupt)?
                    .value();
                remaining = remaining.checked_sub(u64::from(len)).ok_or_else(corrupt)?;
                sources.locations.push(Location {
                    offset,
                    len,
                    digest: *digest,
                });
            }
            if remaining != 0 {
                return Err(corrupt());
            }
            sources.ends.push((key, sources.locations.len()));
        }
        Ok(sources)
    }

    // Every unvisited object and every unvisited chunk needs at least
    // one part. A source may occur repeatedly in the requested sequence,
    // but only its single stored manifest contributes to existing usage.
    fn check_usage(
        &self,
        summary: &super::inventory::Summary,
        parent: Option<(Key, &[Key])>,
    ) -> io::Result<()> {
        let mut objects = std::collections::HashSet::new();
        let mut chunks = std::collections::HashSet::new();
        let mut parts = 0;
        let mut start = 0;
        for &(key, end) in &self.ends {
            if objects.insert(key) {
                parts += end - start;
                chunks.extend(self.locations[start..end].iter().map(|entry| entry.digest));
            }
            start = end;
        }
        if let Some((key, manifest)) = parent
            && objects.insert(key)
        {
            parts += manifest.len();
            chunks.extend(manifest.iter().copied());
        }
        let remaining = summary
            .cas_parts
            .checked_sub(parts as u64)
            .ok_or_else(corrupt)?;
        if summary
            .objects
            .checked_sub(objects.len() as u64)
            .ok_or_else(corrupt)?
            > remaining
            || summary
                .chunks
                .checked_sub(chunks.len() as u64)
                .ok_or_else(corrupt)?
                > remaining
        {
            return Err(corrupt());
        }
        Ok(())
    }

    fn stream<'a>(
        &'a self,
        reader: &SegmentReader,
        mut visit: impl FnMut(&VerifiedExtent<'a>) -> io::Result<()>,
    ) -> io::Result<Option<VerifiedExtent<'a>>> {
        let mut last: Option<VerifiedExtent<'_>> = None;
        let mut start = 0;
        for &(key, end) in &self.ends {
            let locations = &self.locations[start..end];
            // A single extent already authenticated the entire source when
            // its digest is the source key. All other manifests need a
            // separate ordered whole-source digest, even for repeated parts.
            let mut hash = (!matches!(locations, [only] if only.digest == key)).then(Sha256::new);
            for location in locations {
                if !last
                    .as_ref()
                    .is_some_and(|extent| extent.location == location)
                {
                    // Keep one extent per pass. Drop the old allocation
                    // before allocating a different one. Adjacent repeats
                    // under this immutable snapshot reuse the verified bytes.
                    drop(last.take());
                    #[cfg(test)]
                    tests::record_source_read(location.len as usize);
                    last = Some(VerifiedExtent {
                        location,
                        bytes: reader.read(location)?,
                    });
                }
                let extent = last.as_ref().expect("verified source extent");
                if let Some(hash) = &mut hash {
                    hash.update(&extent.bytes);
                }
                visit(extent)?;
            }
            if hash.is_some_and(|hash| Key::from(hash.finalize()) != key) {
                return Err(corrupt());
            }
            start = end;
        }
        Ok(last)
    }
}

struct Part {
    hash: Key,
    len: u32,
    append: bool,
}

#[derive(Default)]
struct Plan {
    parts: Vec<Part>,
    new_bytes: u64,
}

impl Plan {
    fn build(
        sources: &Sources,
        reader: &SegmentReader,
        chunks: &Chunks,
        key: Key,
    ) -> io::Result<Self> {
        let mut plan = Self::default();
        let mut whole = Sha256::new();
        let mut seen = HashMap::new();
        let mut record = |bytes: &[u8], hash, proof: &VerifiedExtent<'_>| {
            let len = bytes.len() as u32;
            #[cfg(test)]
            tests::record_cut(bytes.len());
            let append = if let Some(prior_len) = seen.insert(hash, len) {
                if prior_len != len {
                    return Err(corrupt());
                }
                false
            } else if let Some(row) = chunks.get(&hash).map_err(Error::other)? {
                let (offset, stored) = row.value();
                if stored != len {
                    return Err(corrupt());
                }
                let location = Location {
                    offset,
                    len,
                    digest: hash,
                };
                // A canonical part can be the exact extent just read.
                // A digest match alone cannot replace physical identity.
                if proof.location == &location {
                    if proof.bytes != bytes {
                        return Err(corrupt());
                    }
                } else {
                    #[cfg(test)]
                    tests::record_reused_read(bytes.len());
                    if reader.read(&location)? != bytes {
                        return Err(corrupt());
                    }
                }
                false
            } else {
                plan.new_bytes += u64::from(len);
                true
            };
            plan.parts.push(Part { hash, len, append });
            Ok(())
        };
        let mut cutter = ChunkWindow::new();
        let last = sources.stream(reader, |proof| {
            whole.update(&proof.bytes);
            cutter.push(&proof.bytes, |bytes, hash| record(bytes, hash, proof))
        })?;
        if Key::from(whole.finalize()) != key {
            return Err(invalid("mapping parent digest mismatch"));
        }
        if let Some(proof) = last {
            cutter.finish(|bytes, hash| record(bytes, hash, &proof))?;
        }
        Ok(plan)
    }

    fn replay(
        &self,
        sources: &Sources,
        reader: &SegmentReader,
        output: &mut forge_storage::segment::AppendWindow<'_>,
    ) -> io::Result<()> {
        let mut expected = self.parts.iter();
        let mut write = |bytes: &[u8], hash| {
            #[cfg(test)]
            tests::record_cut(bytes.len());
            let part = expected.next().ok_or_else(corrupt)?;
            if part.hash != hash || part.len as usize != bytes.len() {
                return Err(corrupt());
            }
            if part.append {
                output.write_group(&[bytes])?;
            }
            Ok(())
        };
        let mut cutter = ChunkWindow::new();
        drop(sources.stream(reader, |extent| cutter.push(&extent.bytes, &mut write))?);
        cutter.finish(write)?;
        if expected.next().is_some() {
            return Err(corrupt());
        }
        Ok(())
    }
}

fn invalid(message: &'static str) -> Error {
    Error::new(ErrorKind::InvalidInput, message)
}

impl Store {
    /// Publish a standard CAS object from an ordered sequence of verified CAS
    /// sources. Sources need not end at the parent's canonical CDC boundaries.
    /// A valid repeat needs no publication. Append failures may leave only an
    /// unpublished tail under the ordinary segment recovery contract.
    pub fn register_chunk_mapping(
        &mut self,
        key: Key,
        size: u64,
        chunks: &[(Key, u64)],
    ) -> io::Result<()> {
        if self.format != StoreFormat::Mapping || self.owners.is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "chunk mapping requires an untracked mapping store",
            ));
        }
        if size > OBJECT_LIMIT as u64
            || chunks.len() > MAX_SOURCES
            || chunks
                .iter()
                .try_fold(size, |left, (_, size)| left.checked_sub(*size))
                != Some(0)
        {
            return Err(invalid("invalid mapping size or source count"));
        }
        self.index_mutation(|store| store.publish_registered_mapping(key, size, chunks))
    }

    fn publish_registered_mapping(
        &mut self,
        key: Key,
        size: u64,
        declared: &[(Key, u64)],
    ) -> io::Result<()> {
        self.payload.ensure_writable()?;
        let summary = self.inventory_summary()?;
        let reader = self.payload.committed_reader(summary.committed_end)?;
        let db = self.index()?;
        let (sources, plan, manifest) = {
            let snapshot = db.begin_read().map_err(Error::other)?;
            let objects = snapshot.open_table(OBJECTS).map_err(Error::other)?;
            let chunks = snapshot.open_table(CHUNKS).map_err(Error::other)?;
            let sources = Sources::resolve(&objects, &chunks, declared)?;
            let plan = Plan::build(&sources, &reader, &chunks, key)?;
            if size == 0 {
                return Ok(());
            }
            let manifest: Vec<_> = plan.parts.iter().map(|part| part.hash).collect();
            if let Some(row) = objects.get(&key).map_err(Error::other)? {
                let (stored, bytes) = row.value();
                if u64::from(stored) != size {
                    return Err(invalid("mapping parent size mismatch"));
                }
                if bytes != manifest.as_flattened() || plan.new_bytes != 0 {
                    return Err(corrupt());
                }
                return sources.check_usage(&summary, Some((key, &manifest)));
            }
            sources.check_usage(&summary, None)?;
            (sources, plan, manifest)
        };

        if summary.objects_quota.remaining == 0
            || manifest.len() as u64 > summary.parts_quota.remaining
            || plan.new_bytes > summary.bytes_quota.remaining
        {
            return Err(full());
        }
        let start = self.payload.len();
        let end = if plan.new_bytes == 0 {
            summary.committed_end
        } else {
            start
                .checked_add(plan.new_bytes)
                .filter(|&end| end <= i64::MAX as u64)
                .ok_or_else(full)?
        };
        let index_bytes = (size_of::<Key>()
            + size_of::<u32>()
            + manifest.as_flattened().len()
            + plan.parts.iter().filter(|part| part.append).count()
                * (size_of::<Key>() + size_of::<u64>() + size_of::<u32>()))
            as u64;
        self.check_space(|| (plan.new_bytes, index_bytes))?;

        let mut tx = db.begin_write().map_err(Error::other)?;
        tx.set_durability(Durability::Immediate);
        if plan.new_bytes != 0 {
            let mut offset = self.payload.append_transaction(plan.new_bytes, |output| {
                plan.replay(&sources, &reader, output)
            })?;
            let mut chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
            for part in plan.parts.iter().filter(|part| part.append) {
                if chunks
                    .insert(&part.hash, (offset, part.len))
                    .map_err(Error::other)?
                    .is_some()
                {
                    return Err(corrupt());
                }
                offset += u64::from(part.len);
            }
        }
        if tx
            .open_table(OBJECTS)
            .map_err(Error::other)?
            .insert(&key, (size as u32, manifest.as_flattened()))
            .map_err(Error::other)?
            .is_some()
        {
            return Err(corrupt());
        }
        tx.open_table(USAGE)
            .map_err(Error::other)?
            .insert(0, (summary.cas_parts + manifest.len() as u64, end))
            .map_err(Error::other)?;
        let indexed = self.indexed_bytes.take();
        self.commit(tx)?;
        self.indexed_bytes = indexed.and_then(|bytes| bytes.checked_add(plan.new_bytes));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{cas_dir::Dir, failed_sync};
    use forge_storage::split;
    use std::{cell::Cell, collections::HashSet, fs, os::unix::fs::FileExt};

    const CHUNK: usize = 256 << 10;

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    struct ReadWork {
        source_calls: usize,
        source_bytes: usize,
        source_peak: usize,
        reuse_calls: usize,
        reuse_bytes: usize,
        reuse_peak: usize,
        cut_peak: usize,
    }

    thread_local! {
        static WORK: Cell<ReadWork> = const { Cell::new(ReadWork {
            source_calls: 0, source_bytes: 0, source_peak: 0,
            reuse_calls: 0, reuse_bytes: 0, reuse_peak: 0, cut_peak: 0,
        }) };
    }

    pub(super) fn record_source_read(bytes: usize) {
        let mut work = WORK.get();
        work.source_calls += 1;
        work.source_bytes += bytes;
        work.source_peak = work.source_peak.max(bytes);
        WORK.set(work);
    }

    pub(super) fn record_reused_read(bytes: usize) {
        let mut work = WORK.get();
        work.reuse_calls += 1;
        work.reuse_bytes += bytes;
        work.reuse_peak = work.reuse_peak.max(bytes);
        WORK.set(work);
    }

    pub(super) fn record_cut(bytes: usize) {
        let mut work = WORK.get();
        work.cut_peak = work.cut_peak.max(bytes);
        WORK.set(work);
    }

    fn object(bytes: &[u8]) -> (Key, u64) {
        (digest(bytes), bytes.len() as u64)
    }

    fn open(dir: &Dir, [bytes, objects, parts]: [u64; 3], existing: bool) -> Store {
        Store::open_mapping(&dir.0, bytes, objects, parts, existing).unwrap()
    }

    fn as_manifest(store: &Store, key: Key) -> Vec<u8> {
        let tx = store.index().unwrap().begin_read().unwrap();
        let objects = tx.open_table(OBJECTS).unwrap();
        objects.get(&key).unwrap().unwrap().value().1.to_vec()
    }

    #[test]
    fn mapping_registration_checks_distinct_sources_against_both_part_floors() {
        let source = vec![31; 2 * CHUNK];
        let parent = source.repeat(2);
        let (key, size) = object(&parent);
        for (sibling, reported) in [
            (Vec::new(), 1),      // Only one physical extent, two references.
            (vec![31; CHUNK], 2), // The extra object needs its own reference.
            ([vec![32; CHUNK], vec![33; CHUNK]].concat(), 3), // Two unseen extents.
        ] {
            let dir = Dir::new();
            let mut store = open(&dir, [4 << 20, 8, reported + 4], false);
            store.put(digest(&source), &source).unwrap();
            if !sibling.is_empty() {
                store.put(digest(&sibling), &sibling).unwrap();
            }
            let end = store.payload.len();
            let tx = store.index().unwrap().begin_write().unwrap();
            tx.open_table(USAGE)
                .unwrap()
                .insert(0, (reported, end))
                .unwrap();
            tx.commit().unwrap();
            let before = store.inventory_summary().unwrap();
            assert_eq!(before.cas_parts, reported);
            let error = store
                .register_chunk_mapping(key, size, &[object(&source); 2])
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidData);
            assert_eq!(store.payload.len(), end);
            assert_eq!(store.inventory_summary().unwrap().cas_parts, reported);
            let tx = store.index().unwrap().begin_read().unwrap();
            assert!(tx.open_table(OBJECTS).unwrap().get(&key).unwrap().is_none());
        }
    }

    #[test]
    fn mapping_register_rechunks_repeated_and_multiextent_sources_across_boundaries() {
        let dir = Dir::new();
        let limits = [2 << 20, 20, 32];
        let mut store = open(&dir, limits, false);
        let small = b"prefix unrelated to the source's CDC";
        let large = vec![7; CHUNK + 31];
        assert_eq!(split(&large).count(), 2);
        let expected = [small.as_slice(), &large, small, &large].concat();
        let parts: Vec<_> = split(&expected).collect();
        assert_ne!(parts[0].len(), small.len());
        let seeded = parts[0];
        let initial = [small.as_slice(), &large, seeded];
        for data in initial {
            store.put(digest(data), data).unwrap();
        }
        let mut extents: HashSet<_> = initial.into_iter().flat_map(split).map(digest).collect();
        let expected_new: Vec<u8> = parts
            .iter()
            .copied()
            .filter(|part| extents.insert(digest(part)))
            .flat_map(|part| part.iter().copied())
            .collect();
        assert!(!expected_new.is_empty());

        let payload = dir.0.join("payload.v1.seg");
        let prior = fs::read(&payload).unwrap();
        let key = digest(&expected);
        let sources = [
            object(small),
            object(&large),
            object(b""),
            object(small),
            object(&large),
        ];
        store
            .register_chunk_mapping(key, expected.len() as u64, &sources)
            .unwrap();
        let canonical: Vec<_> = parts.iter().map(|part| digest(part)).collect();
        assert_eq!(as_manifest(&store, key), canonical.as_flattened());
        assert_eq!(
            fs::read(&payload).unwrap(),
            [prior.as_slice(), &expected_new].concat()
        );
        let trace = failed_sync::inject(&mut store, &dir.0);
        let before = trace.io_counts();
        store
            .register_chunk_mapping(key, expected.len() as u64, &sources)
            .unwrap();
        assert_eq!(trace.io_counts(), before);
        drop(store);

        let store = open(&dir, limits, true);
        assert_eq!(
            store.get(key, expected.len() as u64).unwrap().as_deref(),
            Some(expected.as_slice())
        );
        assert_eq!(
            store.inventory_summary().unwrap().chunks,
            extents.len() as u64
        );
        for data in initial {
            assert_eq!(
                store
                    .get(digest(data), data.len() as u64)
                    .unwrap()
                    .as_deref(),
                Some(data)
            );
        }
    }

    #[test]
    fn mapping_register_reuses_repeated_committed_extents_at_exact_byte_capacity() {
        let dir = Dir::new();
        let source = vec![7; CHUNK];
        let combined = source.repeat(2);
        assert_eq!(
            split(&combined).map(<[u8]>::len).collect::<Vec<_>>(),
            [CHUNK, CHUNK]
        );
        let limits = [CHUNK as u64, 2, 3];
        let mut store = open(&dir, limits, false);
        store.put(digest(&source), &source).unwrap();
        let (key, size) = object(&combined);
        WORK.set(ReadWork::default());
        store
            .register_chunk_mapping(key, size, &[object(&source); 2])
            .unwrap();
        assert_eq!(
            WORK.get(),
            ReadWork {
                source_calls: 1,
                source_bytes: CHUNK,
                source_peak: CHUNK,
                cut_peak: CHUNK,
                ..ReadWork::default()
            }
        );
        let stats = store.inventory_summary().unwrap();
        assert_eq!((stats.objects, stats.chunks, stats.cas_parts), (2, 1, 3));
        assert_eq!(
            (
                stats.bytes_quota.remaining,
                stats.objects_quota.remaining,
                stats.parts_quota.remaining
            ),
            (0, 0, 0)
        );
        assert_eq!(stats.committed_end, CHUNK as u64);
        assert_eq!(fs::read(dir.0.join("payload.v1.seg")).unwrap(), source);
        drop(store);
        let store = open(&dir, limits, true);
        assert_eq!(store.get(key, size).unwrap(), Some(combined));
    }

    #[test]
    fn mapping_register_repeated_noncanonical_sources_read_one_extent_per_pass() {
        let dir = Dir::new();
        let block = [7; 4096];
        let (source_key, source_len) = object(&block);
        let occurrences = 4096;
        let mut digest = Sha256::new();
        for _ in 0..occurrences {
            digest.update(block);
        }
        let parent: Key = digest.finalize().into();
        let size = (block.len() * occurrences) as u64;
        let limits = [(CHUNK + block.len()) as u64, 2, 65];
        let mut store = open(&dir, limits, false);
        store.put(source_key, &block).unwrap();
        let declared = vec![(source_key, source_len); occurrences];
        WORK.set(ReadWork::default());
        store
            .register_chunk_mapping(parent, size, &declared)
            .unwrap();
        assert_eq!(
            WORK.get(),
            ReadWork {
                source_calls: 2,
                source_bytes: 8192,
                source_peak: 4096,
                cut_peak: CHUNK,
                ..ReadWork::default()
            }
        );
        let stats = store.inventory_summary().unwrap();
        assert_eq!((stats.objects, stats.chunks, stats.cas_parts), (2, 2, 65));
        assert_eq!(stats.committed_end, limits[0]);
        assert!(store.verify(parent, size).unwrap());

        // The one-extent proof is local to an individual pass and request.
        let payload = fs::OpenOptions::new()
            .write(true)
            .open(dir.0.join("payload.v1.seg"))
            .unwrap();
        payload.write_all_at(&[8], 0).unwrap();
        assert_eq!(
            store
                .register_chunk_mapping(parent, size, &declared)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(store.inventory_summary().unwrap(), stats);
    }

    #[test]
    fn mapping_register_rechecks_reused_extent_at_a_different_location() {
        let dir = Dir::new();
        let mut store = open(&dir, [64, 8, 8], false);
        for bytes in [b"a".as_slice(), b"b", b"ab"] {
            store.put(digest(bytes), bytes).unwrap();
        }
        let payload = fs::OpenOptions::new()
            .write(true)
            .open(dir.0.join("payload.v1.seg"))
            .unwrap();
        payload.write_all_at(b"x", 2).unwrap();
        WORK.set(ReadWork::default());
        assert_eq!(
            store
                .register_chunk_mapping(digest(b"ab"), 2, &[object(b"a"), object(b"b")])
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(
            WORK.get(),
            ReadWork {
                source_calls: 2,
                source_bytes: 2,
                source_peak: 1,
                reuse_calls: 1,
                reuse_bytes: 2,
                reuse_peak: 2,
                cut_peak: 2,
            }
        );
    }

    #[test]
    fn mapping_register_refuses_bad_sources_sizes_and_digest_without_publication() {
        let dir = Dir::new();
        let limits = [1 << 20, 8, 8];
        let mut store = open(&dir, limits, false);
        let data = vec![7; CHUNK + 31];
        let (source_key, size) = object(&data);
        store.put(source_key, &data).unwrap();
        let expected = [data.as_slice(), b"x"].concat();
        let (key, target_size) = object(&expected);
        let before = store.inventory_summary().unwrap();
        let path = dir.0.join("payload.v1.seg");

        for (parent, len, sources, kind) in [
            (
                key,
                target_size,
                vec![(source_key, size), object(b"x")],
                ErrorKind::NotFound,
            ),
            (
                key,
                target_size,
                vec![(source_key, size + 1)],
                ErrorKind::InvalidInput,
            ),
            (
                key,
                target_size,
                vec![(source_key, size)],
                ErrorKind::InvalidInput,
            ),
            (key, size, vec![(source_key, size)], ErrorKind::InvalidInput),
            (
                digest(b""),
                0,
                vec![object(b""); MAX_SOURCES + 1],
                ErrorKind::InvalidInput,
            ),
        ] {
            assert_eq!(
                store
                    .register_chunk_mapping(parent, len, &sources)
                    .unwrap_err()
                    .kind(),
                kind
            );
            assert_eq!(store.inventory_summary().unwrap(), before);
        }
        store
            .register_chunk_mapping(digest(b""), 0, &[object(b"")])
            .unwrap();
        assert_eq!(fs::read(&path).unwrap(), data);
        assert!(store.get_range(source_key, size, 0..8).unwrap().is_some());
        let payload = fs::OpenOptions::new().write(true).open(&path).unwrap();
        payload.write_all_at(&[8], CHUNK as u64 + 3).unwrap();
        assert_eq!(
            store
                .register_chunk_mapping(source_key, size, &[(source_key, size)])
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(store.inventory_summary().unwrap(), before);
        assert!(!store.contains(key, target_size).unwrap());
    }

    #[test]
    fn mapping_register_enforces_each_quota_and_keeps_durable_sync_outcomes() {
        let first = b"one";
        let second = b"two";
        let (key, size) = object(b"onetwo");
        let sources = [object(first), object(second)];
        for limits in [[11, 3, 3], [12, 2, 3], [12, 3, 2]] {
            let dir = Dir::new();
            let mut store = open(&dir, limits, false);
            store.put(digest(first), first).unwrap();
            store.put(digest(second), second).unwrap();
            let before = store.inventory_summary().unwrap();
            assert_eq!(
                store
                    .register_chunk_mapping(key, size, &sources)
                    .unwrap_err()
                    .kind(),
                ErrorKind::StorageFull
            );
            assert_eq!(store.inventory_summary().unwrap(), before);
            assert_eq!(fs::read(dir.0.join("payload.v1.seg")).unwrap(), b"onetwo");
            assert!(!store.contains(key, size).unwrap());
        }

        let dir = Dir::new();
        let limits = [12, 3, 3];
        let mut store = open(&dir, limits, false);
        store.put(digest(first), first).unwrap();
        store.put(digest(second), second).unwrap();
        let trace = failed_sync::inject(&mut store, &dir.0);
        trace.arm(1, failed_sync::Timing::After);
        assert!(store.register_chunk_mapping(key, size, &sources).is_err());
        assert!(trace.fired() && store.uncertain);
        assert!(store.register_chunk_mapping(key, size, &sources).is_err());
        drop(store);

        let mut store = open(&dir, limits, true);
        assert_eq!(
            store.get(key, size).unwrap().as_deref(),
            Some(b"onetwo".as_slice())
        );
        store.register_chunk_mapping(key, size, &sources).unwrap();
        assert_eq!(
            fs::read(dir.0.join("payload.v1.seg")).unwrap(),
            b"onetwoonetwo"
        );
        assert_eq!(store.inventory_summary().unwrap().bytes_quota.remaining, 0);
    }
}

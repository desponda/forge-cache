use super::{CHUNKS, Key, OBJECT_LIMIT, OBJECTS, Store, StoreFormat, USAGE, corrupt, digest, full};
use forge_storage::{segment::Location, split};
use redb::Durability;
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    io::{self, Error, ErrorKind},
};

impl Store {
    /// Verify a standard blob and make its ordered chunks independently
    /// readable as CAS objects. New aliases reuse only committed extents.
    pub fn chunk_mapping(&mut self, key: Key, size: u64) -> io::Result<Option<Vec<(Key, u64)>>> {
        if self.format != StoreFormat::Mapping || self.owners.is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "chunk mapping requires an untracked standard store",
            ));
        }
        self.index_mutation(|store| store.publish_chunk_mapping(key, size))
    }

    fn publish_chunk_mapping(
        &mut self,
        key: Key,
        size: u64,
    ) -> io::Result<Option<Vec<(Key, u64)>>> {
        self.payload.ensure_writable()?;
        let db = self.index()?;
        if size == 0 {
            return Ok((key == digest(&[])).then(Vec::new));
        }
        if size > OBJECT_LIMIT as u64 {
            return Ok(None);
        }

        let (mapping, missing, parts, committed_end) = {
            let tx = db.begin_read().map_err(Error::other)?;
            let objects = tx.open_table(OBJECTS).map_err(Error::other)?;
            let Some(parent) = objects.get(&key).map_err(Error::other)? else {
                return Ok(None);
            };
            let (stored_size, manifest) = parent.value();
            if u64::from(stored_size) != size {
                return Ok(None);
            }
            let (keys, extra) = manifest.as_chunks::<32>();
            if keys.is_empty()
                || !extra.is_empty()
                || keys.len() > (size as usize).div_ceil(16 << 10)
            {
                return Err(corrupt());
            }

            // The exclusive Store borrow keeps these read revisions stable.
            let summary = self.inventory_summary()?;
            // The parent consumes its entire manifest and every other
            // object needs at least one reference.
            if summary.cas_parts - summary.objects < (keys.len() - 1) as u64 {
                return Err(corrupt());
            }
            let committed = self.payload.committed_reader(summary.committed_end)?;
            let chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
            let mut mapping = Vec::with_capacity(keys.len());
            let mut missing = Vec::new();
            let mut seen = HashSet::new();
            let mut remaining = size;
            let mut whole = Sha256::new();
            // An adjacent run of one key resolves to the same durable
            // extent in this snapshot. Verify it once and hash its bytes
            // at every logical position. No buffer survives the request.
            for run in keys.chunk_by(|left, right| left == right) {
                let hash = &run[0];
                let (offset, len) = chunks
                    .get(hash)
                    .map_err(Error::other)?
                    .ok_or_else(corrupt)?
                    .value();
                let len64 = u64::from(len);
                remaining = remaining
                    .checked_sub(len64 * run.len() as u64)
                    .ok_or_else(corrupt)?;
                #[cfg(test)]
                tests::record_extent_read(len as usize);
                let mut bytes = committed.read(&Location {
                    offset,
                    len,
                    digest: *hash,
                })?;
                // One extra byte distinguishes an actual CDC cut from a
                // short chunk accepted solely because the slice ended. A
                // run ending the object still needs a cut if it repeats.
                if mapping.len() + 1 < keys.len() {
                    bytes.reserve_exact(1);
                    bytes.push(0);
                }
                if split(&bytes).next().map(<[u8]>::len) != Some(len as usize) {
                    return Err(corrupt());
                }

                if seen.insert(*hash) {
                    if let Some(alias) = objects.get(hash).map_err(Error::other)? {
                        let (alias_len, alias_manifest) = alias.value();
                        if alias_len != len || alias_manifest != hash.as_slice() {
                            return Err(corrupt());
                        }
                    } else {
                        missing.push((*hash, len));
                    }
                }
                for _ in run {
                    whole.update(&bytes[..len as usize]);
                    mapping.push((*hash, len64));
                }
            }
            if remaining != 0 || Key::from(whole.finalize()) != key {
                return Err(corrupt());
            }

            // Each physical chunk has at least one reference. Repeated
            // parent parts consume additional references to the same chunk.
            if summary.cas_parts - summary.chunks < (mapping.len() - seen.len()) as u64 {
                return Err(corrupt());
            }
            let count = missing.len() as u64;
            if count > summary.objects_quota.remaining || count > summary.parts_quota.remaining {
                return Err(full());
            }
            (
                mapping,
                missing,
                summary.cas_parts + count,
                summary.committed_end,
            )
        };

        if !missing.is_empty() {
            // Sample index headroom for the new key, size and manifest bytes.
            // The backing index still supplies the authoritative write error.
            let row_bytes = (2 * size_of::<Key>() + size_of::<u32>()) as u64;
            self.check_space(|| (0, missing.len() as u64 * row_bytes))?;
            let mut tx = db.begin_write().map_err(Error::other)?;
            tx.set_durability(Durability::Immediate);
            {
                let mut objects = tx.open_table(OBJECTS).map_err(Error::other)?;
                for (hash, len) in &missing {
                    if objects
                        .insert(hash, (*len, hash.as_slice()))
                        .map_err(Error::other)?
                        .is_some()
                    {
                        return Err(corrupt());
                    }
                }
                tx.open_table(USAGE)
                    .map_err(Error::other)?
                    .insert(0, (parts, committed_end))
                    .map_err(Error::other)?;
            }
            self.commit(tx)?;
        }
        Ok(Some(mapping))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{
        cas_dir::Dir,
        failed_sync::{Trigger, inject},
    };
    use std::{
        cell::Cell,
        sync::{Barrier, Mutex, TryLockError},
        thread,
    };

    thread_local! {
        static EXTENT_READS: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
    }

    pub(super) fn record_extent_read(len: usize) {
        let (calls, bytes) = EXTENT_READS.get();
        EXTENT_READS.set((calls + 1, bytes + len));
    }

    fn contended_mappings(
        store: &mut Store,
        trace: &Trigger,
        key: Key,
        size: u64,
        expected: &[(Key, u64)],
        extent_bytes: usize,
    ) -> usize {
        const CLIENTS: usize = 4;
        let shared = Mutex::new(store);
        let held = shared.lock().unwrap();
        let start = Barrier::new(CLIENTS + 1);
        thread::scope(|scope| {
            let mut callers = Vec::with_capacity(CLIENTS);
            for _ in 0..CLIENTS {
                callers.push(scope.spawn(|| {
                    let contended = matches!(shared.try_lock(), Err(TryLockError::WouldBlock));
                    start.wait();
                    assert!(contended);
                    EXTENT_READS.set((0, 0));
                    let mut store = shared.lock().unwrap();
                    let before = trace.io_counts();
                    let mapping = store.chunk_mapping(key, size).unwrap();
                    assert_eq!(mapping.as_deref(), Some(expected));
                    assert_eq!(EXTENT_READS.get(), (2, extent_bytes));
                    usize::from(trace.io_counts() != before)
                }));
            }
            start.wait();
            drop(held);
            callers
                .into_iter()
                .map(|caller| caller.join().unwrap())
                .sum()
        })
    }

    #[test]
    fn index_renames_cannot_change_mapping_volume_role() {
        use std::fs;

        for mapping in [false, true] {
            let dir = Dir::new();
            let ordinary = dir.0.join(StoreFormat::Standard.index_name());
            let dedicated = dir.0.join(StoreFormat::Mapping.index_name());
            let open = |mapping: bool| {
                if mapping {
                    Store::open_mapping(&dir.0, 1 << 20, 8, 8, false)
                } else {
                    Store::open(&dir.0, 1 << 20, 8, 8)
                }
            };
            let mut owner = open(mapping).unwrap();
            let pin = owner.ensure_member_id().unwrap();
            let bytes = b"persistent owner data";
            owner.put(digest(bytes), bytes).unwrap();
            drop(owner);
            let (before, after) = if mapping {
                (dedicated, ordinary)
            } else {
                (ordinary, dedicated)
            };
            fs::rename(&before, &after).unwrap();
            assert!(open(!mapping).is_err());
            fs::rename(&after, &before).unwrap();
            let owner = open(mapping).unwrap();
            assert_eq!(owner.member_id().unwrap(), Some(pin));
            assert_eq!(
                owner
                    .get(digest(bytes), bytes.len() as u64)
                    .unwrap()
                    .unwrap(),
                bytes
            );
        }
    }

    #[test]
    fn standard_member_never_publishes_aliases() {
        let dir = Dir::new();
        let mut member = Store::open(&dir.0, 1 << 20, 8, 8).unwrap();
        let pin = member.ensure_member_id().unwrap();
        let bytes = vec![27u8; 512 << 10];
        let parent = digest(&bytes);
        member.put(parent, &bytes).unwrap();
        let error = member
            .chunk_mapping(parent, bytes.len() as u64)
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
        assert_eq!(member.member_id().unwrap(), Some(pin));
        assert!(
            !member
                .contains(digest(&bytes[..256 << 10]), 256 << 10)
                .unwrap()
        );
    }

    #[test]
    fn mapping_same_max_blob_concurrently_commits_once_and_reopens_at_full_quota() {
        const CHUNK: usize = 256 << 10;
        const REPEATS: usize = OBJECT_LIMIT / CHUNK - 1;
        let dir = Dir::new();
        let repeated = vec![31; CHUNK];
        let tail = vec![32; CHUNK];
        let expected = [
            vec![(digest(&repeated), CHUNK as u64); REPEATS],
            vec![(digest(&tail), CHUNK as u64)],
        ]
        .concat();
        let mut parent = vec![31; OBJECT_LIMIT];
        parent[REPEATS * CHUNK..].copy_from_slice(&tail);
        let key = digest(&parent);
        let size = OBJECT_LIMIT as u64;
        let physical = [&repeated[..], &tail].concat();
        let limit = physical.len() as u64;
        let parts = (expected.len() + 2) as u64;
        let mut store = Store::open_mapping(&dir.0, limit, 3, parts, false).unwrap();
        store.put(key, &parent).unwrap();
        drop(parent);

        let trace = inject(&mut store, &dir.0);
        let (_, syncs) = trace.io_counts();
        assert_eq!(
            contended_mappings(&mut store, &trace, key, size, &expected, physical.len()),
            1
        );
        let published = trace.io_counts();
        assert_eq!(published.1, syncs + 1);
        let full = store.inventory_summary().unwrap();
        assert_eq!(
            (
                full.bytes_quota.remaining,
                full.objects_quota.remaining,
                full.parts_quota.remaining
            ),
            (0, 0, 0)
        );

        assert_eq!(
            contended_mappings(&mut store, &trace, key, size, &expected, physical.len()),
            0
        );
        assert_eq!(trace.io_counts(), published);
        drop(store);

        let mut store = Store::open_mapping(&dir.0, limit, 3, parts, true).unwrap();
        let trace = inject(&mut store, &dir.0);
        let before = trace.io_counts();
        assert_eq!(
            contended_mappings(&mut store, &trace, key, size, &expected, physical.len()),
            0
        );
        assert_eq!(trace.io_counts(), before);
        assert_eq!(
            store.get(expected[0].0, CHUNK as u64).unwrap().as_deref(),
            Some(repeated.as_slice())
        );
        assert_eq!(
            store
                .get(expected[REPEATS].0, CHUNK as u64)
                .unwrap()
                .as_deref(),
            Some(tail.as_slice())
        );
        assert_eq!(
            std::fs::read(dir.0.join("payload.v1.seg")).unwrap(),
            physical
        );
    }

    #[test]
    fn empty_and_single_chunk_mappings_do_not_write() {
        let dir = Dir::new();
        let data = b"already a whole object";
        let key = digest(data);
        let size = data.len() as u64;
        let mut store = Store::open_mapping(&dir.0, size, 1, 1, false).unwrap();
        store.put(key, data).unwrap();
        let trace = inject(&mut store, &dir.0);
        let before = trace.io_counts();

        assert_eq!(store.chunk_mapping(digest(&[]), 0).unwrap(), Some(vec![]));
        assert_eq!(
            store.chunk_mapping(key, size).unwrap(),
            Some(vec![(key, size)])
        );
        assert_eq!(trace.io_counts(), before);
    }

    #[test]
    fn mapping_rejects_part_usage_that_omits_parent_references() {
        const CHUNK: usize = 256 << 10;
        let repeated = vec![31; CHUNK];
        let parent = [&repeated[..], &repeated].concat();
        let key = digest(&parent);
        let size = parent.len() as u64;
        let shared = digest(&repeated);

        for (sibling, reported) in [
            (b"sibling".to_vec(), 2),
            ([vec![32; CHUNK], b"sibling".to_vec()].concat(), 3),
        ] {
            let dir = Dir::new();
            let mut store = Store::open_mapping(&dir.0, 1 << 20, 8, 8, false).unwrap();
            store.put(key, &parent).unwrap();
            store.put(digest(&sibling), &sibling).unwrap();
            let end = store.payload.len();

            // Reporting only the number of physical chunks passes the
            // summary, but omits the parent's repeated reference. With
            // a two-part sibling, the object-count bound also passes.
            let tx = store.index().unwrap().begin_write().unwrap();
            tx.open_table(USAGE)
                .unwrap()
                .insert(0, (reported, end))
                .unwrap();
            tx.commit().unwrap();
            let before = store.inventory_summary().unwrap();
            assert_eq!(
                (before.objects, before.chunks, before.cas_parts),
                (2, reported, reported)
            );
            let trace = inject(&mut store, &dir.0);
            let io = trace.io_counts();
            assert_eq!(
                store.chunk_mapping(key, size).unwrap_err().kind(),
                ErrorKind::InvalidData
            );
            assert!(!store.contains(shared, CHUNK as u64).unwrap());
            assert_eq!(store.inventory_summary().unwrap(), before);
            assert_eq!(trace.io_counts(), io);
        }
    }

    #[test]
    fn mapping_publishes_ordered_repeated_chunks_once_without_appending() {
        const CHUNK: usize = 256 << 10;
        const TAIL: &[u8] = b"final short chunk";
        const ACTION: &[u8] = b"previous result";
        let dir = Dir::new();
        let repeated = vec![31; CHUNK];
        let bytes = [&repeated[..], &repeated, TAIL].concat();
        let key = digest(&bytes);
        let size = bytes.len() as u64;
        let chunk = digest(&repeated);
        let tail = digest(TAIL);
        let expected = [
            (chunk, CHUNK as u64),
            (chunk, CHUNK as u64),
            (tail, TAIL.len() as u64),
        ];
        let physical = [&repeated[..], TAIL].concat();
        let max_bytes = (physical.len() + ACTION.len()) as u64;
        let mut store = Store::open_mapping(&dir.0, max_bytes, 4, 6, false).unwrap();
        store.put(key, &bytes).unwrap();
        store.put_action([7; 32], 1, ACTION).unwrap();
        store.enable_occupancy().unwrap();
        assert!(!store.contains(chunk, CHUNK as u64).unwrap());
        assert!(!store.contains(tail, TAIL.len() as u64).unwrap());
        let before = store.inventory_summary().unwrap();
        let trace = inject(&mut store, &dir.0);
        let (_, syncs) = trace.io_counts();

        assert_eq!(store.chunk_mapping(key, size).unwrap().unwrap(), expected);
        let after_commit = trace.io_counts();
        assert_eq!(after_commit.1, syncs + 1);
        assert_eq!(store.chunk_mapping(key, size).unwrap().unwrap(), expected);
        assert_eq!(
            trace.io_counts(),
            after_commit,
            "already-present aliases wrote index"
        );
        let after = store.inventory_summary().unwrap();
        assert_eq!(
            (after.objects, after.cas_parts),
            (before.objects + 2, before.cas_parts + 2)
        );
        assert_eq!(
            (
                after.chunks,
                after.indexed_bytes,
                after.committed_end,
                after.bytes_quota
            ),
            (
                before.chunks,
                before.indexed_bytes,
                before.committed_end,
                before.bytes_quota
            )
        );
        assert_eq!(
            (after.objects_quota.remaining, after.parts_quota.remaining),
            (0, 0)
        );
        assert_eq!(
            std::fs::read(dir.0.join("payload.v1.seg")).unwrap(),
            physical
        );
        drop(store);

        let store = Store::open_mapping(&dir.0, max_bytes, 4, 6, true).unwrap();
        assert_eq!(store.get(chunk, CHUNK as u64).unwrap().unwrap(), repeated);
        assert_eq!(store.get(tail, TAIL.len() as u64).unwrap().unwrap(), TAIL);
        assert_eq!(store.get(key, size).unwrap().unwrap(), bytes);
        assert_eq!(store.get_action([7; 32], 1).unwrap().unwrap(), ACTION);
        assert_eq!(
            (
                store.audit(None).unwrap().parts,
                store.inventory_summary().unwrap().chunks
            ),
            (5, 2)
        );
    }
}

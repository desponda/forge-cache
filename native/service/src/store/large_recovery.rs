//! Authenticate the committed payload layout before recovery or reuse.

use super::{CHUNKS, Key, LARGE_OBJECT_LIMIT, OBJECTS, corrupt};
use forge_storage::{
    segment::{Location, Segment},
    split,
};
use redb::{ReadTransaction, ReadableTable, ReadableTableMetadata};
use sha2::{Digest, Sha256};
use std::io::{self, Error};

const MIN_CHUNK: usize = 16 << 10;
const MAX_CHUNK: usize = 256 << 10;
use super::large_retire::MAX_PARTS as MAX_SPARSE_PARTS;

struct IndexedChunk {
    location: Location,
    referenced: bool,
}

/// Call only while exclusively opening a freshly recovered redb index and
/// its locked payload. The read transaction pins one committed revision.
pub(super) fn recover(
    payload: &mut Segment,
    tx: &ReadTransaction,
    parts: u64,
    end: u64,
) -> io::Result<()> {
    validate_chunks(payload, tx, parts, end, false)?;
    payload.discard_unpublished_tail(end)?;
    Ok(())
}

/// Audit a single committed revision under exclusive ownership of the segment
/// and index. Sparse layouts can have gaps below the last live extent. Bytes
/// beyond that extent are outside the committed layout and are left untouched.
pub(super) fn validated_locations(
    payload: &Segment,
    tx: &ReadTransaction,
    parts: u64,
    end: u64,
    sparse: bool,
) -> io::Result<Vec<Location>> {
    payload.validate_for_maintenance()?;
    let mut chunks = validate_chunks(payload, tx, parts, end, sparse)?;
    chunks.sort_unstable_by_key(|chunk| chunk.location.offset);
    let mut locations = Vec::new();
    locations
        .try_reserve_exact(chunks.len())
        .map_err(Error::other)?;
    locations.extend(chunks.into_iter().map(|chunk| chunk.location));
    Ok(locations)
}

fn validate_chunks(
    payload: &Segment,
    tx: &ReadTransaction,
    parts: u64,
    end: u64,
    sparse: bool,
) -> io::Result<Vec<IndexedChunk>> {
    if end > payload.len() || (sparse && parts > MAX_SPARSE_PARTS) {
        return Err(corrupt());
    }
    let mut chunks = indexed_prefix(tx, parts, end, sparse)?;
    verify_manifests(payload, tx, parts, &mut chunks)?;
    if chunks.iter().any(|chunk| !chunk.referenced) {
        return Err(corrupt());
    }
    Ok(chunks)
}

fn indexed_prefix(
    tx: &ReadTransaction,
    parts: u64,
    end: u64,
    sparse: bool,
) -> io::Result<Vec<IndexedChunk>> {
    let table = tx.open_table(CHUNKS).map_err(Error::other)?;
    let count = table.len().map_err(Error::other)?;
    if count > parts || count > end {
        return Err(corrupt());
    }
    let mut indexed = Vec::new();
    // The opener already bounded parts by the configured part budget. Keep
    // one record per unique extent and authenticate payload a chunk at a time.
    indexed
        .try_reserve_exact(usize::try_from(count).map_err(Error::other)?)
        .map_err(Error::other)?;
    let mut left = count;
    for row in table.iter().map_err(Error::other)? {
        left = left.checked_sub(1).ok_or_else(corrupt)?;
        let (key, value) = row.map_err(Error::other)?;
        let (offset, len) = value.value();
        if !(1..=MAX_CHUNK).contains(&(len as usize))
            || offset
                .checked_add(u64::from(len))
                .is_none_or(|stop| stop > end)
        {
            return Err(corrupt());
        }
        indexed.push(IndexedChunk {
            location: Location {
                offset,
                len,
                digest: *key.value(),
            },
            referenced: false,
        });
    }
    if left != 0 {
        return Err(corrupt());
    }
    indexed.sort_unstable_by_key(|chunk| chunk.location.offset);
    let mut next = 0;
    for chunk in &indexed {
        let start = chunk.location.offset;
        if start < next || (!sparse && start != next) {
            return Err(corrupt());
        }
        next = start + u64::from(chunk.location.len);
    }
    if next != end {
        return Err(corrupt());
    }
    indexed.sort_unstable_by_key(|chunk| chunk.location.digest);
    Ok(indexed)
}

fn verify_manifests(
    payload: &Segment,
    tx: &ReadTransaction,
    parts: u64,
    chunks: &mut [IndexedChunk],
) -> io::Result<()> {
    let objects = tx.open_table(OBJECTS).map_err(Error::other)?;
    let mut left = parts;
    let mut objects_left = objects.len().map_err(Error::other)?;
    for row in objects.iter().map_err(Error::other)? {
        objects_left = objects_left.checked_sub(1).ok_or_else(corrupt)?;
        let (key, record) = row.map_err(Error::other)?;
        let (size, bytes) = record.value();
        let size = size as usize;
        let (manifest, extra) = bytes.as_chunks::<32>();
        if !(1..=LARGE_OBJECT_LIMIT).contains(&size)
            || !extra.is_empty()
            || manifest.is_empty()
            || manifest.len() > size.div_ceil(MIN_CHUNK)
        {
            return Err(corrupt());
        }
        left = left
            .checked_sub(manifest.len() as u64)
            .ok_or_else(corrupt)?;
        let mut remaining = size;
        let mut whole = Sha256::new();
        for (index, hash) in manifest.iter().enumerate() {
            let position = chunks
                .binary_search_by_key(hash, |chunk| chunk.location.digest)
                .map_err(|_| corrupt())?;
            let chunk = &mut chunks[position];
            let len = chunk.location.len as usize;
            remaining = remaining.checked_sub(len).ok_or_else(corrupt)?;
            let interior = index + 1 != manifest.len();
            if interior && len < MIN_CHUNK {
                return Err(corrupt());
            }
            let mut data = payload.read(&chunk.location)?;
            whole.update(&data);
            if interior && len < MAX_CHUNK {
                // An isolated slice can falsely look canonical because its
                // end is EOF. A probe byte disambiguates an interior cut.
                data.try_reserve_exact(1).map_err(Error::other)?;
                data.push(0);
            }
            if split(&data).next().map(<[u8]>::len) != Some(len) {
                return Err(corrupt());
            }
            chunk.referenced = true;
        }
        if remaining != 0 || Key::from(whole.finalize()) != *key.value() {
            return Err(corrupt());
        }
    }
    if objects_left != 0 || left != 0 {
        return Err(corrupt());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{Store, USAGE, cas_dir::Dir, digest};
    use std::{
        fs::{self, OpenOptions},
        os::unix::fs::FileExt,
        path::Path,
    };

    fn open(path: &Path, existing: bool) -> io::Result<Store> {
        Store::open_large(path, 4096, 8, 16, existing)
    }

    #[test]
    fn refuses_corrupt_committed_payload_without_truncating() {
        let dir = Dir::new();
        let mut store = open(&dir.0, false).unwrap();
        store.put(digest(b"prior"), b"prior").unwrap();
        let path = dir.0.join("payload.v1.seg");
        drop(store);
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all_at(b"X", 0).unwrap();

        // A normal reopen deliberately skips the slow recovery audit.
        let store = open(&dir.0, true).unwrap();
        assert!(store.get(digest(b"prior"), 5).is_err());
        assert!(audit(&store, 1, 5, true).is_err_and(|e| e.kind() == io::ErrorKind::InvalidData));
        drop(store);

        file.write_all_at(b"tail", 5).unwrap();
        assert!(open(&dir.0, true).is_err_and(|err| err.kind() == io::ErrorKind::InvalidData));
        assert_eq!(fs::read(&path).unwrap(), b"Xriortail");
        file.write_all_at(b"p", 0).unwrap();
        let recovered = open(&dir.0, true).unwrap();
        assert_eq!(
            recovered.get(digest(b"prior"), 5).unwrap(),
            Some(b"prior".to_vec())
        );
        assert_eq!(fs::read(&path).unwrap(), b"prior");
    }

    #[test]
    fn refuses_an_overlap_even_if_sum_and_highest_match() {
        let dir = Dir::new();
        let mut store = open(&dir.0, false).unwrap();
        for data in [b"abc".as_slice(), b"bc", b"de"] {
            store.put(digest(data), data).unwrap();
        }
        store.payload.append(b"tail").unwrap();
        let tx = store.db.begin_write().unwrap();
        tx.open_table(CHUNKS)
            .unwrap()
            .insert(&digest(b"bc"), (1, 2))
            .unwrap();
        tx.commit().unwrap();
        drop(store);
        assert!(open(&dir.0, true).is_err_and(|err| err.kind() == io::ErrorKind::InvalidData));
        assert_eq!(
            fs::read(dir.0.join("payload.v1.seg")).unwrap(),
            b"abcbcdetail"
        );
    }

    #[test]
    fn refuses_bad_manifest_shape_counts_and_object_identity() {
        for fault in 0..5 {
            let dir = Dir::new();
            let mut store = open(&dir.0, false).unwrap();
            let first = digest(b"abc");
            let second = digest(b"xyz");
            store.put(first, b"abc").unwrap();
            store.put(second, b"xyz").unwrap();
            store.payload.append(b"tail").unwrap();
            let tx = store.db.begin_write().unwrap();
            {
                let mut objects = tx.open_table(OBJECTS).unwrap();
                let mut usage = tx.open_table(USAGE).unwrap();
                match fault {
                    0 => {
                        objects.insert(&first, (3, &second[..31])).unwrap();
                    }
                    1 => {
                        objects.insert(&first, (3, &[9; 32][..])).unwrap();
                    }
                    2 => {
                        objects.insert(&first, (4, first.as_slice())).unwrap();
                    }
                    3 => {
                        usage.insert(0, (3, 6)).unwrap();
                    }
                    _ => {
                        objects.insert(&first, (3, second.as_slice())).unwrap();
                    }
                }
            }
            tx.commit().unwrap();
            drop(store);
            assert!(
                open(&dir.0, true).is_err_and(|err| err.kind() == io::ErrorKind::InvalidData),
                "fault {fault}"
            );
            assert_eq!(
                fs::read(dir.0.join("payload.v1.seg")).unwrap(),
                b"abcxyztail"
            );
        }
    }

    #[test]
    fn refuses_an_unreferenced_extent_with_otherwise_valid_counts() {
        let dir = Dir::new();
        let mut store = Store::open_large(&dir.0, 1 << 20, 8, 16, false).unwrap();
        let data = vec![7; 2 * MAX_CHUNK];
        let orphan = digest(b"orphan");
        store.put(digest(&data), &data).unwrap();
        store.put(orphan, b"orphan").unwrap();
        let end = store.payload.len();
        store.payload.append(b"tail").unwrap();
        let tx = store.db.begin_write().unwrap();
        tx.open_table(OBJECTS).unwrap().remove(&orphan).unwrap();
        tx.open_table(USAGE).unwrap().insert(0, (2, end)).unwrap();
        tx.commit().unwrap();
        assert!(audit(&store, 2, end, true).is_err_and(|e| e.kind() == io::ErrorKind::InvalidData));
        drop(store);
        assert!(
            Store::open_large(&dir.0, 1 << 20, 8, 16, true)
                .is_err_and(|err| err.kind() == io::ErrorKind::InvalidData)
        );
        assert_eq!(
            fs::metadata(dir.0.join("payload.v1.seg")).unwrap().len(),
            end + 4
        );
    }

    fn audit(store: &Store, parts: u64, end: u64, sparse: bool) -> io::Result<Vec<Location>> {
        let tx = store.db.begin_read().unwrap();
        validated_locations(&store.payload, &tx, parts, end, sparse)
    }

    #[test]
    fn sparse_audit_reports_live_extents_in_offset_order_without_trimming() {
        let dir = Dir::new();
        let mut store = open(&dir.0, false).unwrap();
        // Make digest order the reverse of physical order.
        let mut live = [b"first".as_slice(), b"last".as_slice()];
        live.sort_unstable_by_key(|bytes| std::cmp::Reverse(digest(bytes)));
        store.put(digest(live[0]), live[0]).unwrap();
        let gap = b"retired";
        store.put(digest(gap), gap).unwrap();
        let second = store.payload.len();
        store.put(digest(live[1]), live[1]).unwrap();
        let end = store.payload.len();
        store.payload.append(b"tail").unwrap();
        let tx = store.db.begin_write().unwrap();
        tx.open_table(OBJECTS)
            .unwrap()
            .remove(&digest(gap))
            .unwrap();
        tx.open_table(CHUNKS).unwrap().remove(&digest(gap)).unwrap();
        tx.commit().unwrap();

        let locations = audit(&store, 2, end, true).unwrap();
        assert_eq!(
            locations,
            [
                Location {
                    offset: 0,
                    len: live[0].len() as u32,
                    digest: digest(live[0]),
                },
                Location {
                    offset: second,
                    len: live[1].len() as u32,
                    digest: digest(live[1]),
                },
            ]
        );
        assert!(audit(&store, 2, end, false).is_err());
        assert_eq!(store.payload.len(), end + 4);
        assert_eq!(
            fs::read(dir.0.join("payload.v1.seg")).unwrap(),
            [live[0], gap, live[1], b"tail"].concat(),
        );
    }

    #[test]
    fn sparse_audit_refuses_overlap_even_for_valid_chunk_bytes() {
        let dir = Dir::new();
        let mut store = open(&dir.0, false).unwrap();
        for data in [b"abcd".as_slice(), b"bc", b"last"] {
            store.put(digest(data), data).unwrap();
        }
        let end = store.payload.len();
        let tx = store.db.begin_write().unwrap();
        tx.open_table(CHUNKS)
            .unwrap()
            .insert(&digest(b"bc"), (1, 2))
            .unwrap();
        tx.commit().unwrap();
        assert!(audit(&store, 3, end, true).is_err_and(|e| e.kind() == io::ErrorKind::InvalidData));
    }

    #[test]
    fn sparse_audit_checks_end_and_part_counts() {
        let dir = Dir::new();
        let mut store = open(&dir.0, false).unwrap();
        assert!(audit(&store, 0, 0, true).unwrap().is_empty());
        store.put(digest(b"live"), b"live").unwrap();
        let end = store.payload.len();
        store.payload.append(b"tail").unwrap();
        for (parts, bad_end) in [
            (0, end),
            (2, end),
            (MAX_SPARSE_PARTS + 1, end),
            (1, end - 1),
            (1, end + 1),
            (1, store.payload.len() + 1),
        ] {
            assert!(
                audit(&store, parts, bad_end, true)
                    .is_err_and(|e| e.kind() == io::ErrorKind::InvalidData),
                "parts={parts} end={bad_end}",
            );
        }
    }

    #[test]
    fn sparse_audit_refuses_noncanonical_manifest_with_valid_digest() {
        let dir = Dir::new();
        let mut store = Store::open_large(&dir.0, 1 << 20, 8, 16, false).unwrap();
        let first = vec![7; MIN_CHUNK];
        let last = vec![9; MIN_CHUNK];
        let whole = [first.as_slice(), &last].concat();
        assert!(split(&whole).next().unwrap().len() > MIN_CHUNK);
        store.put(digest(&first), &first).unwrap();
        store.put(digest(&last), &last).unwrap();
        let tx = store.db.begin_write().unwrap();
        {
            let mut objects = tx.open_table(OBJECTS).unwrap();
            objects.remove(&digest(&first)).unwrap();
            objects.remove(&digest(&last)).unwrap();
            let manifest = [digest(&first), digest(&last)];
            objects
                .insert(
                    &digest(&whole),
                    (whole.len() as u32, manifest.as_flattened()),
                )
                .unwrap();
        }
        tx.commit().unwrap();
        let end = store.payload.len();
        assert!(audit(&store, 2, end, true).is_err_and(|e| e.kind() == io::ErrorKind::InvalidData));
    }

    #[test]
    fn standard_open_does_not_recover_a_suffix() {
        let dir = Dir::new();
        let mut store = Store::open(&dir.0, 4096, 8, 16).unwrap();
        store.put(digest(b"prior"), b"prior").unwrap();
        store.payload.append(b"tail").unwrap();
        drop(store);
        let reopened = Store::open_existing(&dir.0, 4096, 8, 16).unwrap();
        assert_eq!(reopened.payload.len(), 9);
        assert_eq!(
            reopened.get(digest(b"prior"), 5).unwrap(),
            Some(b"prior".to_vec())
        );
    }

    #[test]
    fn recovers_an_interrupted_first_append() {
        let dir = Dir::new();
        let mut store = open(&dir.0, false).unwrap();
        store.payload.append(b"first uncommitted bytes").unwrap();
        drop(store);
        let mut reopened = open(&dir.0, true).unwrap();
        assert_eq!(reopened.payload.len(), 0);
        let key = digest(b"first");
        reopened.put(key, b"first").unwrap();
        assert_eq!(reopened.get(key, 5).unwrap(), Some(b"first".to_vec()));
    }
}

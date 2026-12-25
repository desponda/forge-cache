//! Authenticate the committed prefix before recovering an interrupted append.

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
    let mut chunks = indexed_prefix(tx, parts, end)?;
    verify_manifests(payload, tx, parts, &mut chunks)?;
    if chunks.iter().any(|chunk| !chunk.referenced) {
        return Err(corrupt());
    }
    payload.discard_unpublished_tail(end)?;
    Ok(())
}

fn indexed_prefix(tx: &ReadTransaction, parts: u64, end: u64) -> io::Result<Vec<IndexedChunk>> {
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
    let mut highest = 0;
    let mut total = 0_u64;
    for row in table.iter().map_err(Error::other)? {
        left = left.checked_sub(1).ok_or_else(corrupt)?;
        let (key, value) = row.map_err(Error::other)?;
        let (offset, len) = value.value();
        let stop = offset
            .checked_add(u64::from(len))
            .filter(|&stop| stop <= end)
            .ok_or_else(corrupt)?;
        if !(1..=MAX_CHUNK).contains(&(len as usize)) {
            return Err(corrupt());
        }
        highest = highest.max(stop);
        total = total
            .checked_add(u64::from(len))
            .filter(|&sum| sum <= end)
            .ok_or_else(corrupt)?;
        indexed.push(IndexedChunk {
            location: Location {
                offset,
                len,
                digest: *key.value(),
            },
            referenced: false,
        });
    }
    if left != 0 || highest != end || total != end {
        return Err(corrupt());
    }
    // A checked sum and maximum alone could hide an overlap of the same
    // length as a gap. Large owners only append, so demand exact coverage.
    indexed.sort_unstable_by_key(|chunk| chunk.location.offset);
    let mut next = 0;
    for chunk in &indexed {
        if chunk.location.offset != next {
            return Err(corrupt());
        }
        next += u64::from(chunk.location.len);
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

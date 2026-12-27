//! Verified reads using a large owner's pinned pre-write index and segment prefix.

use super::{
    CHUNKS, Key, LARGE_OBJECT_LIMIT, LargeSnapshot, OBJECT_LIMIT, OBJECTS, PresenceIndex, corrupt,
    digest, presence::immediate_presence,
};
use forge_storage::segment::Location;
use std::{
    io::{self, Error, ErrorKind},
    ops::Range,
};

impl LargeSnapshot {
    /// Use the same persisted owner identity as the payload lookup.
    pub fn member_id(&self) -> io::Result<Option<Key>> {
        super::member::read_for(&self.tx, super::StoreFormat::Large)
    }

    /// Authenticate the entire object at this snapshot before returning its slice.
    pub fn get_range(
        &self,
        key: Key,
        size: u64,
        range: Range<usize>,
    ) -> io::Result<Option<Vec<u8>>> {
        if range.start > range.end || range.end as u64 > size {
            return Err(Error::new(ErrorKind::InvalidInput, "invalid blob range"));
        }
        if size == 0 {
            return Ok((key == digest(&[])).then(Vec::new));
        }
        if size > OBJECT_LIMIT as u64 {
            return Ok(None);
        }

        let objects = self.tx.open_table(OBJECTS).map_err(Error::other)?;
        let Some(object) = objects.get(&key).map_err(Error::other)? else {
            return Ok(None);
        };
        let (bytes, manifest) = object.value();
        if u64::from(bytes) != size {
            return Ok(None);
        }
        let (keys, remainder) = manifest.as_chunks::<32>();
        // CDC emits at most one short final part. Bound the allocation before
        // resolving any chunk lookups from this same transaction.
        if keys.is_empty()
            || !remainder.is_empty()
            || keys.len() > (bytes as usize).div_ceil(16 << 10)
        {
            return Err(corrupt());
        }

        let chunks = self.tx.open_table(CHUNKS).map_err(Error::other)?;
        let mut locations = Vec::with_capacity(keys.len());
        for hash in keys {
            let (offset, len) = chunks
                .get(hash)
                .map_err(Error::other)?
                .ok_or_else(corrupt)?
                .value();
            if offset
                .checked_add(u64::from(len))
                .is_none_or(|end| end > self.end)
            {
                return Err(corrupt());
            }
            locations.push(Location {
                offset,
                len,
                digest: *hash,
            });
        }
        self.reader
            .read_verified_range(&locations, bytes as usize, key, range)
            .map(Some)
    }

    /// Check exact metadata presence up to the dedicated owner's size limit.
    pub fn contains(&self, key: Key, size: u64) -> io::Result<bool> {
        if let Some(present) = immediate_presence(&key, size, LARGE_OBJECT_LIMIT) {
            return Ok(present);
        }
        self.presence_index()?.contains_indexed(&key, size)
    }

    /// Open one table for repeated presence checks at this snapshot revision.
    pub fn presence_index(&self) -> io::Result<PresenceIndex<'_>> {
        PresenceIndex::open(&self.tx, LARGE_OBJECT_LIMIT, self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{STORE_SEGMENT_FILE, Store, cas_dir::Dir};
    use std::{fs::OpenOptions, os::unix::fs::FileExt};

    fn owner(dir: &Dir) -> Store {
        Store::open_large(&dir.0, 2 << 20, 8, 32, false).unwrap()
    }

    #[test]
    fn snapshot_keeps_ranges_and_presence_at_its_original_cut() {
        let dir = Dir::new();
        let mut store = owner(&dir);
        let old = b"prior payload";
        let new = b"later payload";
        let old_key = digest(old);
        let new_key = digest(new);
        let size = old.len() as u64;
        store.put(old_key, old).unwrap();
        let before = store.large_snapshot().unwrap();
        store.put(new_key, new).unwrap();
        let after = store.large_snapshot().unwrap();

        let presence = before.presence_index().unwrap();
        for (key, size, expected) in [
            (old_key, size, true),
            (new_key, size, false),
            (old_key, size - 1, false),
            (old_key, 0, false),
            (digest(&[]), 0, true),
            (old_key, u64::MAX, false),
        ] {
            assert_eq!(before.contains(key, size).unwrap(), expected);
            assert_eq!(presence.contains(key, size).unwrap(), expected);
        }
        assert!(after.contains(new_key, size).unwrap());
        assert_eq!(before.get_range(new_key, size, 0..4).unwrap(), None);
        assert_eq!(before.get_range(old_key, size - 1, 0..4).unwrap(), None);
        assert_eq!(
            before.get_range(old_key, size, 2..7).unwrap().as_deref(),
            Some(&old[2..7])
        );
        assert_eq!(
            after.get_range(new_key, size, 2..7).unwrap().as_deref(),
            Some(&new[2..7])
        );
        assert_eq!(before.get_range(old_key, 0, 0..0).unwrap(), None);
        assert_eq!(
            before.get_range(digest(&[]), 0, 0..0).unwrap(),
            Some(Vec::new())
        );
        assert_eq!(
            before
                .get_range(old_key, OBJECT_LIMIT as u64 + 1, 0..0)
                .unwrap(),
            None
        );
        assert_eq!(
            before
                .get_range(old_key, size, 0..old.len() + 1)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
    }

    #[test]
    fn snapshot_rehashes_even_bytes_outside_a_previously_verified_slice() {
        let dir = Dir::new();
        let mut store = owner(&dir);
        let mut data = vec![7; 256 << 10];
        data.extend([9; 73]);
        let key = digest(&data);
        let size = data.len() as u64;
        store.put(key, &data).unwrap();
        let snapshot = store.large_snapshot().unwrap();
        assert_eq!(
            snapshot.get_range(key, size, 2..9).unwrap().as_deref(),
            Some(&data[2..9])
        );
        let tail = {
            let chunks = snapshot.tx.open_table(CHUNKS).unwrap();
            chunks
                .get(&digest(&data[data.len() - 73..]))
                .unwrap()
                .unwrap()
                .value()
                .0
        };
        OpenOptions::new()
            .write(true)
            .open(dir.0.join(STORE_SEGMENT_FILE))
            .unwrap()
            .write_all_at(b"!", tail)
            .unwrap();

        assert!(snapshot.contains(key, size).unwrap());
        for slice in [2..9, 0..0] {
            assert_eq!(
                snapshot.get_range(key, size, slice).unwrap_err().kind(),
                ErrorKind::InvalidData
            );
        }
    }

    #[test]
    fn snapshot_checks_manifest_shape_and_refuses_extents_beyond_the_cut() {
        let dir = Dir::new();
        let mut store = owner(&dir);
        let data = b"frozen payload";
        let key = digest(data);
        let end = data.len() as u64;
        store.put(key, data).unwrap();

        // Install a malformed record and a location outside USAGE's committed end.
        let malformed = digest(b"bad manifest");
        let tx = store.db.begin_write().unwrap();
        {
            let mut chunks = tx.open_table(CHUNKS).unwrap();
            chunks.insert(&key, (end, end as u32)).unwrap();
            let mut objects = tx.open_table(OBJECTS).unwrap();
            objects
                .insert(&malformed, (end as u32, &[1; 31][..]))
                .unwrap();
        }
        tx.commit().unwrap();
        let snapshot = store.large_snapshot().unwrap();
        // The expected bytes on disk still cannot authorize the forged location.
        OpenOptions::new()
            .write(true)
            .open(dir.0.join(STORE_SEGMENT_FILE))
            .unwrap()
            .write_all_at(data, end)
            .unwrap();
        for key in [malformed, key] {
            assert_eq!(
                snapshot.get_range(key, end, 0..1).unwrap_err().kind(),
                ErrorKind::InvalidData
            );
        }
    }
}

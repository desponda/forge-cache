use super::{Key, OBJECTS, Store, digest};
use redb::{ReadOnlyTable, ReadTransaction};
use std::io::{self, Error};
use std::marker::PhantomData;

/// A metadata view for repeated presence checks during one immutable store borrow.
pub struct PresenceIndex<'store> {
    objects: ReadOnlyTable<&'static Key, (u32, &'static [u8])>,
    object_limit: usize,
    // The table owns its redb snapshot. Keep its owner borrowed while it lives.
    store: PhantomData<&'store Store>,
}

pub(super) fn immediate_presence(key: &Key, size: u64, object_limit: usize) -> Option<bool> {
    if size == 0 {
        return Some(*key == digest(&[]));
    }
    (size > object_limit as u64).then_some(false)
}

impl<'store> PresenceIndex<'store> {
    pub(super) fn open(
        tx: &ReadTransaction,
        object_limit: usize,
        _owner: &'store impl Sized,
    ) -> io::Result<Self> {
        let objects = tx.open_table(OBJECTS).map_err(Error::other)?;
        Ok(Self {
            objects,
            object_limit,
            store: PhantomData,
        })
    }

    /// Check the indexed size. A successful get separately verifies content.
    pub fn contains(&self, key: Key, size: u64) -> io::Result<bool> {
        if let Some(present) = immediate_presence(&key, size, self.object_limit) {
            return Ok(present);
        }
        self.contains_indexed(&key, size)
    }

    pub(super) fn contains_indexed(&self, key: &Key, size: u64) -> io::Result<bool> {
        Ok(self
            .objects
            .get(key)
            .map_err(Error::other)?
            .is_some_and(|row| u64::from(row.value().0) == size))
    }
}

impl Store {
    /// Open one object table for repeated metadata lookups. Drop the view before mutating the store.
    ///
    /// ```compile_fail
    /// use forge_service::store::Store;
    /// use std::io;
    ///
    /// fn write_while_view_is_live(store: &mut Store, key: [u8; 32], data: &[u8]) -> io::Result<bool> {
    ///     let view = store.presence_index()?;
    ///     store.put(key, data)?;
    ///     view.contains(key, data.len() as u64)
    /// }
    /// ```
    pub fn presence_index(&self) -> io::Result<PresenceIndex<'_>> {
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        PresenceIndex::open(&tx, self.object_limit(), self)
    }

    /// Metadata presence only. A successful get separately verifies content.
    pub fn contains(&self, key: Key, size: u64) -> io::Result<bool> {
        if let Some(present) = immediate_presence(&key, size, self.object_limit()) {
            return Ok(present);
        }
        self.presence_index()?.contains_indexed(&key, size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{OBJECT_LIMIT, cas_dir::Dir};
    use std::fs::OpenOptions;
    use std::io::ErrorKind;
    use std::os::unix::fs::FileExt;

    #[test]
    fn presence_view_matches_single_lookups() {
        let dir = Dir::new();
        let mut store = Store::open(&dir.0, 4096, 8, 8).unwrap();
        let data = b"present";
        let size = data.len() as u64;
        let present = digest(data);
        let missing = digest(b"missing");
        let empty = digest(&[]);
        store.put(present, data).unwrap();

        let view = store.presence_index().unwrap();
        for (key, size, expected) in [
            (present, size, true),
            (present, size + 1, false),
            (missing, size, false),
            (empty, 0, true),
            (present, 0, false),
            (empty, size, false),
            (present, OBJECT_LIMIT as u64, false),
            (present, OBJECT_LIMIT as u64 + 1, false),
            (present, u64::MAX, false),
            (present, size, true),
        ] {
            assert_eq!(view.contains(key, size).unwrap(), expected);
            assert_eq!(store.contains(key, size).unwrap(), expected);
        }

        drop(view);
        store.put(missing, b"missing").unwrap();
        let view = store.presence_index().unwrap();
        assert!(view.contains(missing, size).unwrap());
    }

    #[test]
    fn presence_only_accepts_large_rows_in_large_mode() {
        const LARGE: usize = 128 << 20;
        for large in [false, true] {
            let dir = Dir::new();
            let store = if large {
                Store::open_large(&dir.0, LARGE as u64, 8, 8192, false).unwrap()
            } else {
                Store::open(&dir.0, LARGE as u64, 8, 8192).unwrap()
            };
            let (exact, over) = ([1; 32], [2; 32]);
            // Inject rows to exercise the size gate without writing 128 MiB of payload.
            let tx = store.db.begin_write().unwrap();
            {
                let mut rows = tx.open_table(OBJECTS).unwrap();
                rows.insert(&exact, (LARGE as u32, &[3; 32][..])).unwrap();
                rows.insert(&over, (LARGE as u32 + 1, &[4; 32][..]))
                    .unwrap();
            }
            tx.commit().unwrap();

            let view = store.presence_index().unwrap();
            for (key, size, present) in [
                (exact, LARGE as u64, large),
                (exact, LARGE as u64 - 1, false),
                (over, LARGE as u64 + 1, false),
                (digest(&[]), 0, true),
                (exact, 0, false),
            ] {
                assert_eq!(store.contains(key, size).unwrap(), present);
                assert_eq!(view.contains(key, size).unwrap(), present);
            }
        }
    }

    #[test]
    fn presence_view_checks_metadata_without_reading_corrupt_payload() {
        let dir = Dir::new();
        let mut store = Store::open(&dir.0, 4096, 8, 8).unwrap();
        let data = b"present";
        let key = digest(data);
        let size = data.len() as u64;
        store.put(key, data).unwrap();
        OpenOptions::new()
            .write(true)
            .open(dir.0.join("payload.v1.seg"))
            .unwrap()
            .write_all_at(b"!", 0)
            .unwrap();

        let view = store.presence_index().unwrap();
        assert!(view.contains(key, size).unwrap());
        assert!(store.contains(key, size).unwrap());
        assert_eq!(
            store.get(key, size).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }

    #[test]
    fn single_presence_fast_paths_do_not_open_an_uncertain_index() {
        for large in [false, true] {
            let dir = Dir::new();
            let mut store = if large {
                Store::open_large(&dir.0, 4096, 8, 8, false).unwrap()
            } else {
                Store::open(&dir.0, 4096, 8, 8).unwrap()
            };
            store.uncertain = true;
            let limit = store.object_limit() as u64;
            let key = digest(b"nonempty");
            assert!(store.contains(digest(&[]), 0).unwrap());
            assert!(!store.contains(key, 0).unwrap());
            assert!(!store.contains(key, limit + 1).unwrap());
            assert!(!store.contains(key, u64::MAX).unwrap());
            for size in [1, limit] {
                assert_eq!(
                    store.contains(key, size).unwrap_err().kind(),
                    ErrorKind::Other
                );
            }
            assert!(matches!(store.presence_index(), Err(e) if e.kind() == ErrorKind::Other));
        }
    }
}

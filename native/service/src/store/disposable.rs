//! Dedicated one-copy volumes use ordinary CAS storage with no authority state.
use super::*;
use redb::TableHandle;

impl Store {
    /// Open a CAS-only volume with its own durable member identity.
    /// A strict open requires the original segment and typed index.
    pub fn open_disposable(
        dir: &Path,
        max_bytes: u64,
        max_objects: u64,
        max_parts: u64,
        require_existing: bool,
    ) -> io::Result<Self> {
        if max_parts > audit::MAX_ROWS {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "ownership part limit exceeded",
            ));
        }
        for name in ["placement.v1", "members.v1"] {
            match dir.join(name).symlink_metadata() {
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(error),
                Ok(_) => return Err(ErrorKind::InvalidInput.into()),
            }
        }
        let mut store = Self::open_mode(
            dir,
            max_bytes,
            max_objects,
            max_parts,
            if require_existing {
                OpenMode::Existing
            } else {
                OpenMode::CreateOrOpen
            },
            StoreFormat::Disposable,
            debt::Policy::Standard,
        )?;
        // Eviction can durably remove a tail manifest before truncation.
        // Authenticate the surviving index and payload before reusing space.
        let tx = store.index()?.begin_read().map_err(Error::other)?;
        let end = tx
            .open_table(USAGE)
            .map_err(Error::other)?
            .get(0)
            .map_err(Error::other)?
            .ok_or_else(corrupt)?
            .value()
            .1;
        drop(tx);
        if store.payload.len() > end {
            store.trim()?;
        }
        Ok(store)
    }

    /// Identify a store whose manifests can be forgotten under CAS pressure.
    pub fn is_disposable(&self) -> bool {
        self.format == StoreFormat::Disposable
    }

    pub(super) fn require_non_disposable(&self) -> io::Result<()> {
        if self.is_disposable() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "disposable volume stores CAS only",
            ));
        }
        Ok(())
    }
}

pub(super) fn check_index(tx: &redb::ReadTransaction) -> io::Result<()> {
    let known = [
        OBJECTS.name(),
        CHUNKS.name(),
        USAGE.name(),
        member::MEMBER.name(),
    ];
    if tx
        .list_tables()
        .map_err(Error::other)?
        .any(|table| !known.contains(&table.name()))
        || tx
            .list_multimap_tables()
            .map_err(Error::other)?
            .next()
            .is_some()
        || tx
            .open_table(USAGE)
            .map_err(Error::other)?
            .len()
            .map_err(Error::other)?
            != 1
    {
        return Err(corrupt());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::cas_dir::Dir;
    use std::fs;
    use std::io::{Seek, SeekFrom, Write};

    const BLOCK: u64 = 4096;
    const HOT: [u8; BLOCK as usize] = [11; BLOCK as usize];
    const COLD: [u8; BLOCK as usize] = [22; BLOCK as usize];
    const NEW: [u8; BLOCK as usize] = [33; BLOCK as usize];

    fn open(dir: &Path, strict: bool) -> io::Result<Store> {
        Store::open_disposable(dir, 2 * BLOCK, 2, 2, strict)
    }

    #[test]
    fn object_and_reference_pressure_allow_a_single_verified_refill() {
        for (objects, parts) in [(2, 8), (8, 2)] {
            let dir = Dir::new();
            let open = |existing| {
                Store::open_disposable(&dir.0, 1 << 20, objects, parts, existing)
                    .unwrap()
                    .into_retaining(|_| panic!("CAS only"), RetentionPolicy::Fifo)
                    .unwrap()
            };
            let mut db = open(false);
            let blob = |i: u32| i.to_le_bytes();
            for i in 0..128 {
                let data = blob(i);
                let key = digest(&data);
                if i % 2 == 0 {
                    db.put_batch(&[(key, &data)]).unwrap().remove(0).unwrap();
                } else {
                    assert_ne!(db.put(key, &data).unwrap().placement, Placement::Full);
                }
                assert_eq!(db.get(key, 4).unwrap().unwrap(), data);
                if i >= 2 {
                    assert_eq!(db.get(digest(&blob(i - 2)), 4).unwrap(), None);
                    assert_eq!(
                        db.get(digest(&blob(i - 1)), 4).unwrap().unwrap(),
                        blob(i - 1)
                    );
                }
            }
            drop(db);
            let db = open(true);
            for i in 0..128 {
                assert_eq!(db.get(digest(&blob(i)), 4).unwrap().is_some(), i >= 126);
            }
        }
    }

    #[test]
    fn successive_hot_build_outputs_turn_over_at_the_two_record_cap() {
        let dir = Dir::new();
        let open = |existing| {
            Store::open_disposable(&dir.0, 1 << 20, 2, 16, existing)
                .unwrap()
                .into_retaining(|_| panic!("CAS only"), RetentionPolicy::SecondChance)
                .unwrap()
        };
        let outputs = (*b"ABC").map(|byte| vec![byte; 393_216]);
        let mut db = open(false);
        for bytes in &outputs {
            let key = digest(bytes);
            let outcome = db.put(key, bytes).unwrap();
            assert_ne!(outcome.placement, Placement::Full, "{outcome:?}");
            for _ in 0..3 {
                assert_eq!(
                    db.get(key, bytes.len() as u64).unwrap().as_ref(),
                    Some(bytes)
                );
            }
        }
        drop(db);
        let db = open(true);
        for (i, bytes) in outputs.iter().enumerate() {
            let result = db.get(digest(bytes), bytes.len() as u64).unwrap();
            assert_eq!(result.as_ref(), (i > 0).then_some(bytes));
        }
    }

    #[test]
    fn disposable_pressure_and_strict_reopen_keep_identity_and_survivors() {
        let dir = Dir::new();
        assert!(matches!(open(&dir.0, true), Err(e) if e.kind() == ErrorKind::NotFound));
        assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 0);
        let store = open(&dir.0, false).unwrap();
        let id = store.member_id().unwrap().unwrap();
        assert_ne!(id, [0; 32]);
        assert_eq!(store.object_limit(), OBJECT_LIMIT);

        let hot = digest(&HOT);
        let cold = digest(&COLD);
        let new = digest(&NEW);
        let mut cache = store
            .into_retaining(|_| panic!("CAS only"), RetentionPolicy::SecondChance)
            .unwrap();
        assert_eq!(cache.put(hot, &HOT).unwrap().placement, Placement::Stored);
        assert_eq!(cache.put(cold, &COLD).unwrap().placement, Placement::Stored);
        assert_eq!(
            cache.get(hot, BLOCK).unwrap().as_deref(),
            Some(HOT.as_slice())
        );
        let refill = cache.put(new, &NEW).unwrap();
        assert_eq!(refill.placement, Placement::Tail(cold));
        assert_eq!(refill.rotations, 1);
        drop(cache);

        let mut store = open(&dir.0, true).unwrap();
        assert_eq!(store.ensure_member_id().unwrap(), id);
        assert_eq!(store.member_id().unwrap(), Some(id));
        let cache = store
            .into_retaining(|_| panic!("CAS only"), RetentionPolicy::SecondChance)
            .unwrap();
        assert_eq!(
            cache.get(hot, BLOCK).unwrap().as_deref(),
            Some(HOT.as_slice())
        );
        assert_eq!(cache.get(cold, BLOCK).unwrap(), None);
        assert_eq!(
            cache.get(new, BLOCK).unwrap().as_deref(),
            Some(NEW.as_slice())
        );
        assert_eq!(
            fs::metadata(dir.0.join(STORE_SEGMENT_FILE)).unwrap().len(),
            2 * BLOCK
        );
        drop(cache);
        assert_eq!(open(&dir.0, false).unwrap().member_id().unwrap(), Some(id));

        let other = Dir::new();
        assert_ne!(
            open(&other.0, false).unwrap().member_id().unwrap(),
            Some(id)
        );
    }

    #[test]
    fn disposable_reopen_authenticates_the_prefix_before_trimming() {
        for damaged in [false, true] {
            let dir = Dir::new();
            let mut store = open(&dir.0, false).unwrap();
            let pin = store.member_id().unwrap();
            let hot = digest(&HOT);
            store.put(hot, &HOT).unwrap();
            drop(store);

            let segment = dir.0.join(STORE_SEGMENT_FILE);
            let mut file = fs::OpenOptions::new().write(true).open(&segment).unwrap();
            if damaged {
                file.write_all(&[0]).unwrap();
            }
            file.seek(SeekFrom::End(0)).unwrap();
            file.write_all(&COLD).unwrap();
            file.sync_all().unwrap();
            drop(file);

            if damaged {
                assert!(matches!(open(&dir.0, true), Err(e) if e.kind() == ErrorKind::InvalidData));
                assert_eq!(fs::metadata(&segment).unwrap().len(), 2 * BLOCK);
            } else {
                let store = open(&dir.0, true).unwrap();
                assert_eq!(store.member_id().unwrap(), pin);
                assert_eq!(
                    store.get(hot, BLOCK).unwrap().as_deref(),
                    Some(HOT.as_slice())
                );
                assert_eq!(fs::metadata(&segment).unwrap().len(), BLOCK);
            }
        }
    }

    #[test]
    fn disposable_rejects_other_formats_even_after_index_rename() {
        type Open = fn(&Path, u64, u64, u64, bool) -> io::Result<Store>;
        let open_standard: Open = |dir, bytes, objects, parts, strict| {
            if strict {
                Store::open_existing(dir, bytes, objects, parts)
            } else {
                Store::open(dir, bytes, objects, parts)
            }
        };
        let profiles: [(StoreFormat, Open); 3] = [
            (StoreFormat::Standard, open_standard),
            (StoreFormat::Large, Store::open_large),
            (StoreFormat::Mapping, Store::open_mapping),
        ];
        for (format, other) in profiles {
            for disposable_first in [false, true] {
                let dir = Dir::new();
                let (source, target, create, reopen): (_, _, Open, Open) = if disposable_first {
                    (
                        StoreFormat::Disposable,
                        format,
                        Store::open_disposable,
                        other,
                    )
                } else {
                    (
                        format,
                        StoreFormat::Disposable,
                        other,
                        Store::open_disposable,
                    )
                };
                let mut store = create(&dir.0, 2 * BLOCK, 2, 2, false).unwrap();
                let pin = store.ensure_member_id().unwrap();
                drop(store);
                let source = dir.0.join(source.index_name());
                let target = dir.0.join(target.index_name());
                assert!(reopen(&dir.0, 2 * BLOCK, 2, 2, false).is_err());
                assert!(!target.exists());
                fs::rename(&source, &target).unwrap();
                for strict in [false, true] {
                    assert!(matches!(reopen(&dir.0, 2 * BLOCK, 2, 2, strict),
                        Err(e) if e.kind() == ErrorKind::InvalidData));
                }
                fs::rename(&target, &source).unwrap();
                let store = create(&dir.0, 2 * BLOCK, 2, 2, true).unwrap();
                assert_eq!(store.member_id().unwrap(), Some(pin));
            }
        }
    }

    #[test]
    fn disposable_rejects_an_ordinary_seal_or_an_action_table() {
        for wrong_seal in [false, true] {
            let dir = Dir::new();
            let store = open(&dir.0, false).unwrap();
            let pin = store.member_id().unwrap().unwrap();
            let tx = store.db.begin_write().unwrap();
            if wrong_seal {
                tx.open_table(member::MEMBER)
                    .unwrap()
                    .insert(4, (&pin, &member::checksum(pin)))
                    .unwrap();
            } else {
                tx.open_table(ACTIONS).unwrap();
            }
            tx.commit().unwrap();
            drop(store);
            assert!(matches!(open(&dir.0, true), Err(e) if e.kind() == ErrorKind::InvalidData));
        }
    }

    #[test]
    fn disposable_refuses_action_placement_and_repair_mutations() {
        let dir = Dir::new();
        let mut store = open(&dir.0, false).unwrap();
        let key = digest(&HOT);
        assert_eq!(
            store.put_action(key, BLOCK, b"action").unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(store.get_action(key, BLOCK).unwrap(), None);
        assert_eq!(
            store.accept_placement(1, key).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert!(store.prepare_placement((1, key), (2, [2; 32])).is_err());
        assert!(store.resume_placement(1, key).is_err());
        assert_eq!(store.placement_receipt().unwrap(), None);
        assert_eq!(
            store.queue_repairs(&[(key, BLOCK)]).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert!(store.complete_repair(key, BLOCK).is_err());

        let one = Dir::new();
        let two = Dir::new();
        let mut stores = [
            Store::open(&one.0, 2 * BLOCK, 2, 2).unwrap(),
            Store::open(&two.0, 2 * BLOCK, 2, 2).unwrap(),
            store,
        ];
        assert!(Store::put_replicas(&mut stores, &[(key, &HOT)]).is_err());
        for store in &stores {
            assert_eq!(store.get(key, BLOCK).unwrap(), None);
        }
        drop(stores);
        assert!(open(&dir.0, true).is_ok());
    }
}

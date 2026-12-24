use super::*;
use crate::store::cas_dir::Dir;

#[test]
fn repeated_and_shared_chunks_with_unpublished_tail() {
    let dir = Dir::new();
    let mut s = Store::open(&dir.0, 1 << 20, 3, 5).unwrap();
    assert_eq!(s.audit(None).unwrap().end, 0);
    let a = vec![7; 262144];
    let b = vec![8; 262144];
    let ab = [a.as_slice(), a.as_slice(), b.as_slice()].concat();
    s.put(digest(&ab), &ab).unwrap();
    s.put(digest(&a), &a).unwrap();
    s.put_action([3; 32], 2, b"x").unwrap();
    s.payload.append(b"tail").unwrap();
    drop(s);
    let s = Store::open(&dir.0, 1 << 20, 3, 5).unwrap();
    let mut visited = Vec::new();
    let r = s
        .audit_with_actions(Some(digest(&ab)), |key, size, data| {
            visited.push((key, size, data.to_vec()));
            Ok(())
        })
        .unwrap();
    assert_eq!(visited, vec![([3; 32], 2, b"x".to_vec())]);
    assert!(s.verified.iter().all(|m| m.lock().unwrap().is_none()));
    assert_eq!(
        (r.parts, r.end, r.action_bytes, r.actions),
        (4, 524288, 1, 1)
    );
    let v = r.victim.unwrap();
    assert_eq!((v.parts, v.remaining_end), (3, 262144));
    assert_eq!(v.exclusive, vec![digest(&b)]);
    assert!(
        s.audit(Some(digest(&a)))
            .unwrap()
            .victim
            .unwrap()
            .exclusive
            .is_empty()
    );
    assert!(s.audit(Some([0; 32])).unwrap().victim.is_none());
    assert_eq!(s.payload.len(), 524292);
    assert_eq!(s.get(digest(&ab), ab.len() as u64).unwrap().unwrap(), ab);
}

#[test]
fn reject_inconsistent_snapshots() {
    for fault in 0..13 {
        let dir = Dir::new();
        let mut s = Store::open(&dir.0, 1024, 4, 8).unwrap();
        let k = digest(b"abc");
        let h = digest(b"bc");
        s.put(k, b"abc").unwrap();
        s.put(h, b"bc").unwrap();
        s.put_action(k, 3, b"x").unwrap();
        let tx = s.db.begin_write().unwrap();
        {
            let mut chunks = tx.open_table(CHUNKS).unwrap();
            let mut usage = tx.open_table(USAGE).unwrap();
            let mut objects = tx.open_table(OBJECTS).unwrap();
            match fault {
                0 => {
                    usage.insert(0, (3, 5)).unwrap();
                }
                1 => {
                    usage.insert(0, (2, 4)).unwrap();
                }
                2 => {
                    usage.insert(1, (1, 0)).unwrap();
                }
                3 => {
                    usage.insert(2, (0, 0)).unwrap();
                }
                4 => {
                    chunks.remove(&k).unwrap();
                }
                5 => {
                    objects.remove(&k).unwrap();
                    usage.insert(0, (1, 5)).unwrap();
                }
                6 => {
                    chunks.insert(&h, (1, 2)).unwrap();
                    usage.insert(0, (2, 3)).unwrap();
                }
                7 => {
                    chunks.insert(&h, (u64::MAX, 2)).unwrap();
                }
                8 => {
                    objects.insert(&k, (2, h.as_slice())).unwrap();
                }
                9 => {
                    objects.insert(&h, (3, k.as_slice())).unwrap();
                }
                10 => {
                    objects.insert(&h, (2, &h[..31])).unwrap();
                }
                11 => {
                    chunks.insert(&h, (0, 2)).unwrap();
                }
                _ => {
                    tx.open_table(ACTIONS)
                        .unwrap()
                        .insert((&k, 3), (&h, b"x".as_slice()))
                        .unwrap();
                }
            }
        }
        tx.commit().unwrap();
        assert_eq!(
            s.audit(Some(k)).unwrap_err().kind(),
            ErrorKind::InvalidData,
            "fault {fault}"
        );
    }
}

#[test]
fn matching_digests_do_not_excuse_noncanonical_cdc_or_an_orphan() {
    for orphan in [false, true] {
        let dir = Dir::new();
        let mut s = Store::open(&dir.0, 1 << 20, 4, 8).unwrap();
        let a = vec![7; if orphan { 256 << 10 } else { 16 << 10 }];
        let b = vec![8; 16 << 10];
        let keys = [digest(&a), digest(&b)];
        for (key, data) in keys.iter().zip([&a, &b]) {
            s.put(*key, data).unwrap();
        }
        let tx = s.db.begin_write().unwrap();
        {
            let mut table = tx.open_table(OBJECTS).unwrap();
            for key in &keys {
                table.remove(key).unwrap();
            }
            let second = if orphan { &a } else { &b };
            let data = [a.as_slice(), second.as_slice()].concat();
            let manifest = [keys[0], digest(second)];
            table
                .insert(&digest(&data), (data.len() as u32, manifest.as_flattened()))
                .unwrap();
        }
        tx.commit().unwrap();
        assert_eq!(s.audit(None).unwrap_err().kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn selective_eviction_preserves_shared_chunks_and_hot_action_after_restart() {
    let dir = Dir::new();
    let mut s = Store::open(&dir.0, 1 << 20, 4, 6).unwrap();
    let hot = vec![7; 262144];
    let cold = [hot.as_slice(), hot.as_slice(), &vec![8; 262144]].concat();
    let h = digest(&hot);
    let c = digest(&cold);
    s.put(h, &hot).unwrap();
    s.put(c, &cold).unwrap();
    s.put_action(h, 1, b"hot").unwrap();
    s.put_action(h, 2, b"cold").unwrap();
    let decode = |bytes: &[u8]| match bytes {
        b"hot" => Ok(vec![(h, 262144)]),
        b"cold" => Ok(vec![(h, 262144), (c, 786432), (c, 786432)]),
        _ => Err(corrupt()),
    };
    let e = s.evict_metadata(c, decode).unwrap().unwrap();
    assert_eq!((e.invalidations, e.remaining_end), (1, 262144));
    assert!(s.evict_metadata(c, decode).unwrap().is_none());
    drop(s);
    let s = Store::open(&dir.0, 1 << 20, 4, 6).unwrap();
    let r = s.audit(None).unwrap();
    assert_eq!(
        (r.parts, r.end, r.actions, r.action_bytes),
        (1, 262144, 1, 3)
    );
    assert_eq!(s.payload.len(), 524288);
    assert_eq!(s.get(h, 262144).unwrap().unwrap(), hot);
    assert!(s.get(c, 786432).unwrap().is_none());
    assert_eq!(s.get_action(h, 1).unwrap().unwrap(), b"hot");
    assert!(s.get_action(h, 2).unwrap().is_none());
}

#[test]
fn dependency_error_aborts_before_any_metadata_changes() {
    let dir = Dir::new();
    let mut s = Store::open(&dir.0, 1024, 3, 3).unwrap();
    let key = digest(b"x");
    s.put(key, b"x").unwrap();
    s.put_action(key, 1, b"a").unwrap();
    s.put_action(key, 2, b"b").unwrap();
    for failure in [
        Err(corrupt()),
        Ok(vec![(key, 2)]),
        Ok(vec![([0; 32], 1)]),
        Ok(vec![(key, 1); 4099]),
    ] {
        let mut bad = Some(failure);
        assert!(
            s.evict_metadata(key, |data| if data == b"a" {
                Ok(vec![(key, 1)])
            } else {
                bad.take().unwrap()
            })
            .is_err()
        );
        let r = s.audit(None).unwrap();
        assert_eq!((r.parts, r.actions, r.action_bytes), (1, 2, 2));
        assert_eq!(s.get(key, 1).unwrap().unwrap(), b"x");
    }
}

#[test]
fn final_owner_leaves_unpublished_bytes_charged() {
    let dir = Dir::new();
    let mut s = Store::open(&dir.0, 3, 1, 1).unwrap();
    let k = digest(b"abc");
    s.put(k, b"abc").unwrap();
    let e = s.evict_metadata(k, |_| unreachable!()).unwrap().unwrap();
    assert_eq!((e.invalidations, e.remaining_end), (0, 0));
    assert_eq!(s.audit(None).unwrap().parts, 0);
    assert_eq!(s.put(k, b"abc").unwrap_err().kind(), ErrorKind::StorageFull);
    assert_eq!(s.payload.len(), 3);
}

#[test]
fn audit_rejects_damage_after_cached_read_and_out_of_band_growth() {
    use std::os::unix::fs::FileExt;
    let dir = Dir::new();
    let mut s = Store::open(&dir.0, 1 << 20, 2, 3).unwrap();
    let data = vec![7; 524288];
    let k = digest(&data);
    s.put(k, &data).unwrap();
    s.get(k, data.len() as u64).unwrap().unwrap();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(dir.0.join("payload.v1.seg"))
        .unwrap();
    file.write_all_at(b"x", 0).unwrap();
    assert!(s.evict_metadata(k, |_| unreachable!()).is_err());
    file.write_all_at(&[7], 0).unwrap();
    s.audit(None).unwrap();
    file.set_len(262145).unwrap();
    assert!(s.audit(None).is_err());
}

#[test]
fn explicit_audit_budget_precedes_manifest_traversal() {
    let dir = Dir::new();
    let s = Store::open(&dir.0, 1024, 1, MAX_ROWS + 1).unwrap();
    let tx = s.db.begin_write().unwrap();
    tx.open_table(USAGE)
        .unwrap()
        .insert(0, (MAX_ROWS + 1, 0))
        .unwrap();
    tx.commit().unwrap();
    assert_eq!(s.audit(None).unwrap_err().kind(), ErrorKind::StorageFull);
}

#[test]
fn cumulative_dependency_budget_aborts_even_with_repeated_refs() {
    let dir = Dir::new();
    let mut s = Store::open(&dir.0, 128, 66, 66).unwrap();
    let key = digest(b"x");
    s.put(key, b"x").unwrap();
    for size in 0..65 {
        s.put_action(key, size, b"x").unwrap();
    }
    let error = s
        .evict_metadata(key, |_| Ok(vec![(key, 1); 4096]))
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::StorageFull);
    let r = s.audit(None).unwrap();
    assert_eq!((r.parts, r.actions, r.action_bytes), (1, 65, 65));
}

#[test]
fn unknown_owners_prevent_maintenance() {
    for multi in [true, false] {
        let dir = Dir::new();
        let open = || Store::open(&dir.0, 128, 4, 4).unwrap();
        let mut db = open();
        let key = digest(b"a");
        db.put(key, b"a").unwrap();
        db.payload.append(b"tail").unwrap();
        let tx = db.db.begin_write().unwrap();
        if multi {
            tx.open_multimap_table(redb::MultimapTableDefinition::<u8, u8>::new("future"))
                .unwrap();
        } else {
            tx.open_table(TableDefinition::<u8, u8>::new("future"))
                .unwrap();
        }
        tx.commit().unwrap();
        assert_eq!(db.trim().unwrap_err().kind(), ErrorKind::InvalidData);
        assert_eq!(
            db.evict(key, |_| unreachable!()).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        drop(db);
        let db = open();
        assert_eq!(db.payload.len(), 5);
        assert_eq!(db.get(key, 1).unwrap().unwrap(), b"a");
    }
}

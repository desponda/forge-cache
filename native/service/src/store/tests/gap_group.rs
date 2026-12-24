use super::*;
use failed_sync::{Timing, inject};

// CDC v1 minimum-boundary vector from native/tests/compatibility.rs.
fn short_chunk(id: u8) -> Vec<u8> {
    let mut bytes = vec![id; 16384];
    bytes.extend([104, 108]);
    bytes
}

fn mixed(gap: usize, spare: u64, failure: Option<Timing>) {
    let dir = Dir::new();
    let path = dir.0.join("payload.v1.seg");
    let a = vec![7; 262144];
    let hole = vec![8; gap];
    let c = [9; 4096];
    let x = short_chunk(1);
    let y = [2; 4093];
    let blob = [&x[..], &a, &x, &y].concat();
    let key = digest(&blob);
    let action = digest(b"action");
    let mut physical = [&a[..], &hole, &c].concat();
    let end = physical.len() as u64;
    let open = || Store::open(&dir.0, end + 32 + spare, 8, 16).unwrap();
    let decode = |data: &[u8]| Ok(vec![(data.try_into().unwrap(), 4096)]);
    let mut db = open();
    for data in [&a[..], &hole, &c] {
        db.put(digest(data), data).unwrap();
    }
    db.put_action(action, 6, &digest(&c)).unwrap();
    assert_eq!(db.evict(digest(&hole), decode).unwrap(), Some((0, 0)));
    let fault = failure.map(|_| inject(&mut db, &dir.0));
    db.enable_ownership_with_actions(decode).unwrap();

    let check = |db: &Store, live: bool| {
        let audit = db.audit(None).unwrap();
        let indexed = 266240 + if live { 20479 } else { 0 };
        assert_eq!((audit.end, audit.parts), (end, if live { 6 } else { 2 }));
        assert_eq!(
            db.inventory().unwrap().summary().indexed_bytes,
            Some(indexed)
        );
        assert_eq!(
            db.get(key, blob.len() as u64).unwrap().as_ref(),
            live.then_some(&blob)
        );
        for data in [&a[..], &c] {
            assert_eq!(
                db.get(digest(data), data.len() as u64).unwrap().unwrap(),
                data
            );
        }
        assert_eq!(db.get_action(action, 6).unwrap().unwrap(), digest(&c));
        assert_eq!(
            db.ownership(digest(&c)).unwrap().unwrap().dependent_actions,
            Some(1)
        );
        assert_eq!(
            db.ownership(digest(&a)).unwrap().unwrap().exclusive_bytes,
            if live { 0 } else { 262144 }
        );
        if live {
            let owner = db.ownership(key).unwrap().unwrap();
            assert_eq!(
                (owner.parts, owner.exclusive_chunks, owner.exclusive_bytes),
                (4, 2, 20479)
            );
        }
    };

    if gap < 20480 {
        assert_eq!(
            db.put_reusing_gap(key, &blob).unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        check(&db, false);
        assert_eq!(std::fs::read(path).unwrap(), physical);
        return;
    }
    // Only aggregate rounding fits. The last guard byte must remain untouched.
    physical[a.len()..a.len() + 20479].copy_from_slice(&[&x[..], &y].concat());
    if let Some(timing) = failure {
        let fault = fault.unwrap();
        fault.arm(1, timing);
        assert!(db.put_reusing_gap(key, &blob).is_err());
        assert!(fault.fired());
        assert!(db.inventory().is_err());
        drop(db);
        assert_eq!(std::fs::read(&path).unwrap(), physical);
        db = open();
        db.enable_ownership_with_actions(decode).unwrap();
        let live = db.contains(key, blob.len() as u64).unwrap();
        if matches!(timing, Timing::After) {
            assert!(live);
        }
        check(&db, live);
    }
    db.put_reusing_gap(key, &blob).unwrap();
    check(&db, true);
    drop(db);
    let mut db = open();
    db.enable_ownership_with_actions(decode).unwrap();
    check(&db, true);
    assert_eq!(std::fs::read(path).unwrap(), physical);
}

#[test]
fn gap_group_places_all_missing_chunks_together_even_when_prefix_fits_append() {
    mixed(20480, 0, None);
    mixed(20480, 16386, None);
    mixed(16384, 16386, None);
}

#[test]
fn failed_gap_group_commit_recovers_all_chunks_or_none() {
    for timing in [Timing::Before, Timing::After] {
        mixed(20480, 0, Some(timing));
    }
}

#[test]
fn gap_group_rejects_excess_chunks_or_bytes_before_writing() {
    // Distinct maximum chunks differ only inside the prefix skipped by Gear.
    let blocks = |first: u8| {
        let mut bytes = vec![7; 17 * 262144];
        for (i, chunk) in bytes.as_chunks_mut::<262144>().0.iter_mut().enumerate() {
            chunk[0] = first + i as u8;
        }
        bytes
    };
    let dir = Dir::new();
    let hole = blocks(100);
    let mut db = Store::open(&dir.0, hole.len() as u64 + 1, 8, 128).unwrap();
    db.put(digest(&hole), &hole).unwrap();
    db.put(digest(b"z"), b"z").unwrap();
    db.evict(digest(&hole), |_| unreachable!()).unwrap();
    db.enable_ownership_with_actions(|_| unreachable!())
        .unwrap();
    let path = dir.0.join("payload.v1.seg");
    let before = std::fs::read(&path).unwrap();
    let many: Vec<_> = (0..65).flat_map(short_chunk).collect();
    for data in [many, blocks(0)] {
        let key = digest(&data);
        assert_eq!(
            db.put_reusing_gap(key, &data).unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        assert!(!db.contains(key, data.len() as u64).unwrap());
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
    assert_eq!(db.audit(None).unwrap().parts, 1);
}

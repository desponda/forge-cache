use super::*;

fn retaining(dir: &Dir, capacity: u64) -> RetainingStore {
    Store::open(&dir.0, capacity, 16, 16)
        .unwrap()
        .into_retaining(|_| Ok(vec![]), RetentionPolicy::Fifo)
        .unwrap()
}

#[test]
fn budget_tracks_only_committed_action_bytes_across_rebuilds() {
    let dir = Dir::new();
    let key = [3; 32];
    let open = || retaining(&dir, 4106);
    let mut db = open();
    assert_eq!(db.grouping_budget(), 4106);
    let data = [1; 4096];
    db.put(digest(&data), &data).unwrap();
    for (value, remaining) in [(&b"ab"[..], 8), (b"ab", 8), (b"abcdef", 4), (b"x", 9)] {
        db.put_action(key, 42, value).unwrap();
        assert_eq!(db.grouping_budget(), remaining);
    }
    db.put_action(key, 43, b"yz").unwrap();
    let err = db.put_action(key, 42, b"123456789").unwrap_err();
    assert_eq!(err.kind(), ErrorKind::StorageFull);
    assert_eq!(db.grouping_budget(), 7);
    drop(db);

    let mut db = open();
    assert_eq!(db.grouping_budget(), 7);
    assert_eq!(db.store().get_action(key, 42).unwrap().unwrap(), b"x");
    db.put_action(key, 43, b"123456789").unwrap();
    assert_eq!(db.grouping_budget(), 0);
}

#[test]
fn corrupt_action_cannot_release_budget_on_overwrite_or_rebuild() {
    let dir = Dir::new();
    let key = [5; 32];
    let mut db = retaining(&dir, 4096);
    db.put_action(key, 1, b"old").unwrap();
    let tx = db.store().db.begin_write().unwrap();
    tx.open_table(ACTIONS)
        .unwrap()
        .insert((&key, 1), (&key, b"old".as_slice()))
        .unwrap();
    tx.commit().unwrap();
    let err = db.put_action(key, 1, b"x").unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert_eq!(db.grouping_budget(), 4093);
    drop(db);

    let store = Store::open(&dir.0, 4096, 16, 16).unwrap();
    assert!(
        store
            .into_retaining(|_| Ok(vec![]), RetentionPolicy::Fifo)
            .is_err()
    );
}

#[test]
fn interior_holes_are_not_append_budget() {
    let dir = Dir::new();
    let open = || retaining(&dir, 16387);
    let mut db = open();
    db.put_action([9; 32], 1, b"abc").unwrap();
    let [a, b] = [1, 2].map(|n| [n; 8192]);
    for data in [&a, &b] {
        db.put(digest(data), data).unwrap();
    }
    let large = [3; 8193];
    assert_eq!(
        db.put(digest(&large), &large).unwrap().placement,
        Placement::Full
    );
    assert_eq!(db.grouping_budget(), 0);
    let c = [4; 4096];
    assert_eq!(
        db.put(digest(&c), &c).unwrap().placement,
        Placement::Gap(digest(&a))
    );
    assert_eq!(db.grouping_budget(), 0);
    // Removing b exposes the unused half of a as additional tail space.
    let d = [5; 6144];
    assert_eq!(
        db.put(digest(&d), &d).unwrap().placement,
        Placement::Tail(digest(&b))
    );
    assert_eq!(db.grouping_budget(), 6144);
    drop(db);
    assert_eq!(open().grouping_budget(), 6144);
}

#[test]
fn uncertain_action_commit_disables_grouping_until_rebuild() {
    use failed_sync::{Timing, inject};
    for timing in [Timing::Before, Timing::After] {
        for nth in 1..=2 {
            let dir = Dir::new();
            let key = [7; 32];
            let mut store = Store::open(&dir.0, 4096, 16, 16).unwrap();
            store.put_action(key, 1, b"old").unwrap();
            let fault = inject(&mut store, &dir.0);
            let mut db = store
                .into_retaining(|_| Ok(vec![]), RetentionPolicy::Fifo)
                .unwrap();
            assert_eq!(db.grouping_budget(), 4093);
            fault.arm(nth, timing);
            // Each ordinary action commit has one sync. Fail either the
            // growing update or the subsequent shrinking update.
            let (before, after): (&[u8], &[u8]) = if nth == 1 {
                (b"old", b"longer")
            } else {
                db.put_action(key, 1, b"longer").unwrap();
                assert_eq!(db.grouping_budget(), 4090);
                (b"longer", b"x")
            };
            assert!(db.put_action(key, 1, after).is_err());
            assert!(fault.fired());
            assert_eq!(db.grouping_budget(), 0);
            drop(db);

            let db = retaining(&dir, 4096);
            let action = db.store().get_action(key, 1).unwrap().unwrap();
            assert!(action == before || action == after);
            if matches!(timing, Timing::After) {
                assert_eq!(action, after);
            }
            assert_eq!(db.grouping_budget(), 4096 - action.len() as u64);
        }
    }
}

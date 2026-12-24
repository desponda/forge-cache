use super::*;

#[test]
fn audited_gap_admits_one_blob_at_capacity_without_moving_survivors() {
    const BLOCK: u64 = 256 << 10;
    fn decode(data: &[u8]) -> io::Result<Vec<(Key, u64)>> {
        Ok(vec![(data.try_into().unwrap(), BLOCK)])
    }
    let dir = Dir::new();
    let path = dir.0.join("payload.v1.seg");
    // Allow exactly the segment and one encoded output digest. Metadata slots remain.
    let open = || Store::open(&dir.0, 3 * BLOCK + 32, 8, 8).unwrap();
    let [a, b, c, d, extra] = [7, 8, 9, 10, 11].map(|id| vec![id; BLOCK as usize]);
    let action = digest(b"action");
    let mut db = open();
    for data in [&a, &b, &c] {
        db.put(digest(data), data).unwrap();
    }
    db.put_action(action, 6, &digest(&c)).unwrap();
    assert_eq!(db.evict(digest(&b), decode).unwrap(), Some((0, 0)));
    drop(db);
    assert_eq!(std::fs::read(&path).unwrap(), [&a[..], &b, &c].concat());

    let check = |db: &Store| {
        assert_eq!(std::fs::read(&path).unwrap(), [&a[..], &d, &c].concat());
        for data in [&a, &d, &c] {
            let key = digest(data);
            assert_eq!(&db.get(key, BLOCK).unwrap().unwrap(), data);
            let owner = db.ownership(key).unwrap().unwrap();
            assert_eq!(
                (owner.parts, owner.exclusive_chunks, owner.exclusive_bytes),
                (1, 1, BLOCK)
            );
            assert_eq!(owner.dependent_actions, Some(u64::from(data == &c)));
        }
        for data in [&b, &extra] {
            assert!(db.get(digest(data), BLOCK).unwrap().is_none());
        }
        assert_eq!(db.get_action(action, 6).unwrap().unwrap(), digest(&c));
        let summary = *db.inventory().unwrap().summary();
        assert_eq!(
            (summary.objects, summary.chunks, summary.actions),
            (3, 3, 1)
        );
        assert_eq!(summary.committed_end, 3 * BLOCK);
        assert_eq!(summary.indexed_bytes, Some(3 * BLOCK));
        let report = db.audit(None).unwrap();
        assert_eq!((report.parts, report.action_bytes), (3, 32));
    };

    let mut db = open();
    db.enable_ownership_with_actions(decode).unwrap();
    let mut pinned = db.inventory().unwrap();
    let before = *pinned.summary();
    assert_eq!(before.indexed_bytes, Some(2 * BLOCK));
    assert_eq!(before.committed_end, 3 * BLOCK);
    db.put_reusing_gap(digest(&d), &d).unwrap();
    db.put_reusing_gap(digest(&d), &d).unwrap();
    assert_eq!(
        db.put_reusing_gap(digest(&extra), &extra)
            .unwrap_err()
            .kind(),
        ErrorKind::StorageFull
    );
    check(&db);
    assert_eq!(pinned.summary(), &before);
    let page = pinned.page(32).unwrap();
    assert!(!page.more);
    let mut expected = [digest(&a), digest(&c)];
    expected.sort_unstable();
    assert_eq!(
        page.entries
            .into_iter()
            .map(|entry| entry.digest)
            .collect::<Vec<_>>(),
        [expected[0], expected[1], action]
    );
    drop(pinned);
    drop(db);

    let mut db = open();
    db.enable_ownership_with_actions(decode).unwrap();
    check(&db);
}

#[test]
fn gap_cursor_advances_only_after_success_and_expires_on_tail_shrink() {
    let dir = Dir::new();
    let mut db = Store::open(&dir.0, 16384, 8, 8).unwrap();
    let a = [1; 4096];
    let b = [2; 8192];
    let c = [3; 4096];
    let d = [4; 4096];
    let e = [5; 4096];
    for data in [&a[..], &b, &c] {
        db.put(digest(data), data).unwrap();
    }
    let decode = |_: &[u8]| unreachable!();
    db.evict(digest(&b), decode).unwrap();
    let full =
        |result: io::Result<()>| assert_eq!(result.unwrap_err().kind(), ErrorKind::StorageFull);
    full(db.put_reusing_gap(digest(&d), &d));
    db.enable_ownership_with_actions(|_| unreachable!())
        .unwrap();
    full(db.put(digest(&d), &d));
    let oversized = [6; 8193];
    full(db.put_reusing_gap(digest(&oversized), &oversized));
    db.put_reusing_gap(digest(&d), &d).unwrap();
    full(db.put_reusing_gap(digest(&b), &b));
    db.put_reusing_gap(digest(&e), &e).unwrap();
    assert_eq!(
        std::fs::read(dir.0.join("payload.v1.seg")).unwrap(),
        [&a[..], &d, &e, &c].concat()
    );

    // Free an interior extent again, then shrink below it and append over it.
    db.evict(digest(&e), |_| unreachable!()).unwrap();
    db.enable_ownership_with_actions(|_| unreachable!())
        .unwrap();
    assert_eq!(db.evict_tail(digest(&c), 4096).unwrap(), Some(8192));
    db.put(digest(&b), &b).unwrap();
    full(db.put_reusing_gap(digest(&e), &e));
    assert_eq!(db.get(digest(&b), 8192).unwrap().unwrap(), b);
    db.audit(None).unwrap();
}

#[test]
fn failed_gap_commit_rebuilds_free_space_from_the_recovered_revision() {
    use failed_sync::{Timing, inject};

    for timing in [Timing::Before, Timing::After] {
        let dir = Dir::new();
        let open = || Store::open(&dir.0, 16384, 8, 8).unwrap();
        let track = |db: &mut Store| {
            db.enable_ownership_with_actions(|_| unreachable!())
                .unwrap()
        };
        let [a, c, d, e] = [1, 3, 4, 5].map(|id| vec![id; 4096]);
        let b = vec![2; 8192];
        let mut db = open();
        for data in [&a, &b, &c] {
            db.put(digest(data), data).unwrap();
        }
        assert_eq!(
            db.evict(digest(&b), |_| unreachable!()).unwrap(),
            Some((0, 0))
        );
        let fault = inject(&mut db, &dir.0);
        track(&mut db);
        fault.arm(1, timing);
        assert!(db.put_reusing_gap(digest(&d), &d).is_err());
        assert!(fault.fired());
        assert!(db.inventory().is_err());
        assert!(db.put_reusing_gap(digest(&e), &e).is_err());
        drop(db);

        let file = dir.0.join("payload.v1.seg");
        assert_eq!(
            std::fs::read(&file).unwrap(),
            [&a[..], &d, &b[4096..], &c].concat()
        );
        let mut db = open();
        track(&mut db);
        let published = db.contains(digest(&d), 4096).unwrap();
        if matches!(timing, Timing::After) {
            assert!(published);
        }
        let check = |db: &Store, refilled: bool| {
            assert!(db.get(digest(&b), 8192).unwrap().is_none());
            for (data, live) in [(&a, true), (&c, true), (&d, published), (&e, refilled)] {
                assert_eq!(
                    db.get(digest(data), 4096).unwrap().as_ref(),
                    live.then_some(data)
                );
            }
            let count = 2 + u64::from(published) + u64::from(refilled);
            let audit = db.audit(None).unwrap();
            assert_eq!(
                (audit.end, audit.parts, audit.indexed_bytes),
                (16384, count, 4096 * count)
            );
        };
        check(&db, false);
        db.put_reusing_gap(digest(&e), &e).unwrap();
        drop(db);
        check(&open(), true);
    }
}

#[test]
fn gap_reuse_never_touches_partially_occupied_boundary_blocks() {
    let dir = Dir::new();
    let mut db = Store::open(&dir.0, 8192, 8, 8).unwrap();
    let hole = [2; 8190];
    for data in [&b"A"[..], &hole, b"B"] {
        db.put(digest(data), data).unwrap();
    }
    db.evict(digest(&hole), |_| unreachable!()).unwrap();
    db.enable_ownership().unwrap();
    assert_eq!(
        db.put_reusing_gap(digest(b"C"), b"C").unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(
        std::fs::read(dir.0.join("payload.v1.seg")).unwrap(),
        [&b"A"[..], &hole, b"B"].concat()
    );
}

#[test]
fn partial_gap_writes_charge_exact_bytes_but_reserve_whole_blocks() {
    let dir = Dir::new();
    let path = dir.0.join("payload.v1.seg");
    let open = || Store::open(&dir.0, 24576, 8, 8).unwrap();
    let tracked = || {
        let mut db = open();
        db.enable_ownership_with_actions(|_| unreachable!())
            .unwrap();
        db
    };
    let left = [1; 4095];
    let hole = vec![7; 16386];
    let right = [2; 4095];
    let mut expected = [&left[..], &hole, &right].concat();
    let mut db = open();
    for data in [&left[..], &hole, &right] {
        db.put(digest(data), data).unwrap();
    }
    db.evict(digest(&hole), |_| unreachable!()).unwrap();
    drop(db);

    // Free bytes [4095, 20481) include only four complete blocks.
    let first = [3; 4097];
    let second = [4; 17];
    let last = [5; 4096];
    let mut db = tracked();
    for (start, data) in [(4096, &first[..]), (12288, &second[..])] {
        db.put_reusing_gap(digest(data), data).unwrap();
        expected[start..start + data.len()].copy_from_slice(data);
        assert_eq!(std::fs::read(&path).unwrap(), expected);
    }
    let check = |db: &Store, bytes| {
        let summary = *db.inventory().unwrap().summary();
        assert_eq!(summary.committed_end, 24576);
        assert_eq!(summary.indexed_bytes, Some(bytes));
        assert_eq!(db.audit(None).unwrap().indexed_bytes, bytes);
        assert!(db.get(digest(&hole), 16386).unwrap().is_none());
        for data in [&left[..], &right, &first, &second] {
            assert_eq!(
                db.get(digest(data), data.len() as u64).unwrap().unwrap(),
                data
            );
        }
    };
    check(&db, 12304);
    drop(db);

    let mut db = tracked();
    check(&db, 12304);
    let too_big = [6; 4097];
    assert_eq!(
        db.put_reusing_gap(digest(&too_big), &too_big)
            .unwrap_err()
            .kind(),
        ErrorKind::StorageFull
    );
    db.put_reusing_gap(digest(&last), &last).unwrap();
    expected[16384..20480].copy_from_slice(&last);
    drop(db);

    // Even after rebuilding the cursor, no partial block can host a new byte.
    let mut db = tracked();
    assert_eq!(
        db.put_reusing_gap(digest(b"x"), b"x").unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    check(&db, 16400);
    assert_eq!(db.get(digest(&last), 4096).unwrap().unwrap(), last);
    assert_eq!(std::fs::read(path).unwrap(), expected);
}

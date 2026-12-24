use super::*;
use failed_sync::{Timing, inject};

const BLOCK: u64 = 256 << 10;

fn decode(data: &[u8]) -> io::Result<Vec<(Key, u64)>> {
    Ok(vec![(data.try_into().unwrap(), BLOCK)])
}

#[test]
fn failed_publication_after_reclamation_never_revives_the_victim() {
    for tail in [false, true] {
        for timing in [Timing::Before, Timing::After] {
            recover_publication(tail, timing);
        }
    }
}

fn recover_publication(tail: bool, timing: Timing) {
    let dir = Dir::new();
    let path = dir.0.join("payload.v1.seg");
    let open = || Store::open(&dir.0, 4 * BLOCK + 32, 8, 8).unwrap();
    let block = |byte: u8| vec![byte; BLOCK as usize];
    let prefix = block(1);
    let survivor = block(8);
    // All three manifests reference the pinned prefix and two private chunks.
    let object = |byte: u8| [prefix.clone(), block(byte), block(byte + 1)].concat();
    let victim = object(2);
    let incoming = object(4);
    let reuse = object(6);
    let old = digest(&victim);
    let new = digest(&incoming);
    let action = digest(b"action");
    let mut db = open();
    db.put(digest(&prefix), &prefix).unwrap();
    let order = if tail {
        [&survivor, &victim]
    } else {
        [&victim, &survivor]
    };
    for data in order {
        db.put(digest(data), data).unwrap();
    }
    db.put_action(action, 6, &digest(&prefix)).unwrap();
    let fault = inject(&mut db, &dir.0);
    db.enable_ownership_with_actions(decode).unwrap();

    // The first two index syncs commit the eviction. Fail publication only
    // after both replacement chunks have been written into the freed space.
    fault.arm(3, timing);
    assert!(db.put_with_reclamation(new, &incoming, [old]).is_err());
    assert!(fault.fired());
    assert!(db.owners.is_none());
    assert!(db.indexed_bytes.is_none());
    assert!(db.get_action(action, 6).is_err());
    assert!(db.inventory().is_err());
    assert!(db.trim().is_err());
    assert!(
        db.put_with_reclamation(digest(&reuse), &reuse, [new])
            .is_err()
    );
    drop(db);

    let physical = |data: &[u8]| {
        let private = &data[BLOCK as usize..];
        if tail {
            [&prefix[..], &survivor, private].concat()
        } else {
            [&prefix[..], private, &survivor].concat()
        }
    };
    assert!(std::fs::read(&path).unwrap() == physical(&incoming));

    let check = |db: &Store, active: Option<Key>| {
        for data in [&prefix, &survivor] {
            assert!(db.get(digest(data), BLOCK).unwrap().as_ref() == Some(data));
        }
        for data in [&victim, &incoming, &reuse] {
            let key = digest(data);
            let present = active == Some(key);
            assert!(db.get(key, 3 * BLOCK).unwrap().as_ref() == present.then_some(data));
            assert_eq!(db.ownership(key).unwrap().is_some(), present);
        }
        assert_eq!(db.get_action(action, 6).unwrap().unwrap(), digest(&prefix));
        let owner = db.ownership(digest(&prefix)).unwrap().unwrap();
        assert_eq!(owner.dependent_actions, Some(1));
        let replacement = u64::from(active.is_some());
        assert_eq!(owner.exclusive_bytes, (1 - replacement) * BLOCK);
        let audit = db.audit(None).unwrap();
        assert_eq!((audit.actions, audit.action_bytes), (1, 32));
        assert_eq!(audit.parts, 2 + 3 * replacement);
        assert_eq!(audit.indexed_bytes, (2 + 2 * replacement) * BLOCK);
        assert_eq!(
            audit.end,
            if tail { audit.indexed_bytes } else { 4 * BLOCK }
        );
    };

    let mut db = open();
    db.enable_ownership_with_actions(decode).unwrap();
    let published = db.contains(new, 3 * BLOCK).unwrap();
    if matches!(timing, Timing::After) {
        assert!(published, "lost publication acknowledgement");
    }
    check(&db, published.then_some(new));
    assert_eq!(
        db.trim().unwrap(),
        if tail && !published { 2 * BLOCK } else { 0 }
    );
    // Reuse the same range whether recovery found free space or a complete
    // replacement that must first be evicted.
    let next = digest(&reuse);
    let placement = db.put_with_reclamation(next, &reuse, [new]).unwrap();
    let expected = match (published, tail) {
        (false, _) => Placement::Stored,
        (true, true) => Placement::Tail(new),
        (true, false) => Placement::Gap(new),
    };
    assert_eq!(placement, expected);
    check(&db, Some(next));
    drop(db);

    let mut db = open();
    db.enable_ownership_with_actions(decode).unwrap();
    check(&db, Some(next));
    assert!(std::fs::read(path).unwrap() == physical(&reuse));
}

#[test]
fn interrupted_join_never_publishes_a_partial_replacement() {
    for nth in 1..=3 {
        for timing in [Timing::Before, Timing::After] {
            let dir = Dir::new();
            let open = || Store::open(&dir.0, 4 * BLOCK + 32, 8, 8).unwrap();
            let [left, hole, victim, right, x, y] =
                [1, 2, 3, 4, 5, 6].map(|b| vec![b; BLOCK as usize]);
            let incoming = [&x[..], &y].concat();
            let key = digest(&incoming);
            let old = digest(&victim);
            let action = digest(b"action");
            let mut db = open();
            for bytes in [&left, &hole, &victim, &right] {
                db.put(digest(bytes), bytes).unwrap();
            }
            db.put_action(action, 6, &digest(&right)).unwrap();
            db.enable_ownership_with_actions(decode).unwrap();
            assert_eq!(db.evict_for_gap(digest(&hole), BLOCK).unwrap(), Some(BLOCK));
            drop(db);
            let mut db = open();
            let fault = inject(&mut db, &dir.0);
            db.enable_ownership_with_actions(decode).unwrap();
            fault.arm(nth, timing);
            assert!(db.put_with_coalescing(key, &incoming, [old]).is_err());
            assert!(fault.fired());
            assert!(db.get(old, BLOCK).is_err());
            assert!(db.owners.is_none());
            drop(db);
            let middle = if nth < 3 {
                [&hole[..], &victim].concat()
            } else {
                incoming.clone()
            };
            assert!(
                std::fs::read(dir.0.join("payload.v1.seg")).unwrap()
                    == [&left[..], &middle, &right].concat()
            );
            let mut db = open();
            db.enable_ownership_with_actions(decode).unwrap();
            let retained = db.contains(old, BLOCK).unwrap();
            let published = db.contains(key, 2 * BLOCK).unwrap();
            assert!(!(retained && published));
            if nth < 3 {
                assert!(!published);
            } else {
                assert!(!retained);
            }
            if retained {
                assert!(db.get(old, BLOCK).unwrap().unwrap() == victim);
            }
            let expected = if retained {
                Placement::Gap(old)
            } else {
                Placement::Stored
            };
            assert_eq!(
                db.put_with_coalescing(key, &incoming, [old]).unwrap(),
                expected
            );
            assert!(db.get(key, 2 * BLOCK).unwrap().unwrap() == incoming);
            assert!(db.get(old, BLOCK).unwrap().is_none());
            for bytes in [&left, &right] {
                assert!(db.get(digest(bytes), BLOCK).unwrap().as_ref() == Some(bytes));
            }
            assert_eq!(db.get_action(action, 6).unwrap().unwrap(), digest(&right));
            assert_eq!(db.audit(None).unwrap().indexed_bytes, 4 * BLOCK);
        }
    }
}

#[test]
fn failed_clock_refill_requires_reopening_and_reseeding() {
    for timing in [Timing::Before, Timing::After] {
        let dir = Dir::new();
        let open = || Store::open(&dir.0, BLOCK, 1, 1).unwrap();
        let mut db = open();
        let first = vec![7; BLOCK as usize];
        let next = vec![8; BLOCK as usize];
        db.put(digest(&first), &first).unwrap();
        let fault = inject(&mut db, &dir.0);
        let mut cache = db
            .into_retaining(decode, RetentionPolicy::SecondChance)
            .unwrap();
        fault.arm(3, timing);
        assert!(cache.put(digest(&next), &next).is_err());
        assert!(fault.fired());
        assert!(cache.put(digest(&first), &first).is_err());
        drop(cache);
        let mut cache = open()
            .into_retaining(decode, RetentionPolicy::SecondChance)
            .unwrap();
        assert!(cache.get(digest(&first), BLOCK).unwrap().is_none());
        let recovered = cache.get(digest(&next), BLOCK).unwrap();
        if let Some(bytes) = recovered {
            assert!(bytes == next);
            let replaced = cache.put(digest(&first), &first).unwrap();
            assert_eq!(replaced.placement, Placement::Tail(digest(&next)));
            assert_eq!(replaced.rotations, 1);
        } else {
            // An unpublished suffix is deliberately unavailable until trimmed.
            assert_eq!(
                cache.put(digest(&first), &first).unwrap().placement,
                Placement::Full
            );
        }
    }
}

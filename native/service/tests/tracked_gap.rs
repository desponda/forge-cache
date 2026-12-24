#![cfg(target_os = "linux")]

use forge_service::store::Store;
use sha2::{Digest, Sha256};
use std::{fs, io::ErrorKind};

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

fn key(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn present(db: &Store, expected: &[u8]) {
    let bytes = db
        .get(key(expected), expected.len() as u64)
        .unwrap()
        .unwrap();
    assert!(bytes == expected);
}

#[test]
fn gap_requires_tracking_and_respects_action_replacement_and_existing_space() {
    let dir = cas_dir::Dir::new();
    let open = || Store::open(&dir.0, 3 * 4096 + 32, 4, 4).unwrap();
    let [a, b, c, d] = [1, 2, 3, 4].map(|id| vec![id; 4096]);
    let action = key(b"action");
    let track = |db: &mut Store| {
        db.enable_ownership_with_actions(|digest| Ok(vec![(digest.try_into().unwrap(), 4096)]))
            .unwrap();
    };
    let mut db = open();
    for data in [&a, &b, &c] {
        db.put(key(data), data).unwrap();
    }
    db.put_action(action, 6, &key(&a)).unwrap();
    for partial in [false, true] {
        if partial {
            db.enable_ownership().unwrap();
        }
        assert_eq!(
            db.evict_for_gap(key(&b), 1).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
    }
    track(&mut db);
    for min in [0, (4 << 20) + 1] {
        assert_eq!(
            db.evict_for_gap(key(&b), min).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    assert_eq!(db.evict_for_gap(key(&b), 4 << 20).unwrap(), None);
    assert_eq!(db.evict_for_gap(key(&d), 1).unwrap(), None);
    assert_eq!(db.evict_for_gap(key(&a), 1).unwrap(), None);
    present(&db, &a);
    assert_eq!(db.get_action(action, 6).unwrap().unwrap(), key(&a));

    db.put_action(action, 6, &key(&c)).unwrap();
    assert_eq!(db.evict_for_gap(key(&a), 1).unwrap(), Some(4096));
    // No second victim when the existing cursor already fits the request.
    assert_eq!(db.evict_for_gap(key(&b), 4096).unwrap(), None);
    drop(db);

    let mut db = open();
    track(&mut db);
    assert!(db.get(key(&a), 4096).unwrap().is_none());
    assert_eq!(db.evict_for_gap(key(&b), 4096).unwrap(), None);
    db.put_reusing_gap(key(&d), &d).unwrap();
    for data in [&b, &c, &d] {
        present(&db, data);
    }
    assert_eq!(db.get_action(action, 6).unwrap().unwrap(), key(&c));
    assert_eq!(
        db.ownership(key(&c)).unwrap().unwrap().dependent_actions,
        Some(1)
    );
    db.audit(None).unwrap();
}

#[test]
fn only_whole_blocks_inside_the_victim_can_be_reused() {
    for len in [8190, 12286] {
        let dir = cas_dir::Dir::new();
        let path = dir.0.join("payload.v1.seg");
        let mut db = Store::open(&dir.0, len + 2, 3, 3).unwrap();
        db.enable_ownership_with_actions(|_| unreachable!())
            .unwrap();
        let victim = vec![7; len as usize];
        let parts = [&b"L"[..], &victim, b"R"];
        for data in parts {
            db.put(key(data), data).unwrap();
        }
        let mut expected = parts.concat();
        assert_eq!(db.evict_for_gap(key(&victim), 4097).unwrap(), None);
        present(&db, &victim);
        // The first and last physical blocks each contain one live neighbor.
        let result = db.evict_for_gap(key(&victim), 1).unwrap();
        assert_eq!(fs::read(&path).unwrap(), expected);
        if len == 8190 {
            assert_eq!(result, None);
            present(&db, &victim);
        } else {
            assert_eq!(result, Some(4096));
            let fresh = [4; 4096];
            db.put_reusing_gap(key(&fresh), &fresh).unwrap();
            expected[4096..8192].copy_from_slice(&fresh);
            assert_eq!(fs::read(&path).unwrap(), expected);
            present(&db, &fresh);
        }
        present(&db, b"L");
        present(&db, b"R");
        db.audit(None).unwrap();
    }
}

#[test]
fn repeated_references_and_shared_chunks_do_not_inflate_the_largest_span() {
    const N: usize = 256 << 10;
    let dir = cas_dir::Dir::new();
    let open = || Store::open(&dir.0, (5 * N) as u64, 4, 10).unwrap();
    let [a, b, c, d, tail, x, y] = [7, 8, 9, 10, 11, 12, 13].map(|i| vec![i; N]);
    let victim = [&a[..], &a, &b, &b, &c, &d, &d].concat();
    let mut db = open();
    db.enable_ownership_with_actions(|_| unreachable!())
        .unwrap();
    db.put(key(&victim), &victim).unwrap();
    db.put(key(&b), &b).unwrap();
    // Physical order A B C D. A is interior, but removing D would shorten the tail.
    assert_eq!(db.evict_for_gap(key(&victim), 1).unwrap(), None);
    present(&db, &victim);
    db.put(key(&tail), &tail).unwrap();

    // B survives, so A cannot be combined with C and D. Repeated D counts once.
    let span = (2 * N) as u64;
    assert_eq!(db.evict_for_gap(key(&victim), span + 1).unwrap(), None);
    assert_eq!(db.evict_for_gap(key(&victim), 1).unwrap(), Some(span));
    let owner = db.ownership(key(&b)).unwrap().unwrap();
    assert_eq!(
        (owner.exclusive_chunks, owner.exclusive_bytes),
        (1, N as u64)
    );
    assert_eq!(db.inventory().unwrap().summary().indexed_bytes, Some(span));
    let replacement = [&x[..], &y].concat();
    db.put_reusing_gap(key(&replacement), &replacement).unwrap();
    drop(db);

    let db = open();
    assert!(db.get(key(&victim), victim.len() as u64).unwrap().is_none());
    for data in [&b, &tail, &replacement] {
        present(&db, data);
    }
    let audit = db.audit(None).unwrap();
    assert_eq!((audit.parts, audit.end), (4, (5 * N) as u64));
    let segment = fs::read(dir.0.join("payload.v1.seg")).unwrap();
    assert!(segment == [&a[..], &b, &replacement, &tail].concat());
}

#[test]
fn repeated_interior_replacement_preserves_the_trailing_object() {
    let dir = cas_dir::Dir::new();
    let open = || Store::open(&dir.0, 8192, 2, 2).unwrap();
    let bytes = |id: u8| vec![id; 4096];
    let id_key = |id| key(&bytes(id));
    let mut db = open();
    db.enable_ownership_with_actions(|_| unreachable!())
        .unwrap();
    for id in [1, 0] {
        db.put(id_key(id), &bytes(id)).unwrap();
    }
    for id in 1..=16 {
        assert_eq!(db.evict_for_gap(id_key(id), 4096).unwrap(), Some(4096));
        assert_eq!(db.get(id_key(id), 4096).unwrap(), None);
        db.put_reusing_gap(id_key(id + 1), &bytes(id + 1)).unwrap();
        assert!(db.get(id_key(id + 1), 4096).unwrap().unwrap() == bytes(id + 1));
        assert!(db.get(id_key(0), 4096).unwrap().unwrap() == bytes(0));
        assert_eq!(
            db.ownership(id_key(0)).unwrap().unwrap().exclusive_bytes,
            4096
        );
    }
    drop(db);
    let db = open();
    let audit = db.audit(None).unwrap();
    assert_eq!((audit.parts, audit.end), (2, 8192));
    for id in 0..=17 {
        assert!(db.get(id_key(id), 4096).unwrap() == matches!(id, 0 | 17).then(|| bytes(id)));
    }
}

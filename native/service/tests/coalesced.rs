#![cfg(target_os = "linux")]

use forge_service::store::{Placement, Store};
use sha2::{Digest, Sha256};
use std::fs;

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

fn key(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

fn check(db: &Store, data: &[u8], present: bool) {
    let result = db.get(key(data), data.len() as u64).unwrap();
    assert!(result.as_deref() == present.then_some(data));
}

#[test]
fn join_on_either_side_preserves_neighbors_and_advances_the_cursor() {
    let [left, right, last] = [1, 2, 3].map(|id| vec![id; 4096]);
    let [hole, victim] = [4, 5].map(|id| vec![id; 8192]);
    let fresh = vec![6; 12288];
    for pair in [[&hole, &victim], [&victim, &hole]] {
        let dir = cas_dir::Dir::new();
        let open = || Store::open(&dir.0, 24576, 4, 4).unwrap();
        let mut db = open();
        db.enable_ownership_with_actions(|_| unreachable!())
            .unwrap();
        for data in [&left, pair[0], pair[1], &right] {
            db.put(key(data), data).unwrap();
        }
        assert_eq!(db.evict_for_gap(key(&hole), 8192).unwrap(), Some(8192));
        // The original policy cannot satisfy this request. Even the joined
        // policy must leave the victim intact if the request is one byte over.
        let candidates = [key(&victim)];
        assert_eq!(
            db.put_with_reclamation(key(&fresh), &fresh, candidates)
                .unwrap(),
            Placement::Full
        );
        let over = vec![9; 16385];
        assert_eq!(
            db.put_with_coalescing(key(&over), &over, candidates)
                .unwrap(),
            Placement::Full
        );
        check(&db, &victim, true);
        assert_eq!(
            db.put_with_coalescing(key(&fresh), &fresh, candidates)
                .unwrap(),
            Placement::Gap(key(&victim))
        );
        db.put_reusing_gap(key(&last), &last).unwrap();
        drop(db);

        let db = open();
        for data in [&left, &fresh, &last, &right] {
            check(&db, data, true);
        }
        for data in [&hole, &victim, &over] {
            check(&db, data, false);
        }
        let segment = fs::read(dir.0.join("payload.v1.seg")).unwrap();
        assert!(segment == [&left[..], &fresh, &last, &right].concat());
        assert_eq!(db.audit(None).unwrap().parts, 4);
    }
}

const CHUNK: usize = 256 << 10;

#[test]
fn a_shared_chunk_blocks_the_join_even_when_total_space_would_fit() {
    let dir = cas_dir::Dir::new();
    let open = || Store::open(&dir.0, (4 * CHUNK) as u64, 5, 8).unwrap();
    let [hole, shared, private, tail, x, y] = [7, 8, 9, 10, 11, 12].map(|id| vec![id; CHUNK]);
    let victim = [&shared[..], &private].concat();
    let fresh = [&x[..], &y].concat();
    let mut db = open();
    db.enable_ownership_with_actions(|_| unreachable!())
        .unwrap();
    for data in [&hole, &victim, &shared, &tail] {
        db.put(key(data), data).unwrap();
    }
    // Physical order is hole, shared, private, tail. Only private would be freed.
    assert_eq!(db.evict_for_gap(key(&hole), 1).unwrap(), Some(CHUNK as u64));
    assert_eq!(
        db.put_with_coalescing(key(&fresh), &fresh, [key(&victim)])
            .unwrap(),
        Placement::Full
    );
    db.put_reusing_gap(key(&x), &x).unwrap();
    drop(db);
    let db = open();
    for data in [&x, &shared, &victim, &tail] {
        check(&db, data, true);
    }
    check(&db, &fresh, false);
    let segment = fs::read(dir.0.join("payload.v1.seg")).unwrap();
    assert!(segment == [&x[..], &shared, &private, &tail].concat());
    assert_eq!(db.audit(None).unwrap().parts, 5);
}

#[test]
fn remembered_gap_can_connect_two_exclusive_runs_of_the_same_victim() {
    let dir = cas_dir::Dir::new();
    let open = || Store::open(&dir.0, (4 * CHUNK) as u64, 5, 8).unwrap();
    let [a, hole, b, tail, x, y, z] = [7, 8, 9, 10, 11, 12, 13].map(|id| vec![id; CHUNK]);
    let victim = [&a[..], &b].concat();
    let fresh = [&x[..], &y, &z].concat();
    let mut db = open();
    for data in [&a, &hole, &victim, &tail] {
        db.put(key(data), data).unwrap();
    }
    drop(db);
    // Remove the separate manifest for A while the victim still owns A and B.
    assert_eq!(
        open().evict(key(&a), |_| unreachable!()).unwrap(),
        Some((0, 0))
    );
    let mut db = open();
    db.enable_ownership_with_actions(|_| unreachable!())
        .unwrap();
    assert_eq!(db.evict_for_gap(key(&hole), 1).unwrap(), Some(CHUNK as u64));
    assert_eq!(
        db.put_with_coalescing(key(&fresh), &fresh, [key(&victim)])
            .unwrap(),
        Placement::Gap(key(&victim))
    );
    drop(db);
    let db = open();
    check(&db, &victim, false);
    check(&db, &fresh, true);
    check(&db, &tail, true);
    assert_eq!(db.audit(None).unwrap().parts, 4);
}

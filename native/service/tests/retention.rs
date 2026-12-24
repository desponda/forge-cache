#![cfg(target_os = "linux")]

use forge_service::store::{
    Placement::{self, Full, Gap, Stored, Tail},
    RetainingStore,
    RetentionPolicy::{self, Fifo, SecondChance},
    Store,
};
use sha2::{Digest, Sha256};

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

fn key(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

fn block(id: u8) -> Vec<u8> {
    vec![id; 4096]
}

fn retaining(dir: &cas_dir::Dir, count: u64, policy: RetentionPolicy) -> RetainingStore {
    Store::open(&dir.0, count * 4096, 16, 16)
        .unwrap()
        .into_retaining(|_| unreachable!(), policy)
        .unwrap()
}

fn put(db: &mut RetainingStore, bytes: &[u8], expected: Placement, attempts: u64, rotations: u64) {
    let result = db.put(key(bytes), bytes).unwrap();
    assert_eq!(
        (result.placement, result.attempts, result.rotations),
        (expected, attempts, rotations)
    );
}

#[test]
fn concurrent_hits_earn_at_most_one_second_chance() {
    let [a, b, c, d] = [1, 2, 3, 4].map(block);
    for (policy, victim, rotations) in [(Fifo, Gap(key(&a)), 0), (SecondChance, Tail(key(&b)), 1)] {
        let dir = cas_dir::Dir::new();
        let mut db = retaining(&dir, 2, policy);
        put(&mut db, &a, Stored, 0, 0);
        put(&mut db, &b, Stored, 0, 0);
        let barrier = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    barrier.wait();
                    for _ in 0..8 {
                        assert_eq!(db.get(key(&a), 4096).unwrap().as_ref(), Some(&a));
                    }
                });
            }
        });
        put(&mut db, &c, victim, 1, rotations);
        let next = if rotations == 0 {
            Tail(key(&b))
        } else {
            Gap(key(&a))
        };
        put(&mut db, &d, next, 1, 0);
        for bytes in [&c, &d] {
            assert_eq!(db.get(key(bytes), 4096).unwrap().as_ref(), Some(bytes));
        }
        db.store().audit(None).unwrap();
    }
}

#[test]
fn misses_presence_duplicates_and_empty_objects_do_not_change_the_queue() {
    let dir = cas_dir::Dir::new();
    let mut db = retaining(&dir, 2, SecondChance);
    let [a, b, c, d] = [1, 2, 3, 4].map(block);
    put(&mut db, &[], Stored, 0, 0);
    assert!(db.get(key(&[]), 0).unwrap().unwrap().is_empty());
    put(&mut db, &a, Stored, 0, 0);
    put(&mut db, &a, Stored, 0, 0);
    put(&mut db, &b, Stored, 0, 0);
    assert!(db.store().contains(key(&a), 4096).unwrap());
    assert!(db.get(key(&a), 4095).unwrap().is_none());
    assert!(db.get(key(&c), 4096).unwrap().is_none());
    put(&mut db, &c, Gap(key(&a)), 1, 0);
    put(&mut db, &d, Tail(key(&b)), 1, 0);
    assert!(db.get(key(&a), 4096).unwrap().is_none());
    assert!(db.get(key(&b), 4096).unwrap().is_none());
}

#[test]
fn eight_pops_include_hot_rotations_and_a_retry_can_use_the_cleared_bit() {
    for n in [7, 8] {
        let dir = cas_dir::Dir::new();
        let mut db = retaining(&dir, n, SecondChance);
        for i in 0..n {
            let data = block(i as u8);
            put(&mut db, &data, Stored, 0, 0);
            assert_eq!(db.get(key(&data), 4096).unwrap(), Some(data));
        }
        let incoming = block(9);
        if n == 8 {
            put(&mut db, &incoming, Full, 0, 8);
            assert!(!db.store().contains(key(&incoming), 4096).unwrap());
        }
        put(
            &mut db,
            &incoming,
            Gap(key(&block(0))),
            1,
            if n == 7 { 7 } else { 0 },
        );
        assert_eq!(db.store().audit(None).unwrap().parts, n);
    }
}

#[test]
fn protected_candidates_return_cold_and_a_fifth_candidate_waits_for_retry() {
    for n in [1u8, 5] {
        let dir = cas_dir::Dir::new();
        let protected = n.min(4);
        let limit = u64::from(n) * 4096 + u64::from(protected) * 32;
        let mut db = Store::open(&dir.0, limit, 16, 16)
            .unwrap()
            .into_retaining(
                |data| Ok(vec![(data.try_into().unwrap(), 4096)]),
                SecondChance,
            )
            .unwrap();
        for i in 0..n {
            let data = block(i);
            put(&mut db, &data, Stored, 0, 0);
            if i < protected {
                db.put_action(key(&[i]), 1, &key(&data)).unwrap();
            }
        }
        let incoming = block(9);
        if n == 1 {
            assert_eq!(db.get(key(&block(0)), 4096).unwrap(), Some(block(0)));
            put(&mut db, &incoming, Full, 1, 1);
            put(&mut db, &incoming, Full, 1, 0);
        } else {
            put(&mut db, &incoming, Full, 4, 0);
            put(&mut db, &incoming, Tail(key(&block(4))), 1, 0);
        }
        for i in 0..protected {
            let data = block(i);
            assert_eq!(
                db.store().get_action(key(&[i]), 1).unwrap().unwrap(),
                key(&data)
            );
            assert_eq!(db.get(key(&data), 4096).unwrap(), Some(data));
        }
    }
}

#[test]
fn reopen_starts_cold_in_digest_order() {
    let dir = cas_dir::Dir::new();
    let mut blobs = [1, 2, 3].map(block);
    blobs.sort_by_key(|data| key(data));
    let mut db = retaining(&dir, 3, SecondChance);
    for data in blobs.iter().rev() {
        put(&mut db, data, Stored, 0, 0);
    }
    let first = key(&blobs[0]);
    assert_eq!(db.get(first, 4096).unwrap().as_ref(), Some(&blobs[0]));
    drop(db);
    let mut db = retaining(&dir, 3, SecondChance);
    put(&mut db, &block(4), Tail(first), 1, 0);
    put(&mut db, &block(5), Gap(key(&blobs[1])), 1, 0);
    db.store().audit(None).unwrap();
}

#[test]
fn retention_joins_an_adjacent_cursor_for_the_next_replacement() {
    let dir = cas_dir::Dir::new();
    let mut db = retaining(&dir, 4, Fifo);
    let a = vec![1; 8192];
    let [b, c, d] = [2, 3, 4].map(block);
    let e = vec![5; 8192];
    for data in [&a, &b, &c] {
        put(&mut db, data, Stored, 0, 0);
    }
    put(&mut db, &d, Gap(key(&a)), 1, 0);
    put(&mut db, &e, Gap(key(&b)), 1, 0);
    let segment = std::fs::read(dir.0.join("payload.v1.seg")).unwrap();
    assert!(segment == [&d[..], &e, &c].concat());
    db.store().audit(None).unwrap();
}

#[test]
fn sustained_churn_keeps_a_hot_reader_and_a_cold_action_output() {
    use std::sync::{RwLock, mpsc::sync_channel};
    let dir = cas_dir::Dir::new();
    let open = || Store::open(&dir.0, 8 * 4096 + 32, 9, 9).unwrap();
    let mut db = open()
        .into_retaining(
            |data| Ok(vec![(data.try_into().unwrap(), 4096)]),
            SecondChance,
        )
        .unwrap();
    for id in 0..8 {
        put(&mut db, &block(id), Stored, 0, 0);
    }
    let action = key(b"pinned");
    let output = key(&block(0));
    db.put_action(action, 6, &output).unwrap();
    let db = RwLock::new(db);
    // Each reader verifies the hot blob and newest insertion before the next
    // replacement. The acknowledgement bounds progress without timing sleeps.
    std::thread::scope(|scope| {
        let readers = [0, 1].map(|_| {
            let (send, receive) = sync_channel::<u8>(0);
            let (done, wait) = sync_channel(0);
            let db = &db;
            scope.spawn(move || {
                for id in receive {
                    let db = db.read().unwrap();
                    for i in [1, id] {
                        let bytes = block(i);
                        assert!(db.get(key(&bytes), 4096).unwrap().as_ref() == Some(&bytes));
                    }
                    done.send(()).unwrap();
                }
            });
            (send, wait)
        });
        for id in 8..72 {
            for (send, _) in &readers {
                send.send(id - 1).unwrap();
            }
            for (_, wait) in &readers {
                wait.recv().unwrap();
            }
            let data = block(id);
            let mut db = db.write().unwrap();
            let mut result = db.put(key(&data), &data).unwrap();
            // A full hot pass can require a second request.
            if result.placement == Full {
                assert_eq!(result.rotations + result.attempts, 8);
                result = db.put(key(&data), &data).unwrap();
            }
            let victim = match result.placement {
                Gap(k) | Tail(k) => k,
                other => panic!("unexpected {other:?}"),
            };
            assert_ne!(victim, output);
            assert_ne!(victim, key(&block(1)));
            assert!(db.store().get(victim, 4096).unwrap().is_none());
            assert_eq!(db.store().get_action(action, 6).unwrap().unwrap(), output);
        }
    });
    drop(db);
    let db = open();
    for id in [0, 1, 71] {
        let bytes = block(id);
        assert_eq!(db.get(key(&bytes), 4096).unwrap(), Some(bytes));
    }
    let audit = db.audit(None).unwrap();
    assert_eq!((audit.end, audit.parts, audit.actions), (8 * 4096, 8, 1));
}

#[test]
fn failed_victim_read_fences_mutations_even_before_commit() {
    use std::{fs::OpenOptions, os::unix::fs::FileExt};
    let dir = cas_dir::Dir::new();
    let open = || {
        Store::open(&dir.0, 8192, 16, 16)
            .unwrap()
            .into_retaining(|_| Ok(vec![]), SecondChance)
            .unwrap()
    };
    let mut db = open();
    let [a, b, c] = [1, 2, 3].map(block);
    put(&mut db, &a, Stored, 0, 0);
    put(&mut db, &b, Stored, 0, 0);
    let segment = OpenOptions::new()
        .write(true)
        .open(dir.0.join("payload.v1.seg"))
        .unwrap();
    segment.write_all_at(&[0], 0).unwrap();
    assert!(db.put(key(&c), &c).is_err());
    // Restore the fixture. The index is still valid, but the offered key
    // has left the queue and the wrapper must refuse every mutation.
    segment.write_all_at(&a, 0).unwrap();
    assert!(db.store().get(key(&a), 4096).unwrap().unwrap() == a);
    assert!(db.put(key(&c), &c).is_err());
    assert!(db.put_action(key(b"action"), 6, &[]).is_err());
    assert!(db.store().get_action(key(b"action"), 6).unwrap().is_none());
    drop(db);
    let mut db = open();
    db.put_action(key(b"action"), 6, &[]).unwrap();
    assert!(matches!(
        db.put(key(&c), &c).unwrap().placement,
        Gap(_) | Tail(_)
    ));
}

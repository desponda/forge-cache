#![cfg(target_os = "linux")]

use forge_service::store::{Placement, RetainingStore, RetentionPolicy, Store};
use sha2::{Digest, Sha256};
use std::{fs::OpenOptions, io::ErrorKind, os::unix::fs::FileExt};

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

fn key(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

fn item(data: &[u8]) -> ([u8; 32], &[u8]) {
    (key(data), data)
}

fn block(id: u8) -> Vec<u8> {
    vec![id; 4096]
}

fn retaining(dir: &cas_dir::Dir, blocks: u64) -> RetainingStore {
    Store::open(&dir.0, blocks * 4096, 16, 16)
        .unwrap()
        .into_retaining(|_| unreachable!(), RetentionPolicy::SecondChance)
        .unwrap()
}

#[test]
fn successful_batch_entries_survive_pressure_and_enter_the_queue_once() {
    let dir = cas_dir::Dir::new();
    let mut db = retaining(&dir, 2);
    let [a, b, c, d] = [1, 2, 3, 4].map(block);
    let result = db
        .put_batch(&[item(&[]), item(&a), item(&a), item(&b), item(&c)])
        .unwrap();
    assert!(result[..4].iter().all(Result::is_ok));
    assert_eq!(
        result[4].as_ref().unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert!(!db.requires_reopen());
    for data in [&a, &b] {
        assert_eq!(db.get(key(data), 4096).unwrap().as_ref(), Some(data));
    }
    // Both visited bits must rotate exactly once, with no empty or duplicate candidate.
    let next = db.put(key(&c), &c).unwrap();
    assert_eq!(
        (next.placement, next.rotations),
        (Placement::Gap(key(&a)), 2)
    );
    assert_eq!(
        db.put(key(&d), &d).unwrap().placement,
        Placement::Tail(key(&b))
    );
    db.store().audit(None).unwrap();
}

#[test]
fn one_retry_protects_later_duplicates_and_preserves_item_errors() {
    let dir = cas_dir::Dir::new();
    let mut db = retaining(&dir, 2);
    let [a, b, c, d] = [1, 2, 3, 4].map(block);
    for data in [&a, &b] {
        db.put(key(data), data).unwrap();
    }
    let result = db
        .put_batch(&[(key(&d), &a), item(&c), item(&a), item(&a), item(&d)])
        .unwrap();
    assert_eq!(
        result[0].as_ref().unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert!(result[1..4].iter().all(Result::is_ok));
    assert_eq!(
        result[4].as_ref().unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    drop(db);
    let db = retaining(&dir, 2);
    for (data, present) in [(&a, true), (&b, false), (&c, true), (&d, false)] {
        assert_eq!(
            db.get(key(data), 4096).unwrap().as_ref(),
            present.then_some(data)
        );
    }
}

#[test]
fn an_unplaceable_first_miss_does_not_trigger_a_second_retry() {
    let dir = cas_dir::Dir::new();
    let mut db = retaining(&dir, 1);
    let [a, b] = [1, 2].map(block);
    db.put(key(&a), &a).unwrap();
    let result = db.put_batch(&[item(&[3; 8192]), item(&b)]).unwrap();
    for status in result {
        assert_eq!(status.unwrap_err().kind(), ErrorKind::StorageFull);
    }
    assert_eq!(db.get(key(&a), 4096).unwrap(), Some(a));
    assert!(db.get(key(&b), 4096).unwrap().is_none());
}

#[test]
fn protected_skips_and_hot_rotations_share_eight_inspections() {
    for protected in [6, 7] {
        let dir = cas_dir::Dir::new();
        let mut db = retaining(&dir, protected + 2);
        let data: Vec<_> = (0..protected + 2).map(|i| block(i as u8)).collect();
        for bytes in &data {
            db.put(key(bytes), bytes).unwrap();
        }
        assert_eq!(
            db.get(key(&data[0]), 4096).unwrap().as_ref(),
            Some(&data[0])
        );
        let incoming = block(12);
        let mut items: Vec<_> = data[1..=protected as usize]
            .iter()
            .map(|d| item(d))
            .collect();
        items.push(item(&incoming));
        let result = db.put_batch(&items).unwrap();
        assert!(result[..protected as usize].iter().all(Result::is_ok));
        let last = result.last().unwrap();
        let victim = key(data.last().unwrap());
        if protected == 7 {
            assert_eq!(last.as_ref().unwrap_err().kind(), ErrorKind::StorageFull);
            // Entry nine was left untouched at the front.
            assert_eq!(
                db.put(key(&incoming), &incoming).unwrap().placement,
                Placement::Tail(victim)
            );
        } else {
            last.as_ref().unwrap();
        }
        assert!(db.get(victim, 4096).unwrap().is_none());
        assert_eq!(db.get(key(&incoming), 4096).unwrap(), Some(incoming));
        for bytes in &data[..data.len() - 1] {
            assert_eq!(db.get(key(bytes), 4096).unwrap().as_ref(), Some(bytes));
        }
    }
}

#[test]
fn corrupt_victim_aborts_batch_retry_and_fences_future_mutations() {
    let dir = cas_dir::Dir::new();
    let mut db = retaining(&dir, 1);
    let [a, b] = [1, 2].map(block);
    db.put(key(&a), &a).unwrap();
    let file = OpenOptions::new()
        .write(true)
        .open(dir.0.join("payload.v1.seg"))
        .unwrap();
    file.write_all_at(&[0], 0).unwrap();
    // Failure during the first pass must not start victim selection.
    assert_eq!(
        db.put_batch(&[item(&b), item(&a)]).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert!(!db.requires_reopen());
    assert_eq!(
        db.put_batch(&[item(&b)]).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert!(db.requires_reopen());
    assert!(db.put_batch(&[item(&b)]).is_err());
    assert!(db.put(key(&b), &b).is_err());
    assert!(db.put_action(key(b"x"), 1, &[]).is_err());
    assert!(db.store().contains(key(&a), 4096).unwrap());
    assert!(!db.store().contains(key(&b), 4096).unwrap());
}

#[test]
fn retention_counters_classify_final_results_and_exclude_incomplete_calls() {
    let dir = cas_dir::Dir::new();
    let mut db = retaining(&dir, 2);
    let monitor = db.monitor();
    let [a, b, c, d] = [1, 2, 3, 4].map(block);
    let result = db
        .put_batch(&[item(&a), item(&b), item(&c), (key(&d), &a)])
        .unwrap();
    assert!(result[..2].iter().all(Result::is_ok));
    let counts = monitor.snapshot();
    assert_eq!((counts.stored, counts.full, counts.invalid), (2, 1, 1));
    assert_eq!(counts.inspections, 0);
    assert!(db.get(key(&a), 4096).unwrap().is_some());
    let result = db.put_batch(&[item(&c), item(&d)]).unwrap();
    assert!(result[0].is_ok() && result[1].is_err());
    let counts = monitor.snapshot();
    assert_eq!(
        (counts.stored, counts.tail, counts.gap, counts.full),
        (2, 1, 0, 2)
    );
    assert_eq!(
        (counts.inspections, counts.rotations, counts.candidates),
        (2, 1, 1)
    );
    assert_eq!(
        db.put(key(&d), &d).unwrap().placement,
        Placement::Gap(key(&a))
    );
    let counts = monitor.snapshot();
    assert_eq!(
        (counts.gap, counts.candidates, counts.inspections),
        (1, 2, 3)
    );
    assert!(db.put_batch(&vec![item(&[]); 4097]).is_err());
    assert_eq!(monitor.snapshot(), counts);
    drop(db);
    let db = retaining(&dir, 2);
    assert_eq!(db.monitor().snapshot(), Default::default());
}

use super::super::debt::REPAIRS;
use super::*;
use failed_sync::{Timing, inject};

fn entry(id: u32) -> (Key, u64) {
    let mut key = [0; 32];
    key[..4].copy_from_slice(&id.to_be_bytes());
    (key, 1)
}

#[test]
fn queue_is_ordered_durable_and_idempotent() {
    let dir = Dir::new();
    let open = || Store::open(&dir.0, 1024, 4, 8).unwrap();
    let mut db = open();
    assert!(db.pending_repairs(None).unwrap().is_empty());
    let batch: Vec<_> = (0..18).rev().map(entry).chain([entry(8)]).collect();
    db.queue_repairs(&batch).unwrap();
    drop(db);
    let mut db = open();
    assert_eq!(
        db.pending_repairs(None).unwrap(),
        (0..16).map(entry).collect::<Vec<_>>()
    );
    assert!(db.complete_repair(entry(15).0, 2).is_err());
    assert!(db.queue_repairs(&[entry(18), (entry(15).0, 2)]).is_err());
    assert!(db.repair_pending(entry(15).0, 1).unwrap());
    assert!(!db.repair_pending(entry(15).0, 2).unwrap());
    db.complete_repair(entry(15).0, 1).unwrap();
    assert!(!db.repair_pending(entry(15).0, 1).unwrap());
    drop(db);
    let mut db = open();
    assert_eq!(
        db.pending_repairs(Some(entry(15).0)).unwrap(),
        [entry(16), entry(17)]
    );
    assert!(db.pending_repairs(Some(entry(17).0)).unwrap().is_empty());
    let fault = inject(&mut db, &dir.0);
    fault.arm(1, Timing::Before);
    db.queue_repairs(&[entry(0), entry(1)]).unwrap();
    db.complete_repair(entry(15).0, 1).unwrap();
    assert!(!fault.fired());
}

#[test]
fn full_queue_only_charges_distinct_digests_and_rejects_atomic_overflow() {
    let dir = Dir::new();
    let mut db = Store::open(&dir.0, 1024, 4, 8).unwrap();
    for start in (0..65535).step_by(4096) {
        let batch: Vec<_> = (start..(start + 4096).min(65535)).map(entry).collect();
        db.queue_repairs(&batch).unwrap();
    }
    let err = db.queue_repairs(&[entry(65535), entry(65536)]).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::StorageFull);
    assert!(db.pending_repairs(Some(entry(65534).0)).unwrap().is_empty());
    db.queue_repairs(&[entry(65535), entry(65535)]).unwrap();
    db.queue_repairs(&[entry(2)]).unwrap();
    assert!(db.queue_repairs(&[entry(65536)]).is_err());
    db.complete_repair(entry(1).0, 1).unwrap();
    db.queue_repairs(&[entry(65536)]).unwrap();
    assert_eq!(
        db.pending_repairs(Some(entry(65534).0)).unwrap(),
        [entry(65535), entry(65536)]
    );
}

#[test]
fn reject_bad_batches_and_corrupt_rows() {
    let dir = Dir::new();
    let open = || Store::open(&dir.0, 1024, 4, 8);
    let mut db = open().unwrap();
    assert!(db.queue_repairs(&vec![entry(1); 4097]).is_err());
    for invalid in [0, OBJECT_LIMIT as u64 + 1, u64::MAX] {
        assert!(
            db.queue_repairs(&[entry(2), (entry(1).0, invalid)])
                .is_err()
        );
    }
    assert!(db.pending_repairs(None).unwrap().is_empty());
    db.queue_repairs(&[(digest(b""), 0), entry(1)]).unwrap();
    assert_eq!(db.audit(None).unwrap().parts, 0);
    let tx = db.db.begin_write().unwrap();
    tx.open_table(REPAIRS)
        .unwrap()
        .insert(&entry(1).0, (1, &[0; 32]))
        .unwrap();
    tx.commit().unwrap();
    assert!(db.queue_repairs(&[entry(1)]).is_err());
    assert!(db.complete_repair(entry(1).0, 1).is_err());
    assert_eq!(
        db.pending_repairs(None).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert!(db.audit(None).is_err());
    drop(db);
    assert!(matches!(open(), Err(e) if e.kind()==ErrorKind::InvalidData));
}

#[test]
fn uncertain_repair_updates_fence_until_reopen() {
    for timing in [Timing::Before, Timing::After] {
        for removing in [false, true] {
            let dir = Dir::new();
            let open = || Store::open(&dir.0, 1024, 4, 8).unwrap();
            let mut db = open();
            db.queue_repairs(&[entry(1), entry(2)]).unwrap();
            let fault = inject(&mut db, &dir.0);
            let reader = db.repair_reader().unwrap();
            fault.arm(1, timing);
            let result = if removing {
                db.complete_repair(entry(1).0, 1)
            } else {
                db.queue_repairs(&[entry(3), entry(4)])
            };
            assert!(result.is_err() && fault.fired());
            assert!(db.confirm_repair_reader(&reader).is_err());
            assert!(db.repair_reader().is_err());
            assert!(db.pending_repairs(None).is_err());
            assert!(db.queue_repairs(&[entry(4)]).is_err());
            assert!(db.complete_repair(entry(2).0, 1).is_err());
            drop(reader);
            drop(db);
            let mut db = open();
            let recovered = db.pending_repairs(None).unwrap();
            let after = if removing {
                vec![entry(2)]
            } else {
                (1..=4).map(entry).collect()
            };
            assert!(recovered == [entry(1), entry(2)] || recovered == after);
            if removing {
                db.complete_repair(entry(1).0, 1).unwrap();
            } else {
                db.queue_repairs(&[entry(3), entry(4)]).unwrap();
            }
            assert_eq!(db.pending_repairs(None).unwrap(), after);
        }
    }
}

use super::super::debt::REPAIRS;
use super::*;
use failed_sync::{Timing, inject};
use std::{
    sync::{RwLock, TryLockError, mpsc},
    thread,
    time::{Duration, Instant},
};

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

#[test]
fn failed_repair_insert_with_pinned_snapshot() {
    let wait = Duration::from_secs(5);
    let initial = [(entry(1).0, 7), (entry(2).0, 11)];
    let batch = [(entry(3).0, 13), (entry(4).0, 17)];
    let complete = [initial, batch].concat();
    let action = digest(b"action");
    let acknowledged = b"acknowledged result";
    for timing in [Timing::Before, Timing::After] {
        let dir = Dir::new();
        let open = || Store::open(&dir.0, 1024, 4, 8).unwrap();
        let mut db = open();
        db.put_action(action, 6, b"old result").unwrap();
        db.queue_repairs(&initial).unwrap();
        let fault = inject(&mut db, &dir.0);
        let reader = db.repair_reader().unwrap();
        let snapshot = reader.snapshot().unwrap();
        db.confirm_repair_reader(&reader).unwrap();
        let store = RwLock::new(db);
        let (scanning, entered) = mpsc::channel();
        let (resume, paused) = mpsc::channel();
        let (attempting, attempted) = mpsc::channel();
        thread::scope(|scope| {
            let scan = scope.spawn(move || {
                snapshot.counts(2, Instant::now() + 2 * wait, |key| {
                    if *key == initial[0].0 {
                        scanning.send(()).unwrap();
                        paused.recv_timeout(wait).unwrap();
                    }
                    usize::from(key[3] & 1)
                })
            });
            entered.recv_timeout(wait).unwrap();
            // The diagnostic keeps its read transaction without holding the
            // store lock. One action commits while the scan is paused.
            let mut writer = store.try_write().unwrap();
            writer.put_action(action, 6, acknowledged).unwrap();
            let pending_action = scope.spawn(|| {
                assert!(matches!(store.try_write(), Err(TryLockError::WouldBlock)));
                attempting.send(()).unwrap();
                store
                    .write()
                    .unwrap()
                    .put_action(action, 6, b"later result")
            });
            attempted.recv_timeout(wait).unwrap();
            fault.arm(1, timing);
            assert!(writer.queue_repairs(&batch).is_err());
            assert!(fault.fired(), "{timing:?}");
            assert!(writer.confirm_repair_reader(&reader).is_err());
            drop(writer);
            let refused = pending_action.join().unwrap().unwrap_err();
            assert!(refused.to_string().contains("uncertain index commit"));
            resume.send(()).unwrap();
            assert_eq!(
                scan.join().unwrap().unwrap(),
                [
                    RepairCount {
                        entries: 1,
                        logical_bytes: 11
                    },
                    RepairCount {
                        entries: 1,
                        logical_bytes: 7
                    },
                ]
            );
        });
        drop(reader);
        drop(store);

        let mut db = open();
        let recovered = db.pending_repairs(None).unwrap();
        assert!(
            recovered == initial || recovered == complete,
            "{timing:?}: {recovered:?}"
        );
        assert_eq!(db.get_action(action, 6).unwrap().unwrap(), acknowledged);
        let audit = db.audit(None).unwrap();
        assert_eq!(
            (audit.actions, audit.action_bytes),
            (1, acknowledged.len() as u64)
        );
        db.queue_repairs(&batch).unwrap();
        assert_eq!(db.pending_repairs(None).unwrap(), complete);
        db.put_action(action, 6, b"later result").unwrap();
        drop(db);
        let db = open();
        assert_eq!(db.pending_repairs(None).unwrap(), complete);
        assert_eq!(db.get_action(action, 6).unwrap().unwrap(), b"later result");
    }
}

#[test]
fn completion_batches_are_exact_idempotent_and_durable() {
    let dir = Dir::new();
    let open = || Store::open(&dir.0, 1024, 4, 8).unwrap();
    let mut db = open();
    let a = entry(31);
    let b = entry(32);
    db.queue_repairs(&[a, b]).unwrap();

    db.complete_repairs(&[]).unwrap();
    db.complete_repairs(&[entry(33)]).unwrap();
    db.complete_repairs(&[a, a]).unwrap();
    assert!(!db.repair_pending(a.0, a.1).unwrap());
    assert!(db.repair_pending(b.0, b.1).unwrap());

    db.complete_repairs(&[b]).unwrap();
    db.complete_repairs(&[b]).unwrap();
    drop(db);
    let db = open();
    assert!(db.pending_repairs(None).unwrap().is_empty());
}

#[test]
fn completion_batch_conflicts_fail_without_removing_any_obligation() {
    let dir = Dir::new();
    let mut db = Store::open(&dir.0, 1024, 4, 8).unwrap();
    let a = entry(41);
    let b = entry(42);
    db.queue_repairs(&[a, b]).unwrap();

    assert!(db.complete_repairs(&[(a.0, a.1), (a.0, a.1 + 1)]).is_err());
    assert_eq!(db.pending_repairs(None).unwrap(), [a, b]);

    assert!(db.complete_repairs(&[a, (b.0, b.1 + 1)]).is_err());
    assert_eq!(db.pending_repairs(None).unwrap(), [a, b]);

    db.complete_repairs(&[a, b]).unwrap();
    assert!(db.pending_repairs(None).unwrap().is_empty());
}

#[test]
fn completion_batch_limit_is_sixteen_and_oversize_is_atomic() {
    let dir = Dir::new();
    let mut db = Store::open(&dir.0, 1024, 4, 8).unwrap();
    let sixteen: Vec<_> = (50..66).map(entry).collect();
    db.queue_repairs(&sixteen).unwrap();
    db.complete_repairs(&sixteen).unwrap();
    assert!(db.pending_repairs(None).unwrap().is_empty());

    let seventeen: Vec<_> = (70..87).map(entry).collect();
    db.queue_repairs(&seventeen).unwrap();
    assert!(db.complete_repairs(&seventeen).is_err());
    assert_eq!(db.pending_repairs(None).unwrap(), seventeen[..16].to_vec());
    assert_eq!(
        db.pending_repairs(Some(seventeen[15].0)).unwrap(),
        [seventeen[16]]
    );
}

#[test]
fn interrupted_completion_batch_recovers_as_one_revision() {
    let removed = [entry(91), entry(92)];
    let retained = entry(93);
    for timing in [Timing::Before, Timing::After] {
        let dir = Dir::new();
        let open = || Store::open(&dir.0, 1024, 4, 8).unwrap();
        let mut db = open();
        db.queue_repairs(&[removed[0], removed[1], retained])
            .unwrap();
        let fault = inject(&mut db, &dir.0);
        fault.arm(1, timing);
        assert!(db.complete_repairs(&removed).is_err());
        assert!(fault.fired(), "{timing:?}");
        assert!(db.pending_repairs(None).is_err());
        assert!(db.complete_repairs(&[retained]).is_err());
        drop(db);

        let mut db = open();
        let recovered = db.pending_repairs(None).unwrap();
        assert!(recovered == [removed[0], removed[1], retained] || recovered == [retained]);
        db.complete_repairs(&removed).unwrap();
        db.complete_repairs(&[retained]).unwrap();
        assert!(db.pending_repairs(None).unwrap().is_empty());
        drop(db);
        assert!(open().pending_repairs(None).unwrap().is_empty());
    }
}

#[test]
fn verified_page_reduces_index_writes_and_sync_requests() {
    fn measured(per_commit: usize) -> (u64, u64) {
        let dir = Dir::new();
        let open = || Store::open(&dir.0, 1024, 4, 8).unwrap();
        let mut db = open();
        let rows: Vec<_> = (1..=256).map(entry).collect();
        db.queue_repairs(&rows).unwrap();
        let io = inject(&mut db, &dir.0);
        let (bytes, syncs) = io.io_counts();
        for chunk in rows.chunks(per_commit) {
            db.complete_repairs(chunk).unwrap();
        }
        let (end_bytes, end_syncs) = io.io_counts();
        drop(db);
        assert!(open().pending_repairs(None).unwrap().is_empty());
        (end_bytes - bytes, end_syncs - syncs)
    }
    let single = measured(1);
    let page = measured(16);
    eprintln!("repair completion (redb bytes, sync calls): single={single:?} page={page:?}");
    assert!(page.0 > 0 && page.0 < single.0);
    assert!(page.1 > 0 && page.1 < single.1);
}

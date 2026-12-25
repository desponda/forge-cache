use super::*;
use crate::store::{
    cas_dir::Dir,
    failed_sync::{Timing, inject},
};
use std::{
    sync::{RwLock, TryLockError, mpsc},
    thread,
    time::Duration,
};

const TICKET: (Key, u64) = ([1; 32], LARGE_OBJECT_LIMIT as u64);
const WAIT: Duration = Duration::from_secs(5);

fn authority(dir: &Dir, existing: bool) -> Store {
    Store::open_large_authority(&dir.0, 1024, 4, 8, existing).unwrap()
}

#[test]
fn repair_freeze_wins_against_a_waiting_insert_and_drop_allows_retry() {
    let dir = Dir::new();
    let mut db = authority(&dir, false);
    let io = inject(&mut db, &dir.0);
    let store = RwLock::new(db);
    let (waiting, entered) = mpsc::channel();
    let before = io.io_counts();
    let freeze = thread::scope(|scope| {
        let reader = store.read().unwrap();
        let writer = scope.spawn(|| {
            assert!(matches!(store.try_write(), Err(TryLockError::WouldBlock)));
            waiting.send(()).unwrap();
            store.write().unwrap().queue_repairs(&[TICKET])
        });
        entered.recv_timeout(WAIT).unwrap();
        let freeze = reader.freeze_empty_repairs().unwrap();
        assert_eq!(
            reader.freeze_empty_repairs().unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        drop(reader);
        assert_eq!(
            writer.join().unwrap().unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        freeze
    });
    assert_eq!(io.io_counts(), before);
    let mut store = store.into_inner().unwrap();
    assert!(!store.repair_pending(TICKET.0, TICKET.1).unwrap());
    store.put_action([2; 32], 1, b"bridge result").unwrap();
    drop(freeze);
    store.queue_repairs(&[TICKET]).unwrap();
    drop(store);
    let recovered = authority(&dir, true);
    assert_eq!(recovered.pending_repairs(None).unwrap(), [TICKET]);
}

#[test]
fn repair_freeze_observes_a_commit_that_won_the_store_lock() {
    let dir = Dir::new();
    let store = RwLock::new(authority(&dir, false));
    let (waiting, entered) = mpsc::channel();
    thread::scope(|scope| {
        let mut writer = store.write().unwrap();
        let reader = scope.spawn(|| {
            assert!(matches!(store.try_read(), Err(TryLockError::WouldBlock)));
            waiting.send(()).unwrap();
            store.read().unwrap().freeze_empty_repairs()
        });
        entered.recv_timeout(WAIT).unwrap();
        writer.queue_repairs(&[TICKET]).unwrap();
        drop(writer);
        let error = reader.join().unwrap().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::WouldBlock);
        assert!(error.to_string().contains("backlog"));
    });
    let mut store = store.into_inner().unwrap();
    assert_eq!(store.pending_repairs(None).unwrap(), [TICKET]);
    store.complete_repair(TICKET.0, TICKET.1).unwrap();
    // The check that failed on committed debt did not leave a reservation.
    let _freeze = store.freeze_empty_repairs().unwrap();
}

#[test]
fn repair_freeze_refuses_a_damaged_row_and_releases_its_reservation() {
    let dir = Dir::new();
    let mut store = authority(&dir, false);
    let tx = store.db.begin_write().unwrap();
    tx.open_table(REPAIRS)
        .unwrap()
        .insert(&TICKET.0, (TICKET.1, &[0; 32]))
        .unwrap();
    tx.commit().unwrap();
    assert_eq!(
        store.freeze_empty_repairs().unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    // An unrelated insert can still run; neither operation erased the bad row.
    store.queue_repairs(&[([2; 32], 5)]).unwrap();
    assert!(store.repair_pending([2; 32], 5).unwrap());
    assert!(store.repair_pending(TICKET.0, TICKET.1).is_err());
}

#[test]
fn repair_freeze_refuses_uncertain_commits_until_reopen() {
    for timing in [Timing::Before, Timing::After] {
        let dir = Dir::new();
        let mut store = authority(&dir, false);
        let fault = inject(&mut store, &dir.0);
        fault.arm(1, timing);
        assert!(store.queue_repairs(&[TICKET]).is_err());
        assert!(fault.fired());
        for _ in 0..2 {
            let error = store.freeze_empty_repairs().unwrap_err();
            assert!(error.to_string().contains("uncertain index commit"));
        }
        drop(store);
        let store = authority(&dir, true);
        if store.repair_pending(TICKET.0, TICKET.1).unwrap() {
            assert_eq!(
                store.freeze_empty_repairs().unwrap_err().kind(),
                ErrorKind::WouldBlock
            );
        } else {
            let _freeze = store.freeze_empty_repairs().unwrap();
        }
    }
}

#[test]
fn repair_freeze_excludes_standard_stores_and_dedicated_owners() {
    let standard = Dir::new();
    let owner = Dir::new();
    let standard = Store::open(&standard.0, 1024, 4, 8).unwrap();
    let owner = Store::open_large(&owner.0, 1024, 4, 8, false).unwrap();
    for mut store in [standard, owner] {
        assert_eq!(
            store.freeze_empty_repairs().unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        store.queue_repairs(&[([2; 32], 5)]).unwrap();
    }
}

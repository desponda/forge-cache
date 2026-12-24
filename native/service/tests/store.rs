#![cfg(target_os = "linux")]

use forge_service::store::Store;
use sha2::{Digest, Sha256};
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;
use cas_dir::Dir;

impl Dir {
    fn open(&self) -> Store {
        Store::open(&self.0, 1 << 20, 8, 16).unwrap()
    }
}

fn sha(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

fn verify(db: &Store, data: &[u8]) {
    let key = sha(data);
    let size = data.len() as u64;
    assert!(db.contains(key, size).unwrap());
    assert_eq!(db.get(key, size).unwrap().unwrap(), data);
}

#[test]
fn exclusive_owner_implicit_empty_and_mismatches() {
    let dir = Dir::new();
    let mut db = dir.open();
    assert!(Store::open(&dir.0, 1 << 20, 8, 16).is_err());
    verify(&db, b"");
    let key = sha(b"abc");
    assert!(db.put(key, b"xyz").is_err());
    assert!(!db.contains(key, 3).unwrap());
    assert!(db.get(key, 3).unwrap().is_none());
    db.put(key, b"abc").unwrap();
    assert!(!db.contains(key, 2).unwrap());
    assert!(db.get(key, 2).unwrap().is_none());
    assert!(db.put(key, b"xyz").is_err());
    verify(&db, b"abc");
    drop(db);
    let reopened = dir.open();
    verify(&reopened, b"abc");
    verify(&reopened, b"");
}

#[test]
fn shared_and_repeated_parts_are_charged_once_but_references_count_separately() {
    let dir = Dir::new();
    let block = vec![7; 262_144];
    let twice = [block.as_slice(), &block].concat();
    // CDC v1 cuts this constant run at 256 KiB. Neither duplicate admission
    // nor the implicit empty digest should consume another metadata slot.
    let open = || Store::open(&dir.0, 262_144, 2, 3).unwrap();
    let mut db = open();
    for bytes in [b"".as_slice(), &block, &block, &twice] {
        db.put(sha(bytes), bytes).unwrap();
    }
    drop(db);
    let db = open();
    verify(&db, &block);
    verify(&db, &twice);
    assert_eq!(
        fs::metadata(dir.0.join("payload.v1.seg")).unwrap().len(),
        262_144
    );
}

#[test]
fn each_quota_rejects_without_losing_an_acknowledged_object() {
    for (bytes, objects, parts) in [(3, 2, 2), (64, 1, 2), (64, 2, 1)] {
        let dir = Dir::new();
        let open = || Store::open(&dir.0, bytes, objects, parts).unwrap();
        let mut db = open();
        db.put(sha(b"abc"), b"abc").unwrap();
        assert_eq!(
            db.put(sha(b"x"), b"x").unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        drop(db);
        let db = open();
        verify(&db, b"abc");
        assert!(!db.contains(sha(b"x"), 1).unwrap());
        assert_eq!(fs::metadata(dir.0.join("payload.v1.seg")).unwrap().len(), 3);
    }
}

#[test]
fn repeated_references_must_fit_before_admission() {
    let dir = Dir::new();
    let mut db = Store::open(&dir.0, 1 << 20, 2, 1).unwrap();
    let repeated = vec![7; 524_288];
    assert_eq!(
        db.put(sha(&repeated), &repeated).unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert!(!db.contains(sha(&repeated), 524_288).unwrap());
    db.put(sha(b"ok"), b"ok").unwrap();
    verify(&db, b"ok");
}

#[test]
fn damaged_payload_is_never_a_successful_read() {
    let dir = Dir::new();
    let mut db = dir.open();
    db.put(sha(b"abc"), b"abc").unwrap();
    let mut file = OpenOptions::new()
        .write(true)
        .open(dir.0.join("payload.v1.seg"))
        .unwrap();
    file.write_all(b"z").unwrap();
    assert!(db.get(sha(b"abc"), 3).is_err());
    drop(db);
    file.set_len(2).unwrap();
    drop(file);
    assert!(Store::open(&dir.0, 1 << 20, 8, 16).is_err());
}

// Only this test thread. Parallel fixtures cannot change its syscall count.
fn write_calls() -> Option<u64> {
    fs::read_to_string("/proc/thread-self/io")
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("syscw:")?.trim().parse().ok())
}

#[test]
fn hot_reads_preserve_payload_and_issue_no_synchronous_writes() {
    let dir = Dir::new();
    let mut db = dir.open();
    let data = vec![42; 65536];
    db.put(sha(&data), &data).unwrap();
    let file = dir.0.join("payload.v1.seg");
    let modified = fs::metadata(&file).unwrap().modified().unwrap();
    let before = write_calls();
    for _ in 0..32 {
        verify(&db, &data);
    }
    assert_eq!(write_calls(), before);
    assert_eq!(fs::metadata(&file).unwrap().modified().unwrap(), modified);
    assert_eq!(fs::read(file).unwrap(), data);
}

#[test]
fn unindexed_tail_stays_invisible_and_charged_on_restart() {
    let dir = Dir::new();
    let open = || Store::open(&dir.0, 8, 8, 8).unwrap();
    let mut db = open();
    db.put(sha(b"abc"), b"abc").unwrap();
    drop(db);
    let path = dir.0.join("payload.v1.seg");
    OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"tail")
        .unwrap();
    let mut db = open();
    assert!(db.get(sha(b"tail"), 4).unwrap().is_none());
    assert_eq!(
        db.put(sha(b"xx"), b"xx").unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    db.put(sha(b"z"), b"z").unwrap();
    assert_eq!(fs::read(path).unwrap(), b"abctailz");
    verify(&db, b"abc");
}

#[test]
fn action_overwrite_charges_only_live_bytes_and_preserves_cas() {
    let dir = Dir::new();
    let key = sha(b"action");
    let open = || Store::open(&dir.0, 8, 2, 2).unwrap();
    let mut db = open();
    db.put(sha(b"cas"), b"cas").unwrap();
    assert_eq!(db.get_action(key, 6).unwrap(), None);
    db.put_action(key, 6, b"first").unwrap();
    assert_eq!(db.get_action(key, 7).unwrap(), None);
    assert_eq!(
        db.put_action(key, 7, b"").unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(
        db.put_action(key, 6, b"longer").unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(db.get_action(key, 6).unwrap().unwrap(), b"first");
    db.put_action(key, 6, b"next").unwrap();
    drop(db);
    for (bytes, objects, parts) in [(6, 2, 2), (8, 1, 2), (8, 2, 1)] {
        assert!(Store::open(&dir.0, bytes, objects, parts).is_err());
    }
    let db = open();
    assert_eq!(db.get_action(key, 6).unwrap().unwrap(), b"next");
    verify(&db, b"cas");
}

#[test]
fn inline_actions_share_every_quota_with_later_cas_puts() {
    for (bytes, objects, parts) in [(4, 2, 2), (32, 1, 2), (32, 2, 1)] {
        let dir = Dir::new();
        let mut db = Store::open(&dir.0, bytes, objects, parts).unwrap();
        let key = sha(b"x");
        db.put_action(key, 1, b"1234").unwrap();
        assert_eq!(
            db.put(sha(b"x"), b"x").unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        assert_eq!(
            db.put_action(key, 1, &vec![0; 1_048_577])
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(db.get_action(key, 1).unwrap().unwrap(), b"1234");
        assert_eq!(fs::metadata(dir.0.join("payload.v1.seg")).unwrap().len(), 0);
    }
}

#[test]
fn action_integrity_binds_the_complete_key() {
    let dir = Dir::new();
    let mut db = dir.open();
    let key = sha(b"action");
    db.put_action(key, 6, b"first").unwrap();
    db.put_action(key, 7, b"next").unwrap();
    let before = write_calls();
    assert_eq!(db.get_action(key, 7).unwrap().unwrap(), b"next");
    assert_eq!(write_calls(), before);
    drop(db);
    let index = redb::Database::open(dir.0.join("index.v1.redb")).unwrap();
    let tx = index.begin_write().unwrap();
    {
        use redb::{ReadableTable, TableDefinition};
        type Key = [u8; 32];
        let schema: TableDefinition<(&Key, u64), (&Key, &[u8])> = TableDefinition::new("actions");
        let mut actions = tx.open_table(schema).unwrap();
        let hash = *actions.get((&key, 6)).unwrap().unwrap().value().0;
        actions
            .insert((&key, 7), (&hash, b"first".as_slice()))
            .unwrap();
    }
    tx.commit().unwrap();
    drop(index);
    let db = dir.open();
    assert!(db.get_action(key, 7).is_err());
    assert_eq!(db.get_action(key, 6).unwrap().unwrap(), b"first");
}

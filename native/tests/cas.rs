#![cfg(target_os = "linux")]

use forge_storage::cas::Cas;
use sha2::{Digest, Sha256};
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::PathBuf;
#[path = "support/cas_dir.rs"]
mod cas_dir;
use cas_dir::Dir;
impl Dir {
    fn payload(&self) -> PathBuf {
        self.0.join("payload.seg")
    }
    fn len(&self) -> u64 {
        fs::metadata(self.payload()).unwrap().len()
    }
}
fn sha(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

fn full(db: &mut Cas, data: &[u8]) {
    assert_eq!(
        db.put(sha(data), data).unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(db.get(sha(data)).unwrap(), None);
}

#[test]
fn ordered_repeats_and_shared_payload_survive_restart() {
    let dir = Dir::new();
    // CDC v1 cuts this run at exactly 256 KiB.
    let block = vec![7; 262_144];
    let blob = [block.as_slice(), &block, b"tail"].concat();
    let open = || Cas::open(&dir.0, 1 << 20, 2, 4).unwrap();
    let mut db = open();
    assert!(db.put(sha(b"wrong"), &blob).is_err());
    assert!(db.get(sha(b"wrong")).unwrap().is_none());
    assert_eq!(dir.len(), 0);
    db.put(sha(&block), &block).unwrap();
    db.put(sha(&blob), &blob).unwrap();
    db.put(sha(&blob), &blob).unwrap();
    assert_eq!(dir.len(), 262_148);
    drop(db);
    let db = open();
    assert_eq!(db.get(sha(&blob)).unwrap(), Some(blob));
    assert_eq!(db.get(sha(&block)).unwrap(), Some(block));
    assert_eq!(dir.len(), 262_148);
}

#[test]
fn metadata_limits_count_empty_objects_and_repeated_references() {
    let dir = Dir::new();
    let mut db = Cas::open(&dir.0, 1 << 20, 2, 1).unwrap();
    full(&mut db, &vec![7; 524_288]);
    assert_eq!(dir.len(), 0);
    db.put(sha(b"x"), b"x").unwrap();
    full(&mut db, b"y");
    db.put(sha(b""), b"").unwrap();
    assert_eq!(db.get(sha(b"")).unwrap(), Some(vec![]));
    drop(db);
    let mut db = Cas::open(&dir.0, 1 << 20, 2, 10).unwrap();
    full(&mut db, b"y");
    assert_eq!(db.get(sha(b"x")).unwrap(), Some(b"x".to_vec()));
    assert_eq!(dir.len(), 1);
}

#[test]
fn oversized_object_fails_before_admission() {
    let dir = Dir::new();
    let mut db = Cas::open(&dir.0, 32 << 20, 2, 4096).unwrap();
    let data = vec![7; (16 << 20) + 1];
    assert!(db.put(sha(&data), &data).is_err());
    assert_eq!(dir.len(), 0);
    assert!(db.get(sha(&data)).unwrap().is_none());
}

#[test]
fn orphan_tail_consumes_capacity_without_publishing_a_key() {
    let dir = Dir::new();
    let open = || Cas::open(&dir.0, 8, 8, 8).unwrap();
    let mut db = open();
    db.put(sha(b"abc"), b"abc").unwrap();
    drop(db);
    fs::OpenOptions::new()
        .append(true)
        .open(dir.payload())
        .unwrap()
        .write_all(b"tail")
        .unwrap();
    let mut db = open();
    assert!(db.get(sha(b"tail")).unwrap().is_none());
    full(&mut db, b"xy");
    db.put(sha(b"z"), b"z").unwrap();
    assert_eq!(fs::read(dir.payload()).unwrap(), b"abctailz");
    assert_eq!(db.get(sha(b"abc")).unwrap(), Some(b"abc".to_vec()));
}

#[test]
fn damaged_payload_fails_closed() {
    for truncate in [false, true] {
        let dir = Dir::new();
        let open = || Cas::open(&dir.0, 64, 4, 4);
        let mut db = open().unwrap();
        let key = sha(b"abc");
        db.put(key, b"abc").unwrap();
        drop(db);
        let mut file = OpenOptions::new().write(true).open(dir.payload()).unwrap();
        if truncate {
            file.set_len(2).unwrap();
        } else {
            file.write_all(b"z").unwrap();
        }
        drop(file);
        if let Ok(db) = open() {
            assert!(
                db.get(key).is_err(),
                "expected integrity failure, truncate={truncate}"
            );
        }
    }
}

#[test]
fn missing_parent_cannot_reattach_stale_parts() {
    let dir = Dir::new();
    let open = || Cas::open(&dir.0, 128, 4, 4);
    let mut db = open().unwrap();
    let digest = sha(b"verified");
    db.put(digest, b"verified").unwrap();
    drop(db);
    let raw = rusqlite::Connection::open(dir.0.join("index.db")).unwrap();
    raw.execute_batch("PRAGMA foreign_keys=OFF; DELETE FROM objects; UPDATE parts SET seq=10;")
        .unwrap();
    drop(raw);
    if let Ok(mut reopened) = open() {
        assert!(reopened.put(digest, b"verified").is_err());
    }
}

#[test]
fn failed_manifest_commit_leaves_only_charged_orphans() {
    let dir = Dir::new();
    let open = || Cas::open(&dir.0, 10, 4, 4).unwrap();
    let mut db = open();
    db.put(sha(b"ok"), b"ok").unwrap();
    drop(db);
    let raw = rusqlite::Connection::open(dir.0.join("index.db")).unwrap();
    raw.execute_batch(
        "CREATE TRIGGER fail BEFORE INSERT ON parts BEGIN SELECT RAISE(ABORT,'fault'); END;",
    )
    .unwrap();
    drop(raw);
    let mut db = open();
    assert!(db.put(sha(b"abcd"), b"abcd").is_err());
    drop(db);
    assert_eq!(dir.len(), 6);
    let mut db = open();
    assert_eq!(db.get(sha(b"ok")).unwrap().unwrap(), b"ok");
    assert!(db.get(sha(b"abcd")).unwrap().is_none());
    full(&mut db, b"12345");
}

#[test]
fn reclaim_failed_publication_preserves_shared_chunks_and_restores_capacity() {
    let dir = Dir::new();
    let block = vec![7; 262_144];
    let repeated = [block.as_slice(), &block].concat();
    let failed = [block.as_slice(), b"fail"].concat();
    let open = || Cas::open(&dir.0, 262_148, 8, 16).unwrap();
    let mut db = open();
    db.put(sha(&block), &block).unwrap();
    db.put(sha(&repeated), &repeated).unwrap();
    drop(db);
    let sql = |stmt: &str| {
        rusqlite::Connection::open(dir.0.join("index.db"))
            .unwrap()
            .execute_batch(stmt)
            .unwrap()
    };
    sql(
        "CREATE TRIGGER fail AFTER INSERT ON parts WHEN NEW.seq=1 BEGIN SELECT RAISE(ABORT,'fault'); END;",
    );
    let mut db = open();
    assert!(db.put(sha(&failed), &failed).is_err());
    drop(db);
    sql("DROP TRIGGER fail;");
    let mut db = open();
    assert_eq!(db.get(sha(&repeated)).unwrap().unwrap(), repeated);
    assert!(db.get(sha(&failed)).unwrap().is_none());
    full(&mut db, b"next");
    assert_eq!(dir.len(), 262_148);
    assert_eq!(db.reclaim_tail().unwrap(), 4);
    assert_eq!(dir.len(), 262_144);
    assert_eq!(db.reclaim_tail().unwrap(), 0);
    db.put(sha(b"next"), b"next").unwrap();
    drop(db);
    let mut db = open();
    assert_eq!(db.reclaim_tail().unwrap(), 0);
    for bytes in [block.as_slice(), &repeated, b"next"] {
        assert_eq!(db.get(sha(bytes)).unwrap().unwrap(), bytes);
    }
}

fn append_unpublished(dir: &Dir) {
    OpenOptions::new()
        .append(true)
        .open(dir.payload())
        .unwrap()
        .write_all(b"garbage")
        .unwrap();
}

#[test]
fn reclaim_empty_manifest_and_later_suffix_preserves_interior_gap() {
    let dir = Dir::new();
    let open = || Cas::open(&dir.0, 32, 4, 4).unwrap();
    let mut db = open();
    db.put(sha(b""), b"").unwrap();
    drop(db);
    append_unpublished(&dir);
    let mut db = open();
    assert_eq!(db.get(sha(b"")).unwrap(), Some(vec![]));
    assert_eq!(dir.len(), 7);
    assert_eq!(db.reclaim_tail().unwrap(), 7);
    assert_eq!(dir.len(), 0);
    drop(db);
    append_unpublished(&dir);
    let mut db = open();
    db.put(sha(b"ok"), b"ok").unwrap();
    drop(db);
    append_unpublished(&dir);
    let mut db = open();
    assert_eq!(db.reclaim_tail().unwrap(), 7);
    assert_eq!(fs::read(dir.payload()).unwrap(), b"garbageok");
    assert_eq!(db.get(sha(b"ok")).unwrap().unwrap(), b"ok");
    assert_eq!(db.get(sha(b"")).unwrap(), Some(vec![]));
}

#[test]
fn reclaim_verifies_all_committed_bytes_and_manifests_before_trimming() {
    for damage_manifest in [false, true] {
        let dir = Dir::new();
        let open = || Cas::open(&dir.0, 32, 4, 4);
        let mut db = open().unwrap();
        db.put(sha(b"abc"), b"abc").unwrap();
        db.put(sha(b"xyz"), b"xyz").unwrap();
        drop(db);
        append_unpublished(&dir);
        if damage_manifest {
            rusqlite::Connection::open(dir.0.join("index.db"))
                .unwrap()
                .execute(
                    "UPDATE parts SET chunk=CASE WHEN object=?1 THEN ?2 ELSE ?1 END",
                    [sha(b"xyz"), sha(b"abc")],
                )
                .unwrap();
        } else {
            OpenOptions::new()
                .write(true)
                .open(dir.payload())
                .unwrap()
                .write_all(b"z")
                .unwrap();
        }
        let before = fs::read(dir.payload()).unwrap();
        if let Ok(mut db) = open() {
            assert!(db.reclaim_tail().is_err());
        }
        assert_eq!(fs::read(dir.payload()).unwrap(), before);
    }
}

#[test]
fn get_distinguishes_absent_empty_and_dangling_parts() {
    let dir = Dir::new();
    let mut db = Cas::open(&dir.0, 64, 4, 8).unwrap();
    let reader = db.reader().unwrap();
    let empty = sha(b"");
    assert_eq!(reader.get(empty).unwrap(), None);
    db.put(empty, b"").unwrap();
    assert_eq!(reader.get(empty).unwrap(), Some(Vec::new()));

    // A missing chunk must not look like the null join row of a valid empty object.
    let raw = rusqlite::Connection::open(dir.0.join("index.db")).unwrap();
    raw.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
    raw.execute(
        "INSERT INTO parts VALUES(?1,0,?2)",
        [empty, sha(b"missing")],
    )
    .unwrap();
    assert!(reader.get(empty).is_err());
    assert!(db.get(empty).is_err());
    assert_eq!(reader.get(sha(b"missing")).unwrap(), None);
}

#[test]
fn get_oracle_rejects_inconsistent_single_chunk_manifests() {
    let key = sha(b"abc");
    for sql in [
        "INSERT INTO parts VALUES(?1,1,?1)",
        "INSERT INTO parts VALUES(?1,1,zeroblob(32))",
        "DELETE FROM parts WHERE object=?1",
        "UPDATE parts SET seq=1 WHERE object=?1",
        "UPDATE parts SET seq=-1 WHERE object=?1",
        "DELETE FROM chunks WHERE digest=?1",
        "UPDATE objects SET bytes=2 WHERE digest=?1",
        "UPDATE chunks SET len=4 WHERE digest=?1",
        "UPDATE parts SET chunk=(SELECT digest FROM chunks WHERE digest<>?1) WHERE object=?1",
    ] {
        let dir = Dir::new();
        let mut db = Cas::open(&dir.0, 32, 4, 8).unwrap();
        db.put(key, b"abc").unwrap();
        db.put(sha(b"xyz"), b"xyz").unwrap();
        assert_eq!(db.get(key).unwrap().unwrap(), b"abc");
        // Inject after open so the startup audit cannot mask a faulty GET.
        let raw = rusqlite::Connection::open(dir.0.join("index.db")).unwrap();
        raw.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
        assert_eq!(raw.execute(sql, [key]).unwrap(), 1);
        drop(raw);
        assert!(db.get(key).is_err(), "accepted damage: {sql}");
        assert_eq!(db.get(sha(b"xyz")).unwrap().unwrap(), b"xyz");
    }
}

#[test]
fn get_oracle_repeated_parts_are_not_a_single_chunk_hit() {
    let dir = Dir::new();
    let mut db = Cas::open(&dir.0, 1 << 20, 4, 8).unwrap();
    let repeated = vec![7; 524_288];
    let block = &repeated[..262_144];
    db.put(sha(block), block).unwrap();
    db.put(sha(&repeated), &repeated).unwrap();
    assert_eq!(dir.len(), 262_144);
    assert_eq!(db.get(sha(&repeated)).unwrap().unwrap(), repeated);
    assert_eq!(db.get(sha(block)).unwrap().unwrap(), block);
}

#[test]
fn readers_see_commits_after_misses_and_verify_during_appends() {
    let dir = Dir::new();
    let mut db = Cas::open(&dir.0, 1 << 20, 64, 128).unwrap();
    let hot = vec![7; 524_288];
    db.put(sha(&hot), &hot).unwrap();
    let inputs: Vec<_> = (0..24_u8).map(|n| vec![n; 8192]).collect();
    let start = std::sync::Barrier::new(3);
    std::thread::scope(|scope| {
        let mut jobs = Vec::new();
        for reader in [db.reader().unwrap(), db.reader().unwrap()] {
            let (start, inputs, hot) = (&start, &inputs, &hot);
            jobs.push(scope.spawn(move || {
                start.wait();
                for bytes in inputs {
                    assert_eq!(reader.get(sha(hot)).unwrap().as_ref(), Some(hot));
                    if let Some(value) = reader.get(sha(bytes)).unwrap() {
                        assert_eq!(&value, bytes);
                    }
                }
                reader
            }));
        }
        start.wait();
        for bytes in &inputs {
            db.put(sha(bytes), bytes).unwrap();
        }
        for (i, job) in jobs.into_iter().enumerate() {
            let reader = job.join().unwrap();
            for bytes in &inputs {
                assert_eq!(reader.get(sha(bytes)).unwrap().as_ref(), Some(bytes));
            }
            let after = i.to_le_bytes();
            let key = sha(&after);
            assert_eq!(reader.get(key).unwrap(), None);
            db.put(key, &after).unwrap();
            assert_eq!(reader.get(key).unwrap().unwrap(), after);
        }
    });
}

#[test]
fn readers_exclude_reclamation_and_hold_the_writer_lock() {
    let dir = Dir::new();
    let open = || Cas::open(&dir.0, 64, 8, 8);
    let mut db = open().unwrap();
    db.put(sha(b"keep"), b"keep").unwrap();
    drop(db);
    append_unpublished(&dir);
    let mut db = open().unwrap();
    let before = dir.len();
    let first = db.reader().unwrap();
    let last = db.reader().unwrap();
    assert!(db.reclaim_tail().is_err());
    drop(first);
    assert!(db.reclaim_tail().is_err());
    assert_eq!(dir.len(), before);
    drop(db);
    assert!(open().is_err());
    assert_eq!(last.get(sha(b"keep")).unwrap().unwrap(), b"keep");
    drop(last);
    let mut db = open().unwrap();
    drop(db.reader().unwrap());
    assert_eq!(db.reclaim_tail().unwrap(), before - 4);
    assert_eq!(dir.len(), 4);
}

#[test]
fn warmed_reader_fails_closed_on_manifest_or_payload_damage() {
    for damage_manifest in [true, false] {
        let dir = Dir::new();
        let mut db = Cas::open(&dir.0, 64, 8, 8).unwrap();
        let key = sha(b"abc");
        db.put(key, b"abc").unwrap();
        db.put(sha(b"xyz"), b"xyz").unwrap();
        let reader = db.reader().unwrap();
        assert_eq!(reader.get(key).unwrap().unwrap(), b"abc");
        if damage_manifest {
            let raw = rusqlite::Connection::open(dir.0.join("index.db")).unwrap();
            assert_eq!(
                raw.execute(
                    "UPDATE parts SET chunk=? WHERE object=?",
                    [sha(b"xyz"), key]
                )
                .unwrap(),
                1
            );
        } else {
            OpenOptions::new()
                .write(true)
                .open(dir.payload())
                .unwrap()
                .write_all(b"z")
                .unwrap();
        }
        assert!(reader.get(key).is_err());
        assert_eq!(reader.get(sha(b"xyz")).unwrap().unwrap(), b"xyz");
    }
}

#[test]
fn commit_failure_does_not_charge_manifest_quota() {
    let dir = Dir::new();
    let mut db = Cas::open(&dir.0, 4, 2, 2).unwrap();
    let raw = rusqlite::Connection::open(dir.0.join("index.db")).unwrap();
    raw.execute_batch(
        "CREATE TABLE faults(id BLOB REFERENCES objects DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER inject AFTER INSERT ON objects WHEN NEW.bytes=2
         BEGIN INSERT INTO faults VALUES(X'00'); END;",
    )
    .unwrap();
    db.put(sha(b"a"), b"a").unwrap();
    assert!(db.put(sha(b"xx"), b"xx").is_err());
    assert_eq!(db.get(sha(b"xx")).unwrap(), None);
    assert_eq!(dir.len(), 3);
    db.put(sha(b"b"), b"b").unwrap();
    full(&mut db, b"");
    assert_eq!(dir.len(), 4);
}

#[test]
fn recount_after_another_connection_commits() {
    let dir = Dir::new();
    let mut db = Cas::open(&dir.0, 64, 2, 2).unwrap();
    db.put(sha(b"a"), b"a").unwrap();
    let raw = rusqlite::Connection::open(dir.0.join("index.db")).unwrap();
    raw.execute("INSERT INTO objects VALUES(?,0)", [sha(b"")])
        .unwrap();
    full(&mut db, b"b");
    assert_eq!(dir.len(), 1);
    raw.execute("DELETE FROM objects WHERE digest=?", [sha(b"")])
        .unwrap();
    db.put(sha(b"b"), b"b").unwrap();
    db.put(sha(b"b"), b"b").unwrap();
    full(&mut db, b"");
    drop(db);
    assert!(Cas::open(&dir.0, 64, 1, 2).is_err());
}

#[test]
fn evict_shared_owner_releases_warm_metadata_slots_only() {
    let dir = Dir::new();
    let block = vec![7; 262_144];
    let twice = [block.as_slice(), &block].concat();
    let mut db = Cas::open(&dir.0, 262_144, 2, 3).unwrap();
    db.put(sha(&block), &block).unwrap();
    db.put(sha(&twice), &twice).unwrap();
    let reader = db.reader().unwrap();
    assert_eq!(
        db.evict(sha(&twice)).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(reader.get(sha(&twice)).unwrap().unwrap(), twice);
    drop(reader);
    assert!(db.evict(sha(&twice)).unwrap());
    assert!(!db.evict(sha(&twice)).unwrap());
    assert_eq!(db.get(sha(&block)).unwrap().unwrap(), block);
    assert_eq!(db.reclaim_tail().unwrap(), 0);
    // Reuse exactly two part slots and one object slot without payload space.
    db.put(sha(&twice), &twice).unwrap();
    full(&mut db, b"");
    assert!(db.evict(sha(&block)).unwrap());
    assert_eq!(db.get(sha(&twice)).unwrap().unwrap(), twice);
    db.put(sha(b""), b"").unwrap();
    assert!(db.evict(sha(b"")).unwrap());
    assert!(db.evict(sha(&twice)).unwrap());
    assert_eq!(fs::read(dir.payload()).unwrap(), block);
    assert_eq!(db.reclaim_tail().unwrap(), 262_144);
}

#[test]
fn evict_then_reopen_retains_charged_gaps_until_tail_reclaim() {
    let dir = Dir::new();
    let open = || Cas::open(&dir.0, 6, 4, 4).unwrap();
    let mut db = open();
    for data in [b"aa", b"bb", b"cc"] {
        db.put(sha(data), data).unwrap();
    }
    let modified = fs::metadata(dir.payload()).unwrap().modified().unwrap();
    assert!(db.evict(sha(b"aa")).unwrap());
    assert!(db.evict(sha(b"cc")).unwrap());
    drop(db); // Stop maintenance between metadata publication and physical cleanup.
    let mut db = open();
    assert!(db.get(sha(b"aa")).unwrap().is_none());
    assert!(db.get(sha(b"cc")).unwrap().is_none());
    assert_eq!(db.get(sha(b"bb")).unwrap().unwrap(), b"bb");
    full(&mut db, b"x");
    assert_eq!(fs::read(dir.payload()).unwrap(), b"aabbcc");
    assert_eq!(
        fs::metadata(dir.payload()).unwrap().modified().unwrap(),
        modified
    );
    assert_eq!(db.reclaim_tail().unwrap(), 2);
    full(&mut db, b"xyz");
    db.put(sha(b"dd"), b"dd").unwrap();
    assert_eq!(fs::read(dir.payload()).unwrap(), b"aabbdd");
}

#[test]
fn evict_rollback_preserves_manifest_and_quota() {
    let dir = Dir::new();
    let open = || Cas::open(&dir.0, 32, 1, 1).unwrap();
    drop(open());
    let raw = rusqlite::Connection::open(dir.0.join("index.db")).unwrap();
    raw.execute_batch(
        "CREATE TRIGGER stop AFTER DELETE ON objects BEGIN SELECT RAISE(ABORT,'fault'); END;",
    )
    .unwrap();
    drop(raw);
    let mut db = open();
    db.put(sha(b"ok"), b"ok").unwrap();
    assert!(db.evict(sha(b"ok")).is_err());
    full(&mut db, b"x");
    assert_eq!(db.get(sha(b"ok")).unwrap().unwrap(), b"ok");
    drop(db);
    let mut db = open();
    assert_eq!(db.reclaim_tail().unwrap(), 0);
    assert_eq!(db.get(sha(b"ok")).unwrap().unwrap(), b"ok");
}

#[test]
fn evict_rejects_corrupt_victim_without_hiding_it() {
    let dir = Dir::new();
    let mut db = Cas::open(&dir.0, 32, 2, 2).unwrap();
    let key = sha(b"abc");
    db.put(key, b"abc").unwrap();
    OpenOptions::new()
        .write(true)
        .open(dir.payload())
        .unwrap()
        .write_all(b"z")
        .unwrap();
    assert!(db.evict(key).is_err());
    assert!(db.get(key).is_err());
    assert_eq!(fs::read(dir.payload()).unwrap(), b"zbc");
}

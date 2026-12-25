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
fn reopened_hot_reads_preserve_index_and_payload_without_synchronous_writes() {
    let dir = Dir::new();
    let mut db = dir.open();
    let data = vec![42; 65536];
    db.put(sha(&data), &data).unwrap();
    drop(db);
    let db = dir.open();
    let file = dir.0.join("payload.v1.seg");
    let index = dir.0.join("index.v1.redb");
    let modified = fs::metadata(&file).unwrap().modified().unwrap();
    let index_before = sha(&fs::read(&index).unwrap());
    let before = write_calls();
    for _ in 0..32 {
        verify(&db, &data);
    }
    assert_eq!(write_calls(), before);
    assert_eq!(sha(&fs::read(index).unwrap()), index_before);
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

#[test]
fn mixed_batch_charges_only_admitted_distinct_chunks() {
    let dir = Dir::new();
    let block = vec![7; 262_144];
    let twice = [block.as_slice(), &block].concat();
    let rejected = [block.as_slice(), b"too long"].concat();
    let open = || Store::open(&dir.0, 262_146, 4, 5).unwrap();
    let mut db = open();
    db.put_action(sha(b"x"), 1, b"a").unwrap();
    let statuses = db
        .put_batch(&[
            (sha(&rejected), &rejected),
            (sha(&block), &block),
            (sha(&block), b"x"),
            (sha(&twice), &twice),
            (sha(b"z"), b"z"),
            (sha(&twice), &twice),
            (sha(b""), b""),
            (sha(b"y"), b"y"),
        ])
        .unwrap();
    let kinds: Vec<_> = statuses
        .into_iter()
        .map(|s| s.err().map(|e| e.kind()))
        .collect();
    assert_eq!(
        kinds,
        [
            Some(ErrorKind::StorageFull),
            None,
            Some(ErrorKind::InvalidInput),
            None,
            None,
            None,
            None,
            Some(ErrorKind::StorageFull)
        ]
    );
    drop(db);
    let db = open();
    verify(&db, &block);
    verify(&db, &twice);
    verify(&db, b"z");
    assert!(!db.contains(sha(&rejected), rejected.len() as u64).unwrap());
    assert_eq!(
        fs::metadata(dir.0.join("payload.v1.seg")).unwrap().len(),
        262_145
    );
}

#[test]
fn batch_corruption_aborts_all_valid_siblings() {
    let dir = Dir::new();
    let mut db = dir.open();
    db.put(sha(b"abc"), b"abc").unwrap();
    OpenOptions::new()
        .write(true)
        .open(dir.0.join("payload.v1.seg"))
        .unwrap()
        .write_all(b"xyz")
        .unwrap();
    let e = db
        .put_batch(&[(sha(b"q"), b"q"), (sha(b"abc"), b"abc")])
        .unwrap_err();
    assert_eq!(e.kind(), ErrorKind::InvalidData);
    drop(db);
    assert!(!dir.open().contains(sha(b"q"), 1).unwrap());
}

#[test]
fn batch_limits_and_segment_group_boundaries() {
    let dir = Dir::new();
    let mut db = Store::open(&dir.0, 32 << 20, 5000, 8192).unwrap();
    let keys: Vec<_> = (0..4097u32).map(u32::to_be_bytes).collect();
    let items: Vec<_> = keys.iter().map(|k| (sha(k), k.as_slice())).collect();
    assert!(db.put_batch(&items).is_err());
    assert!(
        db.put_batch(&items[..4096])
            .unwrap()
            .iter()
            .all(Result::is_ok)
    );
    let big = vec![1; 3 << 20];
    assert!(db.put_batch(&[(sha(&big), &big), items[0]]).is_err());
    assert!(db.put_batch(&[(sha(&big), &big)]).unwrap()[0].is_ok());
    let large: Vec<u8> = (0..64u8).flat_map(|n| vec![n; 262144]).collect();
    db.put(sha(&large), &large).unwrap();
    drop(db);
    let db = Store::open(&dir.0, 32 << 20, 5000, 8192).unwrap();
    verify(&db, &large);
    for k in &keys[..4096] {
        verify(&db, k);
    }
}

#[test]
fn hot_manifest_never_masks_changed_payload() {
    let dir = Dir::new();
    let mut db = dir.open();
    let data = vec![7; 524288];
    let key = sha(&data);
    db.put(key, &data).unwrap();
    verify(&db, &data);
    verify(&db, &data);
    OpenOptions::new()
        .write(true)
        .open(dir.0.join("payload.v1.seg"))
        .unwrap()
        .write_all(b"x")
        .unwrap();
    assert_eq!(
        db.get(key, data.len() as u64).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn reject_legacy_volumes_before_creating_native_files() {
    for name in [
        "forge.db",
        "forge.db-wal",
        "forge.db-shm",
        "forge.db-journal",
        "index.db",
        "payload.seg",
    ] {
        let dir = Dir::new();
        let path = dir.0.join(name);
        fs::write(&path, b"legacy").unwrap();
        assert!(Store::open(&dir.0, 1 << 20, 8, 16).is_err(), "{name}");
        assert_eq!(fs::read(&path).unwrap(), b"legacy");
        assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1);
    }
}

#[test]
fn volume_restart_requires_a_complete_unmixed_native_pair() {
    let dir = Dir::new();
    fs::create_dir(dir.0.join("lost+found")).unwrap();
    dir.open().put(sha(b"data"), b"data").unwrap();
    let link = dir.0.join("forge.db");
    std::os::unix::fs::symlink("absent", &link).unwrap();
    assert!(Store::open(&dir.0, 1 << 20, 8, 16).is_err());
    fs::remove_file(link).unwrap();
    verify(&dir.open(), b"data");
    fs::remove_file(dir.0.join("index.v1.redb")).unwrap();
    assert!(Store::open(&dir.0, 1 << 20, 8, 16).is_err());
}

#[test]
fn multi_group_append_preserves_repeated_and_shared_chunks_on_rejection() {
    use std::os::unix::fs::FileExt;

    // These constant runs each cut at the CDC maximum. The first object
    // owns block zero. The next appends 16 + 16 + 1 distinct full blocks
    // and a short tail, with repeats spanning both group boundaries.
    const BLOCK: usize = 256 << 10;
    let blocks = |ids: &[u8]| ids.iter().flat_map(|&n| vec![n; BLOCK]).collect::<Vec<_>>();
    let first = blocks(&[0]);
    let mut data = blocks(&(1..=16).collect::<Vec<_>>());
    data.extend(blocks(&[16, 0]));
    data.extend(blocks(&(17..=33).collect::<Vec<_>>()));
    data.extend(blocks(&[1, 17, 33]));
    data.extend(b"tail");
    let mut physical = blocks(&(0..=33).collect::<Vec<_>>());
    physical.extend(b"tail");

    let dir = Dir::new();
    let open = || Store::open(&dir.0, (physical.len() + BLOCK) as u64, 4, 64).unwrap();
    let path = dir.0.join("payload.v1.seg");
    let mut db = open();
    db.put(sha(&first), &first).unwrap();
    db.put(sha(&data), &data).unwrap();
    assert_eq!(fs::read(&path).unwrap(), physical);
    let shared = blocks(&[0, 33]);
    db.put(sha(&shared), &shared).unwrap();
    verify(&db, &data);
    verify(&db, &shared);

    // A new chunk fits, but its sibling is corrupt in the third group.
    let file = OpenOptions::new().write(true).open(&path).unwrap();
    let pos = (33 * BLOCK) as u64;
    file.write_all_at(&[99], pos).unwrap();
    let rejected = blocks(&[34, 33]);
    let key = sha(&rejected);
    assert_eq!(
        db.put(key, &rejected).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert!(!db.contains(key, rejected.len() as u64).unwrap());
    file.write_all_at(&[33], pos).unwrap();
    drop(file);
    drop(db);

    let db = open();
    assert!(db.get(key, rejected.len() as u64).unwrap().is_none());
    assert_eq!(fs::read(path).unwrap(), physical);
    verify(&db, &first);
    verify(&db, &data);
    verify(&db, &shared);
}

#[test]
fn occupancy_distinguishes_shared_bytes_holes_and_unpublished_tails() {
    let dir = Dir::new();
    let segment = dir.0.join("payload.v1.seg");
    let open = || {
        let mut db = Store::open(&dir.0, 262_201, 64, 128).unwrap();
        assert_eq!(db.inventory().unwrap().summary().indexed_bytes, None);
        db.enable_occupancy().unwrap();
        db
    };
    let check = |db: &Store, count: u64, unique: u64, end: u64, holes: u64, physical: u64| {
        let snapshot = db.inventory().unwrap();
        let s = snapshot.summary();
        assert_eq!((s.objects, s.chunks), (count, count));
        assert_eq!(s.indexed_bytes, Some(unique));
        assert_eq!(s.committed_end, end);
        assert_eq!(end.checked_sub(unique), Some(holes));
        assert_eq!(fs::metadata(&segment).unwrap().len(), physical);
    };

    // The 256 KiB constant block is shared. Only the 16-byte suffix is exclusive.
    let retained = vec![7; 262_144];
    let victim = [retained.as_slice(), b"exclusive suffix"].concat();
    let fillers: Vec<_> = (0..32u8).map(|n| [n]).collect();
    let mut db = open();
    let mut items = vec![
        (sha(&retained), retained.as_slice()),
        (sha(&victim), &victim[..]),
    ];
    items.extend(fillers.iter().map(|b| (sha(b), b.as_slice())));
    assert!(db.put_batch(&items).unwrap().iter().all(Result::is_ok));
    db.put(sha(&victim), &victim).unwrap();
    check(&db, 34, 262_192, 262_192, 0, 262_192);
    assert_eq!(
        db.evict(sha(&victim), |_| unreachable!()).unwrap(),
        Some((0, 0))
    );
    check(&db, 33, 262_176, 262_192, 16, 262_192);
    drop(db);

    OpenOptions::new()
        .append(true)
        .open(&segment)
        .unwrap()
        .write_all(b"orphan")
        .unwrap();
    let mut db = open();
    check(&db, 33, 262_176, 262_192, 16, 262_198);
    let mut pinned = db.inventory().unwrap();
    let before = *pinned.summary();
    let first = pinned.page(32).unwrap();
    assert!(first.more);
    assert_eq!(first.entries.len(), 32);

    // Three bytes remain. A successful append turns the orphan into an interior gap.
    assert_eq!(
        db.put(sha(b"four"), b"four").unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    check(&db, 33, 262_176, 262_192, 16, 262_198);
    db.put(sha(b"new"), b"new").unwrap();
    check(&db, 34, 262_179, 262_201, 22, 262_201);
    let last = pinned.page(32).unwrap();
    assert!(!last.more);
    assert_eq!(last.entries.len(), 1);
    assert_eq!(pinned.summary(), &before);
    let keys: Vec<_> = first
        .entries
        .into_iter()
        .chain(last.entries)
        .map(|e| e.digest)
        .collect();
    let mut expected: Vec<_> = fillers.iter().map(|b| sha(b)).collect();
    expected.push(sha(&retained));
    expected.sort_unstable();
    assert_eq!(keys, expected);
    drop(pinned);
    drop(db);

    let mut db = open();
    check(&db, 34, 262_179, 262_201, 22, 262_201);
    verify(&db, b"new");
    assert!(!db.contains(sha(b"four"), 4).unwrap());
    assert_eq!(
        db.evict(sha(b"new"), |_| unreachable!()).unwrap(),
        Some((0, 9))
    );
    check(&db, 33, 262_176, 262_192, 16, 262_192);
    verify(&db, &retained);
    for b in &fillers {
        verify(&db, b);
    }
}

fn assert_ownership_disabled(db: &Store, key: [u8; 32]) {
    assert!(
        db.ownership(key)
            .is_err_and(|e| e.kind() == ErrorKind::Unsupported)
    );
}

#[test]
fn ownership_matches_distinct_surviving_manifests() {
    use std::collections::BTreeSet;

    // Constant runs cut at 256 KiB. Model ownership by comparing raw blocks
    // across manifests, independently of the store's chunk keys and offsets.
    const BLOCK: usize = 256 << 10;
    let blocks = |ids: &[u8]| {
        ids.iter()
            .flat_map(|&id| vec![id; BLOCK])
            .collect::<Vec<_>>()
    };
    let a = blocks(&[7, 7, 8]);
    let b = blocks(&[7, 9, 9]);
    let rejected = blocks(&[8, 10, 11]);
    let mut c = blocks(&[10]);
    c.extend(b"tail");
    let check = |db: &Store, live: &[&[u8]]| {
        let unique: BTreeSet<_> = live.iter().flat_map(|data| data.chunks(BLOCK)).collect();
        let bytes: u64 = unique.iter().map(|part| part.len() as u64).sum();
        assert_eq!(db.inventory().unwrap().summary().indexed_bytes, Some(bytes));
        for &data in live {
            let mut exclusive: BTreeSet<_> = data.chunks(BLOCK).collect();
            for &other in live {
                if other != data {
                    for part in other.chunks(BLOCK) {
                        exclusive.remove(part);
                    }
                }
            }
            let owner = db.ownership(sha(data)).unwrap().unwrap();
            assert_eq!(owner.parts, data.len().div_ceil(BLOCK) as u64);
            assert_eq!(owner.exclusive_chunks, exclusive.len() as u64);
            assert_eq!(
                owner.exclusive_bytes,
                exclusive.iter().map(|p| p.len() as u64).sum::<u64>()
            );
        }
        assert!(db.ownership(sha(&rejected)).unwrap().is_none());
    };
    let dir = Dir::new();
    let open = || Store::open(&dir.0, (4 * BLOCK + 4) as u64, 8, 12).unwrap();
    let mut db = open();
    db.put(sha(&a), &a).unwrap();
    db.enable_ownership().unwrap();
    check(&db, &[&a]);

    // The rejected item reaches shared block 8 and stages 10 before 11
    // exceeds capacity. Only the later successful item may own block 10.
    let batch = [&b, &b, &rejected, &c].map(|data| (sha(data), data.as_slice()));
    let results = db.put_batch(&batch).unwrap();
    assert_eq!(results.len(), 4);
    for (i, result) in results.into_iter().enumerate() {
        if i == 2 {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::StorageFull);
        } else {
            result.unwrap();
        }
    }
    db.put(sha(&a), &a).unwrap();
    check(&db, &[&a, &b, &c]);
    drop(db);

    let mut db = open();
    assert_ownership_disabled(&db, sha(&a));
    db.enable_ownership().unwrap();
    check(&db, &[&a, &b, &c]);
    assert_eq!(db.evict(sha(&b), |_| unreachable!()).unwrap(), Some((0, 0)));
    assert_ownership_disabled(&db, sha(&a));
    db.enable_ownership().unwrap();
    check(&db, &[&a, &c]);
    assert!(db.ownership(sha(&b)).unwrap().is_none());
    verify(&db, &a);
    verify(&db, &c);
}

#[test]
fn ownership_refuses_oversized_limits_and_corrupt_payloads() {
    let dir = Dir::new();
    let key = sha(b"abc");
    let mut db = Store::open(&dir.0, 1024, 8, 262145).unwrap();
    db.put(key, b"abc").unwrap();
    assert!(db.enable_ownership().is_err());
    assert_ownership_disabled(&db, key);
    verify(&db, b"abc");
    drop(db);

    let mut db = Store::open(&dir.0, 1024, 8, 262144).unwrap();
    db.enable_ownership().unwrap();
    assert_eq!(db.ownership(key).unwrap().unwrap().exclusive_bytes, 3);
    drop(db);
    fs::write(dir.0.join("payload.v1.seg"), b"xyz").unwrap();
    let mut db = dir.open();
    assert_eq!(
        db.enable_ownership().unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_ownership_disabled(&db, key);
}

#[test]
fn dependent_actions_count_distinct_live_keys_across_replacement_and_eviction() {
    // Each byte names an output. Preserve duplicates for the store to resolve.
    fn decode(data: &[u8]) -> std::io::Result<Vec<([u8; 32], u64)>> {
        data.iter()
            .map(|&byte| match byte {
                b'a' | b'b' | b'z' => Ok((sha(&[byte]), 1)),
                b'_' => Ok((sha(b""), 0)),
                b'B' => Ok((sha(b"b"), 2)),
                _ => Err(ErrorKind::InvalidData.into()),
            })
            .collect()
    }

    let dir = Dir::new();
    let open = || Store::open(&dir.0, 8, 4, 4).unwrap();
    let action = sha(b"action");
    let check = |db: &Store, expected: [&[u8]; 2]| {
        for (size, bytes) in [1, 2].into_iter().zip(expected) {
            assert_eq!(db.get_action(action, size).unwrap().unwrap(), bytes);
        }
        for byte in *b"ab" {
            let count = expected.iter().filter(|row| row.contains(&byte)).count();
            let owner = db.ownership(sha(&[byte])).unwrap().unwrap();
            assert_eq!(owner.dependent_actions, Some(count as u64));
        }
    };

    let mut db = open();
    for data in [b"a", b"b"] {
        db.put(sha(data), data).unwrap();
    }
    db.put_action(action, 1, b"aa_").unwrap();
    db.enable_ownership_with_actions(decode).unwrap();
    db.put_action(action, 2, b"aab").unwrap();
    db.put_action(action, 2, b"aab").unwrap();
    check(&db, [b"aa_", b"aab"]);
    db.put_action(action, 1, b"bb_").unwrap();
    check(&db, [b"bb_", b"aab"]);

    // Malformed, missing, wrong size, then valid edges over the byte cap.
    for bad in [b"a?".as_slice(), b"az", b"aB", b"aaaa"] {
        assert!(db.put_action(action, 1, bad).is_err());
        check(&db, [b"bb_", b"aab"]);
    }
    drop(db);

    let mut db = open();
    db.enable_ownership_with_actions(decode).unwrap();
    check(&db, [b"bb_", b"aab"]);
    assert_eq!(db.evict(sha(b"a"), decode).unwrap(), Some((1, 0)));
    assert_ownership_disabled(&db, sha(b"b"));
    db.enable_ownership_with_actions(decode).unwrap();
    assert!(db.get_action(action, 2).unwrap().is_none());
    assert_eq!(db.get_action(action, 1).unwrap().unwrap(), b"bb_");
    let owner = db.ownership(sha(b"b")).unwrap().unwrap();
    assert_eq!(owner.dependent_actions, Some(1));
    verify(&db, b"b");
}

#[test]
fn live_tail_reuses_only_exclusive_bytes_and_preserves_pinned_metadata() {
    const BLOCK: u64 = 256 << 10;
    let dir = Dir::new();
    let open = || Store::open(&dir.0, 2 * BLOCK, 2, 4).unwrap();
    let a = vec![7; BLOCK as usize];
    let b = vec![8; BLOCK as usize];
    let victim = [&a[..], &b, &b].concat();
    let replacement = vec![9; BLOCK as usize];
    let key = sha(&victim);
    let mut db = open();
    db.enable_ownership_with_actions(|_| unreachable!())
        .unwrap();
    db.put(sha(&a), &a).unwrap();
    db.put(key, &victim).unwrap();
    assert_eq!(db.evict_tail(sha(&a), 1).unwrap(), None);
    assert_eq!(db.evict_tail(key, BLOCK + 1).unwrap(), None);
    verify(&db, &victim);

    let mut pinned = db.inventory().unwrap();
    let before = *pinned.summary();
    assert_eq!(db.evict_tail(key, BLOCK).unwrap(), Some(BLOCK));
    assert!(db.get(key, victim.len() as u64).unwrap().is_none());
    assert!(db.ownership(key).unwrap().is_none());
    assert_eq!(
        db.ownership(sha(&a)).unwrap().unwrap().exclusive_bytes,
        BLOCK
    );
    assert_eq!(db.inventory().unwrap().summary().indexed_bytes, Some(BLOCK));
    assert_eq!(fs::read(dir.0.join("payload.v1.seg")).unwrap(), a);
    db.put(sha(&replacement), &replacement).unwrap();
    verify(&db, &a);
    verify(&db, &replacement);
    let mut expected = [key, sha(&a)];
    expected.sort_unstable();
    let page = pinned.page(32).unwrap();
    assert_eq!(
        page.entries.iter().map(|e| e.digest).collect::<Vec<_>>(),
        expected
    );
    assert_eq!(pinned.summary(), &before);
    drop(pinned);

    assert_eq!(db.evict_tail(sha(&replacement), 1).unwrap(), Some(BLOCK));
    db.put(key, &victim).unwrap();
    drop(db);
    let db = open();
    assert_eq!(db.audit(None).unwrap().end, 2 * BLOCK);
    verify(&db, &a);
    verify(&db, &victim);
}

#[test]
fn live_tail_requires_complete_tracking_and_no_current_dependents() {
    let dir = Dir::new();
    let mut db = dir.open();
    let key = sha(b"b");
    let action = sha(b"action");
    db.put(sha(b"a"), b"a").unwrap();
    db.put(key, b"b").unwrap();
    db.enable_ownership().unwrap();
    assert_eq!(
        db.evict_tail(key, 1).unwrap_err().kind(),
        ErrorKind::Unsupported
    );
    db.enable_ownership_with_actions(|data| Ok(vec![(sha(data), 1)]))
        .unwrap();
    assert_eq!(
        db.evict_tail(key, 0).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(db.evict_tail(sha(b"a"), 1).unwrap(), None);
    db.put_action(action, 1, b"b").unwrap();
    assert_eq!(db.evict_tail(key, 1).unwrap(), None);
    verify(&db, b"b");
    db.put_action(action, 1, b"a").unwrap();
    assert_eq!(db.evict_tail(key, 1).unwrap(), Some(1));
    assert_eq!(db.evict_tail(key, 1).unwrap(), None);
    assert_eq!(db.get_action(action, 1).unwrap().unwrap(), b"a");
    verify(&db, b"a");
}

#[test]
fn live_tail_refuses_unpublished_suffix_and_damaged_victim() {
    let dir = Dir::new();
    let path = dir.0.join("payload.v1.seg");
    let key = sha(b"victim");
    dir.open().put(key, b"victim").unwrap();
    OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"?")
        .unwrap();
    let mut db = dir.open();
    db.enable_ownership_with_actions(|_| unreachable!())
        .unwrap();
    assert_eq!(db.evict_tail(key, 1).unwrap(), None);
    assert_eq!(fs::read(&path).unwrap(), b"victim?");
    verify(&db, b"victim");
    assert_eq!(db.trim().unwrap(), 1);
    db.enable_ownership_with_actions(|_| unreachable!())
        .unwrap();
    OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .write_all(b"X")
        .unwrap();
    assert_eq!(
        db.evict_tail(key, 1).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(fs::read(&path).unwrap(), b"Xictim");
    assert!(db.contains(key, 6).unwrap());
}

#[test]
fn second_chance_marks_do_not_modify_the_index_or_segment() {
    use forge_service::store::RetentionPolicy;
    let dir = Dir::new();
    let mut db = dir
        .open()
        .into_retaining(|_| unreachable!(), RetentionPolicy::SecondChance)
        .unwrap();
    let data = vec![27; 65536];
    let key = sha(&data);
    db.put(key, &data).unwrap();
    let snapshot =
        || ["index.v1.redb", "payload.v1.seg"].map(|name| fs::read(dir.0.join(name)).unwrap());
    let original = snapshot();
    let before = write_calls();
    for _ in 0..32 {
        assert!(db.get(key, data.len() as u64).unwrap().unwrap() == data);
    }
    assert_eq!(write_calls(), before);
    assert!(original == snapshot());
}

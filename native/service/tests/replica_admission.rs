//! Run with cargo test --locked --offline --test replica_admission in native/service.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

use forge_service::store::{OBJECT_LIMIT, Store, inventory::Entry};
use sha2::{Digest, Sha256};
use std::{fs, io::ErrorKind, os::unix::fs::FileExt};

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

const CHUNK: usize = 256 << 10;
const BATCH_BYTES: usize = 3 << 20;
const ROOM: u64 = 32 << 20;
const PAYLOAD: &str = "payload.v1.seg";

fn item(bytes: &[u8]) -> ([u8; 32], &[u8]) {
    (Sha256::digest(bytes).into(), bytes)
}

fn open<const N: usize>(dirs: &[cas_dir::Dir; N], caps: [u64; N]) -> [Store; N] {
    std::array::from_fn(|i| Store::open(&dirs[i].0, caps[i], 256, 1024).unwrap())
}

fn dirs<const N: usize>() -> [cas_dir::Dir; N] {
    std::array::from_fn(|_| cas_dir::Dir::new())
}

fn put(store: &mut Store, bytes: &[u8]) {
    let (key, bytes) = item(bytes);
    store.put(key, bytes).unwrap();
}

fn present(store: &Store, data: &[u8]) {
    let (key, bytes) = item(data);
    let actual = store.get(key, bytes.len() as u64).unwrap();
    assert!(
        actual.as_deref() == Some(bytes),
        "wrong bytes for {key:02x?}"
    );
}

fn absent(store: &Store, data: &[u8]) {
    let (key, bytes) = item(data);
    assert!(
        store.get(key, bytes.len() as u64).unwrap().is_none(),
        "unexpected {key:02x?}"
    );
}

fn ids(stores: &mut [Store; 3]) -> [[u8; 32]; 3] {
    let result = stores
        .each_mut()
        .map(|store| store.ensure_member_id().unwrap());
    assert_ne!(result[0], result[1]);
    assert_ne!(result[1], result[2]);
    assert_ne!(result[0], result[2]);
    result
}

fn check_ids(stores: &[Store; 3], expected: [[u8; 32]; 3]) {
    assert_eq!(
        stores.each_ref().map(|store| store.member_id().unwrap()),
        expected.map(Some)
    );
}

fn entries(store: &Store) -> Vec<Entry> {
    let mut inventory = store.inventory().unwrap();
    let mut result = Vec::new();
    loop {
        let page = inventory.page(16).unwrap();
        result.extend(page.entries);
        if !page.more {
            return result;
        }
    }
}

#[test]
fn replica_admission_matches_three_ordinary_stores_with_different_reuse() {
    let reference_dirs = dirs();
    let replica_dirs = dirs();
    let [shared, a_only, b_only] = [7, 8, 9].map(|value| vec![value; CHUNK]);
    let a = [&shared[..], &a_only].concat();
    let b = [&b_only[..], &shared].concat();
    let guard = b"owner-local seed";
    let seed = [&shared[..], &a, &guard[..]];
    let inputs = [&a[..], &b, &a, b""];
    let batch = inputs.map(item);
    // The input fixtures have three distinct full-sized chunks across A and B.
    // Each owner initially holds a different subset or an unrelated guard.
    let caps = [
        (3 * CHUNK) as u64,
        (3 * CHUNK) as u64,
        (3 * CHUNK + guard.len()) as u64,
    ];
    let mut reference = open(&reference_dirs, caps);
    let mut replicas = open(&replica_dirs, caps);
    let identity = ids(&mut replicas);
    for ((ordinary, optimized), existing) in reference.iter_mut().zip(&mut replicas).zip(seed) {
        put(ordinary, existing);
        put(optimized, existing);
        for bytes in inputs {
            put(ordinary, bytes);
        }
    }

    Store::put_replicas(&mut replicas, &batch).unwrap();
    check_ids(&replicas, identity);
    drop(replicas);
    let mut replicas = open(&replica_dirs, caps);
    check_ids(&replicas, identity);
    for (i, (ordinary, optimized)) in reference.iter().zip(&replicas).enumerate() {
        assert_eq!(entries(optimized), entries(ordinary), "owner {i}");
        assert_eq!(
            optimized.inventory_summary().unwrap(),
            ordinary.inventory_summary().unwrap()
        );
        let summary = optimized.inventory_summary().unwrap();
        let observed = fs::metadata(replica_dirs[i].0.join(PAYLOAD)).unwrap().len();
        assert_eq!(
            observed, caps[i],
            "shared chunks must fit the exact byte cap"
        );
        assert_eq!(summary.chunks, if i == 2 { 4 } else { 3 });
        assert_eq!(optimized.audit(None).unwrap().end, caps[i]);
        for data in inputs.into_iter().chain([seed[i]]) {
            present(optimized, data);
        }
    }

    let before = replica_dirs
        .each_ref()
        .map(|dir| fs::read(dir.0.join(PAYLOAD)).unwrap());
    Store::put_replicas(&mut replicas, &batch).unwrap();
    check_ids(&replicas, identity);
    for (i, (ordinary, optimized)) in reference.iter().zip(&replicas).enumerate() {
        assert_eq!(entries(optimized), entries(ordinary));
        assert!(fs::read(replica_dirs[i].0.join(PAYLOAD)).unwrap() == before[i]);
    }
}

#[test]
fn a_late_invalid_duplicate_digest_prevents_any_destination_write() {
    let dirs = dirs();
    let mut replicas = open(&dirs, [ROOM; 3]);
    let identity = ids(&mut replicas);
    let seed = b"existing";
    let good = b"valid input";
    for store in &mut replicas {
        put(store, seed);
    }
    let good_item = item(good);
    let batch = [good_item, (good_item.0, &b"wrong input"[..])];
    assert_eq!(
        Store::put_replicas(&mut replicas, &batch)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    drop(replicas);

    let replicas = open(&dirs, [ROOM; 3]);
    check_ids(&replicas, identity);
    for (dir, store) in dirs.iter().zip(&replicas) {
        assert_eq!(entries(store).len(), 1);
        present(store, seed);
        absent(store, good);
        assert_eq!(fs::read(dir.0.join(PAYLOAD)).unwrap(), seed);
    }
}

#[test]
fn preflight_enforces_replica_count_and_inclusive_input_limits() {
    let dirs = dirs::<4>();
    let mut stores = open(&dirs, [ROOM; 4]);
    let two = [item(b"one")];
    assert_eq!(
        Store::put_replicas(&mut stores[..2], &two)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        Store::put_replicas(&mut stores, &two).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );

    let big = vec![11; OBJECT_LIMIT + 1];
    let batch_too_large = [item(&big[..BATCH_BYTES]), item(b"x")];
    let too_many = [item(b"one"); 129];
    for invalid in [&too_many[..], &batch_too_large, &[item(&big)]] {
        assert_eq!(
            Store::put_replicas(&mut stores[..3], invalid)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
    }
    for (dir, store) in dirs.iter().zip(&stores) {
        assert!(entries(store).is_empty());
        assert_eq!(fs::metadata(dir.0.join(PAYLOAD)).unwrap().len(), 0);
    }

    let small: [[u8; 2]; 128] = std::array::from_fn(|i| [i as u8, 0xff]);
    let items: Vec<_> = small.iter().map(|data| item(data)).collect();
    Store::put_replicas(&mut stores[..3], &items).unwrap();
    let left = vec![12; BATCH_BYTES / 2];
    let right = &big[..BATCH_BYTES / 2];
    Store::put_replicas(&mut stores[..3], &[item(&left), item(right)]).unwrap();
    Store::put_replicas(&mut stores[..3], &[item(&big[..OBJECT_LIMIT])]).unwrap();
    drop(stores);

    let stores = open(&dirs, [ROOM; 4]);
    for store in &stores[..3] {
        assert_eq!(entries(store).len(), 131);
        for bytes in &small {
            present(store, bytes);
        }
        for bytes in [left.as_slice(), right, &big[..OBJECT_LIMIT]] {
            present(store, bytes);
        }
    }
    assert!(entries(&stores[3]).is_empty());
}

#[test]
fn middle_capacity_failure_preserves_partial_copies_and_retries_after_reopen() {
    let dirs = dirs();
    let seed = [1; 4096];
    let [a, b] = [2, 3].map(|value| [value; 1024]);
    let complete = (seed.len() + a.len() + b.len()) as u64;
    let mut stores = open(&dirs, [complete, seed.len() as u64, complete]);
    let identity = ids(&mut stores);
    for store in &mut stores {
        put(store, &seed);
    }
    let batch = [item(&a), item(&b)];
    assert_eq!(
        Store::put_replicas(&mut stores, &batch).unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    drop(stores);

    let mut stores = open(&dirs, [complete; 3]);
    check_ids(&stores, identity);
    for store in &stores {
        present(store, &seed);
    }
    assert_eq!(entries(&stores[0]).len(), 3);
    present(&stores[0], &a);
    present(&stores[0], &b);
    for store in &stores[1..] {
        assert_eq!(entries(store).len(), 1);
        absent(store, &a);
        absent(store, &b);
    }

    Store::put_replicas(&mut stores, &batch).unwrap();
    drop(stores);
    let stores = open(&dirs, [complete; 3]);
    check_ids(&stores, identity);
    for store in &stores {
        assert_eq!(entries(store).len(), 3);
        present(store, &a);
        present(store, &b);
        present(store, &seed);
        assert_eq!(store.audit(None).unwrap().end, complete);
    }
}

#[test]
fn reuse_checks_each_destination_even_after_one_validated_the_same_chunk() {
    let dirs = dirs();
    let shared = vec![7; CHUNK];
    let composite = [&shared[..], &[8; CHUNK]].concat();
    let cap = (2 * CHUNK) as u64;
    let mut stores = open(&dirs, [cap; 3]);
    let identity = ids(&mut stores);
    for store in &mut stores {
        put(store, &shared);
    }
    drop(stores);

    // These throwaway segments each contain only the verified shared chunk.
    // Change one byte on the middle volume without changing its indexed length.
    let middle = fs::OpenOptions::new()
        .write(true)
        .open(dirs[1].0.join(PAYLOAD))
        .unwrap();
    middle.write_all_at(&[0xff], 0).unwrap();
    middle.sync_all().unwrap();
    let mut stores = open(&dirs, [cap; 3]);
    let batch = [item(&composite)];
    assert_eq!(
        Store::put_replicas(&mut stores, &batch).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    check_ids(&stores, identity);
    present(&stores[0], &composite);
    absent(&stores[1], &composite);
    absent(&stores[2], &composite);
    drop(stores);

    middle.write_all_at(&shared[..1], 0).unwrap();
    middle.sync_all().unwrap();
    let mut stores = open(&dirs, [cap; 3]);
    Store::put_replicas(&mut stores, &batch).unwrap();
    check_ids(&stores, identity);
    for store in &stores {
        present(store, &shared);
        present(store, &composite);
        assert_eq!(store.audit(None).unwrap().end, cap);
    }
}

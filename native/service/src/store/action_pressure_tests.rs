//! Turnover must publish the incoming action, all removals and usage together.
use super::{ACTIONS, Key, Store, cas_dir::Dir, inventory};
use redb::ReadableTable;
use std::{
    io::ErrorKind,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use super::failed_sync;

const STORE_BYTES: u64 = 1 << 20;
const STORE_KEYS: u64 = 64;
type Action = (Key, u64, &'static [u8]);

fn row(tag: u8, data: &'static [u8]) -> Action {
    ([tag; 32], 1, data)
}

fn setup(count: u64, bytes: u64) -> (Dir, Store) {
    let dir = Dir::new();
    let mut store = Store::open(&dir.0, STORE_BYTES, STORE_KEYS, STORE_KEYS).unwrap();
    store.enable_action_turnover(count, bytes).unwrap();
    (dir, store)
}

fn reopen(dir: &Dir) -> Store {
    Store::open_existing(&dir.0, STORE_BYTES, STORE_KEYS, STORE_KEYS).unwrap()
}

fn put(store: &mut Store, (key, size, data): Action) {
    store.put_action(key, size, data).unwrap();
}

fn assert_rows(store: &Store, expected: &[Action]) {
    let mut snapshot = store.inventory().unwrap();
    let summary = snapshot.summary();
    let bytes: u64 = expected.iter().map(|row| row.2.len() as u64).sum();
    assert_eq!(summary.actions, expected.len() as u64);
    assert_eq!(summary.action_bytes, bytes);
    assert_eq!(summary.bytes_quota.used, bytes);
    assert_eq!(summary.objects_quota.used, expected.len() as u64);
    assert_eq!(summary.parts_quota.used, expected.len() as u64);
    assert_eq!(summary.objects, 0);
    assert_eq!(summary.chunks, 0);
    assert_eq!(summary.committed_end, 0);
    assert_eq!(summary.tail_bytes, 0);

    let mut entries = Vec::new();
    let pages = expected.len().div_ceil(4).max(1);
    for page in 1..=pages {
        let result = snapshot.page(4).unwrap();
        assert_eq!(result.more, page < pages);
        entries.extend(result.entries);
    }
    let mut keys: Vec<_> = expected
        .iter()
        .map(|&(digest, size, data)| inventory::Entry {
            kind: inventory::Kind::Action,
            digest,
            size,
            bytes: data.len() as u64,
            parts: 1,
        })
        .collect();
    keys.sort_by_key(|entry| (entry.digest, entry.size));
    assert_eq!(entries, keys);
}

fn assert_data(store: &Store, expected: &[Action]) {
    for &(key, size, data) in expected {
        assert_eq!(store.get_action(key, size).unwrap().as_deref(), Some(data));
    }
}

#[test]
fn replacement_credits_old_bytes_and_keeps_the_other_size() {
    let (dir, mut store) = setup(2, 8);
    let old = row(1, b"old");
    let sibling = (old.0, 2, b"other".as_slice());
    put(&mut store, old);
    put(&mut store, sibling);
    let replacement = (old.0, old.1, b"new".as_slice());
    put(&mut store, replacement);
    let expected = [replacement, sibling];
    assert_rows(&store, &expected);
    assert_data(&store, &expected);
    drop(store);
    let store = reopen(&dir);
    assert_rows(&store, &expected);
    assert_data(&store, &expected);
}

#[test]
fn successful_lookup_gets_a_second_chance_and_duplicate_write_stays_cold() {
    let (_dir, mut store) = setup(3, 12);
    let [first, second, third, incoming] = [
        row(1, b"hot"),
        row(2, b"dup"),
        row(3, b"cold"),
        row(4, b"new"),
    ];
    for record in [first, second, third] {
        put(&mut store, record);
    }
    assert_data(&store, &[first]);
    put(&mut store, second);
    put(&mut store, incoming);
    let expected = [first, third, incoming];
    assert_rows(&store, &expected);
    assert_data(&store, &expected);
    assert_eq!(store.get_action(second.0, second.1).unwrap(), None);
}

#[test]
fn byte_pressure_removes_multiple_victims_and_reopens_exactly() {
    let (dir, mut store) = setup(8, 9);
    let [first, second, survivor, incoming] = [
        row(1, b"one"),
        row(2, b"two"),
        row(3, b"end"),
        row(4, b"larger"),
    ];
    for record in [first, second, survivor] {
        put(&mut store, record);
    }
    put(&mut store, incoming);
    let expected = [survivor, incoming];
    assert_rows(&store, &expected);
    drop(store);

    let store = reopen(&dir);
    assert_rows(&store, &expected);
    assert_data(&store, &expected);
    for (key, size, _) in [first, second] {
        assert_eq!(store.get_action(key, size).unwrap(), None);
    }
}

#[test]
fn bounded_admission_can_use_one_large_record_when_sixteen_cold_rows_fall_short() {
    let (dir, mut store) = setup(32, 4096);
    let hot = row(0, &[0; 2048]);
    let mut expected: Vec<_> = (1..=16).map(|i| row(i, &[1; 64])).collect();
    put(&mut store, hot);
    for &action in &expected {
        put(&mut store, action);
    }
    assert_data(&store, &[hot]);
    // The small records together free 1024 bytes. We need 1025. The
    // single fetched record alone suffices within the same victim limit.
    let incoming = row(17, &[2; 2049]);
    put(&mut store, incoming);
    expected.push(incoming);
    assert_rows(&store, &expected);
    drop(store);
    let store = reopen(&dir);
    assert_rows(&store, &expected);
    assert_data(&store, &expected);
}

#[test]
fn largest_fit_breaks_size_ties_by_reference_then_queue_order() {
    let small: Vec<_> = (1..=16).map(|key| row(key, &[1; 64])).collect();
    let older = row(17, &[2; 2048]);
    let newer = row(18, &[3; 2048]);
    let incoming = row(19, &[4; 2049]);
    for (fetched, survivor, victim) in [(true, older, newer), (false, newer, older)] {
        let (dir, mut store) = setup(32, 6144);
        for action in small.iter().copied().chain([older, newer]) {
            put(&mut store, action);
        }
        if fetched {
            assert_data(&store, &[older]);
        }
        // The 16 earlier small records free 1024 bytes. Admission needs
        // 1025 bytes, so largest-fit must choose exactly one large row.
        put(&mut store, incoming);
        let expected: Vec<_> = small.iter().copied().chain([survivor, incoming]).collect();
        assert_rows(&store, &expected);
        assert_data(&store, &expected);
        assert_eq!(store.get_action(victim.0, victim.1).unwrap(), None);
        drop(store);

        let store = reopen(&dir);
        assert_rows(&store, &expected);
        assert_data(&store, &expected);
        assert_eq!(store.get_action(victim.0, victim.1).unwrap(), None);
    }
}

#[test]
fn refused_admission_preserves_rows_and_sixteen_removals_can_commit() {
    let (dir, mut store) = setup(32, 17);
    let original: Vec<_> = (1..=17).map(|tag| row(tag, b"x")).collect();
    for &record in &original {
        put(&mut store, record);
    }
    let full = store.inventory_summary().unwrap();
    for data in [b"123456789012345678".as_slice(), b"12345678901234567"] {
        // The first object is too big even with an empty index. The
        // second fits only if all seventeen old entries are removed.
        assert_eq!(
            store.put_action([18; 32], 1, data).unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        assert_eq!(store.inventory_summary().unwrap(), full);
        assert_rows(&store, &original);
    }
    drop(store);
    let mut store = reopen(&dir);
    assert_rows(&store, &original);
    assert_data(&store, &original);
    // Enrolling a reopened index starts with a cold replacement order.
    store.enable_action_turnover(32, 17).unwrap();
    let incoming = row(18, b"1234567890123456");
    put(&mut store, incoming);
    let expected = [original[16], incoming];
    assert_rows(&store, &expected);
    assert_data(&store, &expected);
}

#[test]
fn corrupt_second_victim_blocks_the_whole_transaction() {
    let (_dir, mut store) = setup(8, 9);
    let first = row(1, b"one");
    let second = row(2, b"two");
    let survivor = row(3, b"end");
    let original = [first, second, survivor];
    for record in original {
        put(&mut store, record);
    }
    let tx = store.db.begin_write().unwrap();
    {
        let mut table = tx.open_table(ACTIONS).unwrap();
        let checksum = *table.get((&second.0, second.1)).unwrap().unwrap().value().0;
        table
            .insert((&second.0, second.1), (&checksum, b"bad".as_slice()))
            .unwrap();
    }
    tx.commit().unwrap();
    assert_eq!(
        store.put_action([4; 32], 1, b"larger").unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_rows(&store, &original);
    assert_data(&store, &[first, survivor]);
    assert_eq!(
        store.get_action(second.0, second.1).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn ambiguous_commit_fences_store_and_reopens_one_complete_revision() {
    for timing in [failed_sync::Timing::Before, failed_sync::Timing::After] {
        let (dir, mut store) = setup(8, 9);
        let original = [row(1, b"one"), row(2, b"two"), row(3, b"end")];
        for record in original {
            put(&mut store, record);
        }
        let fault = failed_sync::inject(&mut store, &dir.0);
        let signals = Arc::new(AtomicUsize::new(0));
        let notify = signals.clone();
        store.on_commit_failure(move || {
            notify.fetch_add(1, Ordering::SeqCst);
        });
        let incoming = row(4, b"larger");
        fault.arm(1, timing);
        assert!(
            store
                .put_action(incoming.0, incoming.1, incoming.2)
                .is_err()
        );
        assert!(fault.fired());
        assert_eq!(signals.load(Ordering::SeqCst), 1);
        assert!(store.inventory_summary().is_err());
        assert!(store.get_action(original[2].0, original[2].1).is_err());
        assert!(
            store
                .put_action(incoming.0, incoming.1, incoming.2)
                .is_err()
        );
        assert_eq!(signals.load(Ordering::SeqCst), 1);
        drop(store);

        let store = reopen(&dir);
        let committed = [original[2], incoming];
        let expected = if store.get_action(incoming.0, incoming.1).unwrap().is_some() {
            committed.as_slice()
        } else {
            original.as_slice()
        };
        assert_rows(&store, expected);
        assert_data(&store, expected);
    }
}

#[test]
fn fetches_and_duplicate_puts_do_not_write_or_sync_the_index() {
    let (dir, mut store) = setup(2, 128);
    let hot = row(1, b"keep");
    let cold = row(2, b"replace");
    put(&mut store, hot);
    put(&mut store, cold);
    let probe = failed_sync::inject(&mut store, &dir.0);
    let before = probe.io_counts();
    for _ in 0..4096 {
        assert_data(&store, &[hot]);
    }
    for _ in 0..64 {
        put(&mut store, cold);
    }
    assert_eq!(probe.io_counts(), before);
    put(&mut store, row(3, b"new"));
    let after = probe.io_counts();
    assert!(after.0 > before.0 && after.1 > before.1, "positive control");
    assert_rows(&store, &[hot, row(3, b"new")]);
}

#[test]
fn a_hot_record_survives_repeated_turnover_and_cold_reconstruction() {
    let (dir, mut store) = setup(4, 32);
    let hot = row(0, b"hot");
    put(&mut store, hot);
    for tag in 1..=128u8 {
        assert_data(&store, &[hot]);
        let incoming = row(tag, b"cold");
        put(&mut store, incoming);
        if tag >= 4 {
            // Sorted increasing cold keys also match their order after
            // reopening. The previous three remain alongside the hot row.
            let expected = [hot, row(tag - 2, b"cold"), row(tag - 1, b"cold"), incoming];
            assert_rows(&store, &expected);
            assert_eq!(store.get_action([tag - 3; 32], 1).unwrap(), None);
            if tag % 16 == 0 {
                drop(store);
                store = reopen(&dir);
                store.enable_action_turnover(4, 32).unwrap();
                assert_rows(&store, &expected);
            }
        }
    }
}

#[test]
fn refuse_impossible_caps_and_nonempty_payload_without_mutation() {
    let dir = Dir::new();
    let mut store = Store::open(&dir.0, STORE_BYTES, STORE_KEYS, STORE_KEYS).unwrap();
    for (actions, bytes) in [(0, 1), (1, 0), (65, 1), (1, STORE_BYTES + 1)] {
        assert!(store.enable_action_turnover(actions, bytes).is_err());
    }
    let payload = b"do not evict";
    let key = super::digest(payload);
    store.put(key, payload).unwrap();
    assert!(store.enable_action_turnover(4, 1024).is_err());
    drop(store);
    let store = reopen(&dir);
    assert_eq!(
        store.get(key, payload.len() as u64).unwrap().as_deref(),
        Some(payload.as_slice())
    );
}

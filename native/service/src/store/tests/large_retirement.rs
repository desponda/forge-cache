//! Exercise retirement through the same stopped-store interface as the operator.
use crate::store::{
    LARGE_INDEX_FILE, LargeRetirement, OBJECT_LIMIT, STORE_SEGMENT_FILE, Store, cas_dir::Dir,
    digest,
};
use std::{
    fs::{self, OpenOptions},
    io::{Cursor, Write},
    os::unix::fs::FileExt,
    path::Path,
};

const BLOCK: usize = 4096;
const CHUNK: usize = 256 << 10;
const OBJECTS: u64 = 8;
const PARTS: u64 = 128;

fn open(dir: &Path, capacity: usize, existing: bool) -> Store {
    Store::open_large(dir, capacity as u64, OBJECTS, PARTS, existing).unwrap()
}

fn inspect(
    dir: &Path,
    member: [u8; 32],
    capacity: usize,
    items: &[([u8; 32], u64)],
) -> std::io::Result<LargeRetirement> {
    LargeRetirement::inspect(dir, member, capacity as u64, OBJECTS, PARTS, items)
}

fn item(data: &[u8]) -> ([u8; 32], u64) {
    (digest(data), data.len() as u64)
}

// Every full chunk is the maximum CDC extent for this input. Half reuse
// the same live extent and half repeat a chunk private to the large blob.
fn repeated(tail: usize) -> Vec<u8> {
    let mut bytes = vec![9; OBJECT_LIMIT + tail];
    for pair in bytes[..OBJECT_LIMIT]
        .as_chunks_mut::<{ 2 * CHUNK }>()
        .0
        .iter_mut()
    {
        pair[..CHUNK].fill(7);
    }
    let lengths: Vec<_> = forge_storage::split(&bytes).map(<[u8]>::len).collect();
    let mut expected = vec![CHUNK; OBJECT_LIMIT / CHUNK];
    expected.push(tail);
    assert_eq!(lengths, expected);
    bytes
}

fn check_large(store: &Store, key: [u8; 32], mut expected: &[u8]) {
    let mut reader = store
        .large_read(key, expected.len() as u64, 0..expected.len())
        .unwrap()
        .expect("large object must survive strict reopen");
    while let Some(chunk) = reader.next_chunk().unwrap() {
        assert!(!chunk.is_empty());
        expected = expected
            .strip_prefix(chunk.as_slice())
            .expect("wrong bytes in verified large read");
    }
    assert!(expected.is_empty(), "short large read");
}

#[test]
fn large_retirement_drops_only_last_references_and_retries_cleanly() {
    let dir = Dir::new();
    let capacity = 2 * CHUNK + 1;
    let shared = vec![7; CHUNK];
    let data = repeated(1);
    let retired = item(&data);

    let mut store = open(&dir.0, capacity, false);
    let member = store.ensure_member_id().unwrap();
    store.put(digest(&shared), &shared).unwrap();
    store
        .put_large(retired.0, retired.1, Cursor::new(&data))
        .unwrap();
    let original = store.inventory_summary().unwrap();
    assert_eq!(
        (original.objects, original.chunks, original.cas_parts),
        (2, 3, 66)
    );
    assert_eq!(original.committed_end, capacity as u64);
    drop(store);

    let segment = dir.0.join(STORE_SEGMENT_FILE);
    let bytes = fs::read(&segment).unwrap();
    let plan = inspect(&dir.0, member, capacity, &[retired]).unwrap();
    assert_eq!(fs::read(&segment).unwrap(), bytes);
    // Test the two locks independently while the plan is still live.
    let probe = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&segment)
        .unwrap();
    assert!(matches!(
        probe.try_lock(),
        Err(fs::TryLockError::WouldBlock)
    ));
    assert!(
        redb::Database::builder()
            .open(dir.0.join(LARGE_INDEX_FILE))
            .is_err()
    );
    drop(plan);

    let reopened = open(&dir.0, capacity, true);
    assert_eq!(reopened.inventory_summary().unwrap(), original);
    check_large(&reopened, retired.0, &data);
    drop(reopened);

    assert_eq!(
        inspect(&dir.0, member, capacity, &[retired])
            .unwrap()
            .apply()
            .unwrap(),
        (1, (CHUNK + 1) as u64),
    );
    assert_eq!(fs::read(&segment).unwrap(), shared);
    let reopened = open(&dir.0, capacity, true);
    let summary = reopened.inventory_summary().unwrap();
    assert_eq!(
        (summary.objects, summary.chunks, summary.cas_parts),
        (1, 1, 1)
    );
    assert_eq!(summary.committed_end, CHUNK as u64);
    assert_eq!(reopened.member_id().unwrap(), Some(member));
    assert!(!reopened.contains(retired.0, retired.1).unwrap());
    assert_eq!(
        reopened.get(digest(&shared), CHUNK as u64).unwrap(),
        Some(shared.clone())
    );
    drop(reopened);

    assert_eq!(
        inspect(&dir.0, member, capacity, &[retired])
            .unwrap()
            .apply()
            .unwrap(),
        (0, 0),
    );
    assert_eq!(fs::read(&segment).unwrap(), shared);
    assert_eq!(
        open(&dir.0, capacity, true).inventory_summary().unwrap(),
        summary
    );
}

#[test]
fn large_retirement_wrong_pin_cannot_trim_and_stale_size_cannot_partially_apply() {
    let dir = Dir::new();
    let capacity = 4 * BLOCK;
    let kept = b"live owner bytes";
    let tail = b"selected tail";
    let mut store = open(&dir.0, capacity, false);
    let member = store.ensure_member_id().unwrap();
    for data in [kept.as_slice(), tail.as_slice()] {
        store.put(digest(data), data).unwrap();
    }
    let original = store.inventory_summary().unwrap();
    drop(store);

    let segment = dir.0.join(STORE_SEGMENT_FILE);
    let committed = [kept.as_slice(), tail.as_slice()].concat();
    let interrupted = [committed.as_slice(), b"unpublished suffix"].concat();
    let mut file = OpenOptions::new().append(true).open(&segment).unwrap();
    file.write_all(b"unpublished suffix").unwrap();
    file.sync_all().unwrap();
    drop(file);
    assert_eq!(fs::read(&segment).unwrap(), interrupted);

    let mut wrong = member;
    wrong[0] ^= 1;
    assert!(inspect(&dir.0, wrong, capacity, &[item(tail)]).is_err());
    assert_eq!(fs::read(&segment).unwrap(), interrupted);

    // A normal strict open with the original store identity subsequently
    // recovers the append tail. This demonstrates it was actually trimmable.
    let reopened = open(&dir.0, capacity, true);
    assert_eq!(fs::read(&segment).unwrap(), committed);
    assert_eq!(reopened.member_id().unwrap(), Some(member));
    assert_eq!(reopened.inventory_summary().unwrap(), original);
    drop(reopened);

    let mut selection = [item(kept), item(tail)];
    selection.sort_unstable();
    selection[1].1 += 1;
    assert!(
        inspect(&dir.0, member, capacity, &selection)
            .and_then(LargeRetirement::apply)
            .is_err()
    );
    assert_eq!(fs::read(&segment).unwrap(), committed);
    let reopened = open(&dir.0, capacity, true);
    assert_eq!(reopened.inventory_summary().unwrap(), original);
    for data in [kept.as_slice(), tail.as_slice()] {
        assert_eq!(
            reopened
                .get(digest(data), data.len() as u64)
                .unwrap()
                .as_deref(),
            Some(data)
        );
    }
}

#[test]
fn large_retirement_reopens_a_sparse_owner_and_reuses_a_full_budget_interior_gap() {
    let dir = Dir::new();
    let shared = vec![7; CHUNK];
    let victim = vec![11; CHUNK + BLOCK];
    let tail = vec![13; BLOCK];
    let capacity = shared.len() + victim.len() + tail.len();
    let segment = dir.0.join(STORE_SEGMENT_FILE);
    let mut store = open(&dir.0, capacity, false);
    let member = store.ensure_member_id().unwrap();
    for data in [&shared, &victim, &tail] {
        store.put(digest(data), data).unwrap();
    }
    assert_eq!(fs::metadata(&segment).unwrap().len(), capacity as u64);
    drop(store);

    let victim = item(&victim);
    assert_eq!(
        inspect(&dir.0, member, capacity, &[victim])
            .unwrap()
            .apply()
            .unwrap(),
        (1, 0),
        "a live tail must prevent trimming this interior hole",
    );

    let mut sparse = open(&dir.0, capacity, true);
    let summary = sparse.inventory_summary().unwrap();
    assert_eq!(
        (summary.objects, summary.chunks, summary.cas_parts),
        (2, 2, 2)
    );
    assert_eq!(summary.committed_end, capacity as u64);
    assert_eq!(sparse.member_id().unwrap(), Some(member));
    assert!(!sparse.contains(victim.0, victim.1).unwrap());

    let replacement = repeated(BLOCK);
    let blob = item(&replacement);
    sparse
        .put_large(blob.0, blob.1, Cursor::new(&replacement))
        .unwrap();
    assert_eq!(fs::metadata(&segment).unwrap().len(), capacity as u64);
    drop(sparse);

    let reopened = open(&dir.0, capacity, true);
    let summary = reopened.inventory_summary().unwrap();
    assert_eq!(
        (summary.objects, summary.chunks, summary.cas_parts),
        (3, 4, 67)
    );
    assert_eq!(summary.committed_end, capacity as u64);
    assert_eq!(reopened.member_id().unwrap(), Some(member));
    assert!(!reopened.contains(victim.0, victim.1).unwrap());
    check_large(&reopened, blob.0, &replacement);
    for data in [&shared, &tail] {
        assert_eq!(
            reopened
                .get(digest(data), data.len() as u64)
                .unwrap()
                .as_deref(),
            Some(data.as_slice())
        );
    }
    drop(reopened);

    // The sparse format still authenticates all live extents on open.
    OpenOptions::new()
        .write(true)
        .open(&segment)
        .unwrap()
        .write_all_at(&[8], 0)
        .unwrap();
    assert!(Store::open_large(&dir.0, capacity as u64, OBJECTS, PARTS, true).is_err());
    assert_eq!(fs::metadata(&segment).unwrap().len(), capacity as u64);
}

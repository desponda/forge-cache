use super::*;
use crate::store::{cas_dir::Dir, failed_sync};
use std::fs;

fn no_actions(_: &[u8]) -> io::Result<Vec<(Key, u64)>> {
    Err(corrupt())
}

#[test]
fn tracked_trim_preserves_shared_tail_and_keeps_interior_holes() {
    let dir = Dir::new();
    let open = || Store::open_existing(&dir.0, 2 << 20, 16, 16).unwrap();
    let mut store = Store::open(&dir.0, 2 << 20, 16, 16).unwrap();
    let hole = vec![2; 4096];
    let shared = vec![3; 256 << 10];
    let victim = [&shared[..], &shared, &[4; 4096]].concat();
    let tail = vec![5; 4096];
    for data in [&hole, &shared, &victim, &tail] {
        store.put(digest(data), data).unwrap();
    }
    let original = store.inventory_summary().unwrap();
    let segment = dir.0.join("payload.v1.seg");
    let before = fs::read(&segment).unwrap();
    assert_eq!(before, [&hole[..], &shared, &[4; 4096], &tail].concat());
    assert_eq!(
        store.trim_tracked_dedicated_cas().unwrap_err().kind(),
        ErrorKind::Unsupported
    );

    store.enable_ownership_with_actions(no_actions).unwrap();
    for data in [&hole, &victim, &tail] {
        assert!(store.remove_dedicated_cas(digest(data)).unwrap());
    }
    assert_eq!(fs::read(&segment).unwrap(), before);
    let reader = store.payload.reader().unwrap();
    assert_eq!(
        store.trim_tracked_dedicated_cas().unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(fs::read(&segment).unwrap(), before);
    drop(reader);

    assert_eq!(store.trim_tracked_dedicated_cas().unwrap(), 8192);
    assert_eq!(store.trim_tracked_dedicated_cas().unwrap(), 0);
    assert_eq!(fs::read(&segment).unwrap(), [&hole[..], &shared].concat());
    drop(store);

    let store = open();
    let audit = store.audit(None).unwrap();
    assert_eq!(audit.end, original.committed_end - 8192);
    assert_eq!(audit.indexed_bytes, shared.len() as u64);
    assert_eq!(
        store.get(digest(&shared), shared.len() as u64).unwrap(),
        Some(shared)
    );
    for data in [&hole, &victim, &tail] {
        assert!(!store.contains(digest(data), data.len() as u64).unwrap());
    }
}

#[test]
fn tracked_trim_refuses_same_count_extent_relocation_after_audit() {
    let dir = Dir::new();
    let mut store = Store::open(&dir.0, 64, 8, 16).unwrap();
    let live = b"keep";
    let tail = b"drop";
    store.put(digest(live), live).unwrap();
    store.put(digest(tail), tail).unwrap();
    store.enable_ownership_with_actions(no_actions).unwrap();
    assert!(store.remove_dedicated_cas(digest(tail)).unwrap());
    let path = dir.0.join("payload.v1.seg");

    // A changed CHUNKS row can still point at valid bytes beyond USAGE.
    // Neither the cached end nor the index row count would detect it.
    use std::os::unix::fs::FileExt;
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .write_all_at(live, 4)
        .unwrap();
    let tx = store.db.begin_write().unwrap();
    tx.open_table(CHUNKS)
        .unwrap()
        .insert(&digest(live), (4, 4))
        .unwrap();
    tx.commit().unwrap();

    assert_eq!(
        store.trim_tracked_dedicated_cas().unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(fs::read(path).unwrap(), b"keepkeep");
}

#[test]
fn tracked_trim_cannot_use_ownership_after_uncertain_removal() {
    let dir = Dir::new();
    let mut store = Store::open(&dir.0, 64, 8, 16).unwrap();
    store.put(digest(b"keep"), b"keep").unwrap();
    store.put(digest(b"drop"), b"drop").unwrap();
    let fault = failed_sync::inject(&mut store, &dir.0);
    store.enable_ownership_with_actions(no_actions).unwrap();

    fault.arm(2, failed_sync::Timing::After);
    assert!(store.remove_dedicated_cas(digest(b"drop")).is_err());
    assert!(fault.fired());
    assert!(store.trim_tracked_dedicated_cas().is_err());
    assert_eq!(fs::read(dir.0.join("payload.v1.seg")).unwrap(), b"keepdrop");
    drop(store);

    let mut store = Store::open_existing(&dir.0, 64, 8, 16).unwrap();
    assert!(!store.contains(digest(b"drop"), 4).unwrap());
    assert_eq!(
        store.trim_tracked_dedicated_cas().unwrap_err().kind(),
        ErrorKind::Unsupported
    );
    assert_eq!(store.trim().unwrap(), 4);
    assert_eq!(
        store.get(digest(b"keep"), 4).unwrap().as_deref(),
        Some(b"keep".as_slice())
    );
}

#[cfg(target_os = "linux")]
#[test]
fn tracked_trim_avoids_a_second_payload_scan() {
    fn read_chars() -> u64 {
        let io = fs::read_to_string("/proc/thread-self/io").unwrap();
        let (_, value) = io
            .lines()
            .find_map(|line| line.split_once("rchar:"))
            .unwrap();
        value.trim().parse().unwrap()
    }

    let survivor_len = 2 << 20;
    let mut state = 1u64;
    let survivor: Vec<_> = (0..survivor_len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    let measure = |trim: fn(&mut Store) -> io::Result<u64>| {
        let dir = Dir::new();
        let mut store = Store::open(&dir.0, 4 << 20, 8, 256).unwrap();
        store.put(digest(&survivor), &survivor).unwrap();
        store.put(digest(b"drop"), b"drop").unwrap();
        store.enable_ownership_with_actions(no_actions).unwrap();
        assert!(store.remove_dedicated_cas(digest(b"drop")).unwrap());

        let before = read_chars();
        assert_eq!(trim(&mut store).unwrap(), 4);
        let chars = read_chars() - before;
        assert_eq!(
            store
                .get(digest(&survivor), survivor_len)
                .unwrap()
                .as_deref(),
            Some(survivor.as_slice())
        );
        chars
    };

    let full = measure(Store::trim);
    let tracked = measure(Store::trim_tracked_dedicated_cas);
    assert!(
        full >= survivor_len && tracked < survivor_len / 16,
        "full rchar={full}, tracked rchar={tracked}"
    );
}

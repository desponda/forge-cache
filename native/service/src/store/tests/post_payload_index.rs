use super::*;
use failed_sync::inject_with_cache_size;
use std::{
    fs,
    sync::atomic::{AtomicUsize, Ordering::SeqCst},
};

const PRIOR: [&[u8]; 2] = [b"acknowledged first", b"acknowledged second"];
const RETRY: [&[u8]; 2] = [b"uncertain first", b"uncertain second"];
const ACTION: &[u8] = b"acknowledged action";

fn exact_objects(store: &Store, expected: [[u8; 32]; 2], data: [&[u8]; 2], present: bool) {
    for (key, bytes) in expected.into_iter().zip(data) {
        assert_eq!(
            store.get(key, bytes.len() as u64).unwrap().as_deref(),
            present.then_some(bytes)
        );
    }
}

#[test]
fn post_payload_index_write_error_fences_standard_owner_before_commit() {
    // Keep the acknowledgement ledger independent of index contents.
    let prior = PRIOR.map(digest);
    let retry = RETRY.map(digest);
    let action = digest(b"action key");
    let prefix = PRIOR.concat();
    let staged = [prefix.as_slice(), &RETRY.concat()].concat();
    let capacity = (staged.len() + ACTION.len()) as u64;
    let prior_end = prefix.len() as u64;
    let dir = Dir::new();
    let payload = dir.0.join("payload.v1.seg");
    let reopen = || Store::open_existing(&dir.0, capacity, 5, 5).unwrap();
    let mut store = Store::open(&dir.0, capacity, 5, 5).unwrap();
    let identity = store.ensure_member_id().unwrap();
    for (key, data) in prior.into_iter().zip(PRIOR) {
        store.put(key, data).unwrap();
    }
    store.put_action(action, 1, ACTION).unwrap();
    store.enable_occupancy().unwrap();
    assert_eq!(store.indexed_bytes, Some(prior_end));

    // With a zero write cache, allocating a new dirty page during admission
    // pushes an older dirty page to the backend before Store::commit.
    let fault = inject_with_cache_size(&mut store, &dir.0, 0);
    let notices = Arc::new(AtomicUsize::new(0));
    let signal = notices.clone();
    store.on_commit_failure(move || {
        signal.fetch_add(1, SeqCst);
    });
    let items = [(retry[0], RETRY[0]), (retry[1], RETRY[1])];
    let (_, syncs) = fault.io_counts();
    fault.arm_post_payload_write(&payload, staged.len() as u64);
    let error = store.put_batch(&items).unwrap_err();
    assert!(error.to_string().contains("injected redb write"), "{error}");
    assert!(fault.write_failed());
    assert_eq!(fault.io_counts().1, syncs);
    // Store::commit takes this cached count before attempting the commit.
    assert_eq!(
        store.indexed_bytes,
        Some(prior_end),
        "error reached Store::commit"
    );
    assert_eq!(fs::read(&payload).unwrap(), staged);

    assert_eq!(notices.load(SeqCst), 1, "store failed to request restart");
    assert!(store.get(prior[0], PRIOR[0].len() as u64).is_err());
    assert!(store.contains(retry[0], RETRY[0].len() as u64).is_err());
    assert!(store.get_action(action, 1).is_err());
    assert!(store.trim().is_err());
    assert!(store.put_batch(&items).is_err());
    assert_eq!(notices.load(SeqCst), 1);
    assert_eq!(fs::read(&payload).unwrap(), staged);
    drop(store);

    let mut store = reopen();
    assert_eq!(store.member_id().unwrap(), Some(identity));
    exact_objects(&store, prior, PRIOR, true);
    exact_objects(&store, retry, RETRY, false);
    assert_eq!(
        store.get_action(action, 1).unwrap().as_deref(),
        Some(ACTION)
    );
    let outcomes = store.put_batch(&items).unwrap();
    assert!(outcomes.iter().all(|result| {
        result
            .as_ref()
            .is_err_and(|error| error.kind() == ErrorKind::StorageFull)
    }));
    assert_eq!(store.trim().unwrap(), (staged.len() - prefix.len()) as u64);
    assert_eq!(store.trim().unwrap(), 0);
    assert_eq!(fs::read(&payload).unwrap(), prefix);
    assert!(store.put_batch(&items).unwrap().iter().all(Result::is_ok));
    drop(store);

    let store = reopen();
    exact_objects(&store, prior, PRIOR, true);
    exact_objects(&store, retry, RETRY, true);
    assert_eq!(
        store.get_action(action, 1).unwrap().as_deref(),
        Some(ACTION)
    );
    let audit = store.audit(None).unwrap();
    assert_eq!(
        (
            audit.parts,
            audit.end,
            audit.indexed_bytes,
            audit.actions,
            audit.action_bytes
        ),
        (
            4,
            staged.len() as u64,
            staged.len() as u64,
            1,
            ACTION.len() as u64
        )
    );
    assert_eq!(fs::read(&payload).unwrap(), staged);
}

#[test]
fn precommit_action_page_failure_preserves_previous_action_and_payload() {
    let dir = Dir::new();
    let payload = dir.0.join("payload.v1.seg");
    let prior = PRIOR.map(digest);
    let action = digest(b"action key");
    let replacement = b"replacement action";
    let physical = PRIOR.concat();
    let capacity = (physical.len() + ACTION.len().max(replacement.len())) as u64;
    let mut store = Store::open(&dir.0, capacity, 3, 3).unwrap();
    for (key, data) in prior.into_iter().zip(PRIOR) {
        store.put(key, data).unwrap();
    }
    store.put_action(action, 1, ACTION).unwrap();
    store.enable_ownership().unwrap();
    let fault = inject_with_cache_size(&mut store, &dir.0, 0);
    let notices = Arc::new(AtomicUsize::new(0));
    let signal = notices.clone();
    store.on_commit_failure(move || {
        signal.fetch_add(1, SeqCst);
    });

    assert_eq!(
        store.put(digest(b"wrong"), b"input").unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        store
            .put_action(digest(b"another action"), 2, b"full")
            .unwrap_err()
            .kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(notices.load(SeqCst), 0);
    exact_objects(&store, prior, PRIOR, true);

    let (_, syncs) = fault.io_counts();
    fault.arm_post_payload_write(&payload, physical.len() as u64);
    let error = store.put_action(action, 1, replacement).unwrap_err();
    assert!(error.to_string().contains("injected redb write"), "{error}");
    assert!(fault.write_failed());
    assert_eq!(fault.io_counts().1, syncs);
    assert!(store.owners.is_some(), "error reached Store::commit");
    assert_eq!(notices.load(SeqCst), 1);
    assert!(store.get_action(action, 1).is_err());
    assert!(store.put_action(action, 1, replacement).is_err());
    assert_eq!(notices.load(SeqCst), 1);
    drop(store);

    let mut store = Store::open_existing(&dir.0, capacity, 3, 3).unwrap();
    exact_objects(&store, prior, PRIOR, true);
    assert_eq!(
        store.get_action(action, 1).unwrap().as_deref(),
        Some(ACTION)
    );
    assert_eq!(store.trim().unwrap(), 0);
    store.put_action(action, 1, replacement).unwrap();
    drop(store);
    let store = Store::open_existing(&dir.0, capacity, 3, 3).unwrap();
    exact_objects(&store, prior, PRIOR, true);
    assert_eq!(
        store.get_action(action, 1).unwrap().as_deref(),
        Some(replacement.as_slice())
    );
    assert_eq!(fs::read(&payload).unwrap(), physical);
}

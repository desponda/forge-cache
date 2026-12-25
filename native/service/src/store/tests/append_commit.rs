use super::*;
use failed_sync::{Timing, inject};
use std::fs;

#[test]
fn lost_index_sync_reply_preserves_the_entire_multigroup_append() {
    const CHUNK: usize = 256 << 10;
    const PRIOR: &[u8] = b"previously acknowledged";
    const INCOMING_PARTS: usize = 17;
    const CAPACITY: u64 = (PRIOR.len() + INCOMING_PARTS * CHUNK) as u64;

    let dir = Dir::new();
    let path = dir.0.join("payload.v1.seg");
    let prior = digest(PRIOR);
    // These constant runs cut at the CDC maximum. Each has its own
    // digest, so the append needs 4 MiB and another full chunk.
    let incoming: Vec<_> = (31..48)
        .flat_map(|tag| std::iter::repeat_n(tag, CHUNK))
        .collect();
    let key = digest(&incoming);
    let mut store = Store::open(&dir.0, CAPACITY, 4, 32).unwrap();
    store.put(prior, PRIOR).unwrap();
    let fault = inject(&mut store, &dir.0);

    // Normal immediate CAS publication uses one redb sync. Lose its
    // acknowledgement after the real sync, with every payload group written.
    fault.arm(1, Timing::After);
    let error = store.put(key, &incoming).unwrap_err();
    assert!(
        error.to_string().contains("injected redb sync failure"),
        "{error}"
    );
    assert!(fault.fired());
    assert!(store.get(prior, PRIOR.len() as u64).is_err());
    assert!(store.contains(key, incoming.len() as u64).is_err());
    assert!(store.trim().is_err());
    drop(store);

    let expected = [PRIOR, incoming.as_slice()].concat();
    assert_eq!(fs::read(&path).unwrap(), expected);
    let mut store = Store::open_existing(&dir.0, CAPACITY, 4, 32).unwrap();
    assert_eq!(
        store.get(prior, PRIOR.len() as u64).unwrap().as_deref(),
        Some(PRIOR)
    );
    assert!(
        store.get(key, incoming.len() as u64).unwrap().as_deref() == Some(incoming.as_slice()),
        "recovered manifest does not cover both append windows"
    );
    let audit = store.audit(None).unwrap();
    assert_eq!(
        (audit.parts, audit.end),
        (1 + INCOMING_PARTS as u64, CAPACITY)
    );
    assert_eq!(store.trim().unwrap(), 0);
    store.put(key, &incoming).unwrap();
    assert_eq!(fs::read(path).unwrap(), expected);
}

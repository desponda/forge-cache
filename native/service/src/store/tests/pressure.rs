use super::*;
use failed_sync::{Timing, inject};

// A valid empty sibling forces the grouped path without consuming a slot,
// protecting a candidate, changing the queue, or adding payload bytes.
fn submit(
    db: &mut RetainingStore,
    key: Key,
    bytes: &[u8],
    padded: bool,
) -> io::Result<io::Result<()>> {
    let items = [(key, bytes), (digest(&[]), &[][..])];
    let mut replies = db.put_batch(&items[..=usize::from(padded)])?;
    assert_eq!(replies.len(), 1 + usize::from(padded));
    if padded {
        replies.pop().unwrap().unwrap();
    }
    Ok(replies.pop().unwrap())
}

#[test]
fn singleton_matches_grouped_admission_across_pressure_and_reopen() {
    let [a, b, c, d, e, f] = [1, 2, 3, 4, 5, 6].map(|i| vec![i; if i == 1 { 8192 } else { 4096 }]);
    let oversized = vec![7; (3 << 20) + 1];
    let replay = |padded| {
        let dir = Dir::new();
        let open = || Store::open(&dir.0, 12288, 8, 8).unwrap();
        let mut db = open()
            .into_retaining(|_| unreachable!(), RetentionPolicy::SecondChance)
            .unwrap();
        let monitor = db.monitor();
        let mut history = Vec::new();
        let full = vec![8; 16384];
        for (key, bytes, error) in [
            (digest(&a), &a, None),
            (digest(&b), &b, None),
            (digest(&b), &b, None),
            (digest(&c), &b, Some(ErrorKind::InvalidInput)),
            (digest(&c), &c, None), // replace A, leaving half its gap
            (digest(&d), &d, None), // consume the remaining cursor
            (digest(&e), &e, None), // replace B at the tail
            (digest(&f), &f, None), // rotate C and replace D
            (digest(&full), &full, Some(ErrorKind::StorageFull)),
        ] {
            if bytes == &f {
                assert_eq!(db.get(digest(&c), 4096).unwrap().as_ref(), Some(&c));
            }
            let result = submit(&mut db, key, bytes, padded).unwrap();
            assert_eq!(result.err().map(|e| e.kind()), error);
            let mut counts = monitor.snapshot();
            if padded {
                counts.stored -= history.len() as u64 + 1;
            }
            history.push((counts, db.grouping_budget()));
        }
        let before = monitor.snapshot();
        let err = submit(&mut db, digest(&oversized), &oversized, padded).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
        assert_eq!(monitor.snapshot(), before);
        assert!(!db.requires_reopen());
        drop(db);

        let db = open();
        for (bytes, present) in [
            (&a, false),
            (&b, false),
            (&c, true),
            (&d, false),
            (&e, true),
            (&f, true),
        ] {
            let got = db.get(digest(bytes), bytes.len() as u64).unwrap();
            assert!(got.as_ref() == present.then_some(bytes));
        }
        assert_eq!(db.audit(None).unwrap().parts, 3);
        assert!(std::fs::read(dir.0.join("payload.v1.seg")).unwrap() == [&c[..], &f, &e].concat());
        history
    };
    let history = replay(false);
    assert_eq!(history, replay(true));
    let (counts, budget) = history.last().unwrap();
    assert_eq!((counts.stored, counts.invalid, counts.full), (4, 1, 1));
    assert_eq!(
        (counts.gap, counts.tail, counts.rotations, *budget),
        (2, 1, 1, 0)
    );
}

#[test]
fn full_prefix_cannot_hide_a_corrupt_later_reused_chunk() {
    use std::os::unix::fs::FileExt;
    let old = vec![7; 256 << 10];
    let incoming = [vec![8; old.len()], old.clone()].concat();
    for padded in [false, true] {
        let dir = Dir::new();
        let mut store = Store::open(&dir.0, old.len() as u64, 4, 8).unwrap();
        store.put(digest(&old), &old).unwrap();
        let mut db = store
            .into_retaining(|_| unreachable!(), RetentionPolicy::Fifo)
            .unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(dir.0.join("payload.v1.seg"))
            .unwrap()
            .write_all_at(&[0], 0)
            .unwrap();
        let err = submit(&mut db, digest(&incoming), &incoming, padded).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert!(!db.requires_reopen());
        assert_eq!(db.monitor().snapshot(), RetentionCounters::default());
        assert!(db.store().contains(digest(&old), old.len() as u64).unwrap());
    }
}

#[test]
fn failed_replacement_sync_fences_both_paths_without_counting_the_flush() {
    for padded in [false, true] {
        for nth in [1, 3] {
            let dir = Dir::new();
            let open = || Store::open(&dir.0, 4096, 4, 4).unwrap();
            let mut store = open();
            let old = [1; 4096];
            let new = [2; 4096];
            store.put(digest(&old), &old).unwrap();
            let fault = inject(&mut store, &dir.0);
            let mut db = store
                .into_retaining(|_| unreachable!(), RetentionPolicy::Fifo)
                .unwrap();
            fault.arm(nth, Timing::Before);
            let err = submit(&mut db, digest(&new), &new, padded).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Other);
            assert!(fault.fired() && db.requires_reopen());
            assert!(db.put(digest(&new), &new).is_err());
            assert_eq!(db.monitor().snapshot(), RetentionCounters::default());
            drop(db);
            let db = open();
            // The two commits can independently leave an unpublished replacement.
            let absent = if nth == 1 { &new } else { &old };
            assert!(db.get(digest(absent), 4096).unwrap().is_none());
            db.audit(None).unwrap();
        }
    }
}

#[test]
fn successful_gap_retry_does_not_mask_a_refused_sibling() {
    let dir = Dir::new();
    let open = || Store::open(&dir.0, 8192, 8, 8).unwrap();
    let mut store = open();
    let [a, b, c, d] = [1, 2, 3, 4].map(|n| [n; 4096]);
    store.put(digest(&a), &a).unwrap();
    store.put(digest(&b), &b).unwrap();
    store
        .enable_ownership_with_actions(|_| unreachable!())
        .unwrap();
    assert_eq!(store.evict_for_gap(digest(&a), 4096).unwrap(), Some(4096));
    drop(store);

    let mut db = open()
        .into_retaining(|_| unreachable!(), RetentionPolicy::Fifo)
        .unwrap();
    let replies = db.put_batch(&[(digest(&c), &c), (digest(&d), &d)]).unwrap();
    assert!(replies[0].is_ok());
    assert_eq!(
        replies[1].as_ref().unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    let counts = db.monitor().snapshot();
    assert_eq!(
        (counts.stored, counts.full, counts.gap, counts.tail),
        (1, 1, 0, 0)
    );
    assert_eq!(db.grouping_budget(), 0);
}

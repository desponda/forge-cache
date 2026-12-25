//! Count existing-object verification calls during one admission.

use super::*;
use std::{cell::Cell, fs::OpenOptions, os::unix::fs::FileExt};

thread_local! {
    static EXISTING_READS: Cell<usize> = const { Cell::new(0) };
}

impl Store {
    pub(in crate::store) fn record_existing_read(&self) {
        EXISTING_READS.set(EXISTING_READS.get() + 1);
    }
}

#[test]
fn prepared_singletons_move_input_hashing_and_verify_each_stored_duplicate() {
    for size in [4 << 10, 128 << 10] {
        let dir = Dir::new();
        let bytes = vec![7; size];
        let key = digest(&bytes);
        let mut wrong = bytes.clone();
        wrong[0] ^= 1;
        let mut store = Store::open(&dir.0, size as u64, 1, 8).unwrap();
        store.put(key, &bytes).unwrap();
        let segment = dir.0.join("payload.v1.seg");
        let mut invalid = BatchInput::new(key, wrong);
        invalid.prevalidate();
        let prepared = || {
            let mut input = BatchInput::new(key, bytes.clone());
            input.prevalidate();
            input
        };

        EXISTING_READS.set(0);
        let before = store.input_work.snapshot();
        store.put(key, &bytes).unwrap();
        let legacy = store.input_work.snapshot();
        assert_eq!(legacy[2] - before[2], size);
        for _ in 0..2 {
            store.put_input(&prepared()).unwrap();
        }
        assert_eq!(store.input_work.snapshot(), legacy);
        assert_eq!(EXISTING_READS.get(), 3);

        store.set_min_free_bytes(u64::MAX);
        assert_eq!(
            store.put_input(&invalid).unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        store.set_min_free_bytes(0);
        let file = OpenOptions::new().write(true).open(&segment).unwrap();
        file.write_all_at(&[8], 0).unwrap();
        file.sync_data().unwrap();
        assert_eq!(
            store.put_input(&invalid).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(EXISTING_READS.get(), 3);
        assert_eq!(
            store.put_input(&prepared()).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(EXISTING_READS.get(), 4);
        assert_eq!(store.input_work.snapshot(), legacy);
        assert_eq!(file.metadata().unwrap().len(), size as u64);
    }
}

#[test]
fn repeated_existing_items_load_once_per_key_and_validate_every_input() {
    const REPEATS: usize = 12;
    let dir = Dir::new();
    let mut store = Store::open(&dir.0, 1 << 20, 3, 16).unwrap();
    let resident = vec![7; 128 << 10];
    let mut invalid = resident.clone();
    invalid[0] ^= 1;
    let known = digest(&resident);
    let other = (digest(b"another resident"), &b"another resident"[..]);
    let fresh = (digest(b"fresh"), &b"fresh"[..]);
    let refused = (digest(b"no slots"), &b"no slots"[..]);
    store.put(known, &resident).unwrap();
    store.put(other.0, other.1).unwrap();

    let duplicate = (known, resident.as_slice());
    let mut items = vec![
        (known, invalid.as_slice()),
        duplicate,
        (known, invalid.as_slice()),
        (known, &resident[..resident.len() - 1]),
        other,
        fresh,
        refused,
        fresh,
        refused,
        other,
    ];
    items.extend(std::iter::repeat_n(duplicate, REPEATS));
    EXISTING_READS.set(0);
    let before = store.input_work.snapshot()[2];
    let result = store
        .put_batch(&items)
        .unwrap()
        .into_iter()
        .map(|outcome| outcome.map_err(|error| error.kind()))
        .collect::<Vec<_>>();
    let mut expected = vec![
        Err(ErrorKind::InvalidInput),
        Ok(()),
        Err(ErrorKind::InvalidInput),
        Err(ErrorKind::InvalidInput),
        Ok(()),
        Ok(()),
        Err(ErrorKind::StorageFull),
        Ok(()),
        Err(ErrorKind::StorageFull),
        Ok(()),
    ];
    expected.extend(std::iter::repeat_n(Ok(()), REPEATS));
    assert_eq!(result, expected);
    assert_eq!(EXISTING_READS.get(), 2);
    assert_eq!(
        store.input_work.snapshot()[2] - before,
        items.iter().map(|(_, input)| input.len()).sum::<usize>()
    );
    assert_eq!(
        store.get(known, resident.len() as u64).unwrap().as_deref(),
        Some(resident.as_slice())
    );
    assert_eq!(
        store.get(fresh.0, fresh.1.len() as u64).unwrap().as_deref(),
        Some(fresh.1)
    );
    assert!(!store.contains(refused.0, refused.1.len() as u64).unwrap());
}

#[test]
fn later_batch_rechecks_damage_and_does_not_publish_earlier_staged_items() {
    let dir = Dir::new();
    let mut store = Store::open(&dir.0, 4096, 8, 16).unwrap();
    let resident = &b"original payload"[..];
    let key = digest(resident);
    store.put(key, resident).unwrap();
    let duplicate = (key, resident);
    EXISTING_READS.set(0);
    let replies = store.put_batch(&[duplicate, duplicate]).unwrap();
    assert!(replies.iter().all(Result::is_ok));
    assert_eq!(EXISTING_READS.get(), 1);

    // Change the only committed extent between batches while keeping the
    // index and the in-memory Store in place.
    let path = dir.0.join("payload.v1.seg");
    let file = OpenOptions::new().write(true).open(&path).unwrap();
    file.write_all_at(&[resident[0] ^ 1], 0).unwrap();
    file.sync_data().unwrap();
    let damaged = std::fs::read(&path).unwrap();
    let fresh = (digest(b"earlier staged item"), &b"earlier staged item"[..]);
    EXISTING_READS.set(0);
    let error = store.put_batch(&[fresh, duplicate, duplicate]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(EXISTING_READS.get(), 1);
    assert!(!store.contains(fresh.0, fresh.1.len() as u64).unwrap());
    assert_eq!(std::fs::read(&path).unwrap(), damaged);
}

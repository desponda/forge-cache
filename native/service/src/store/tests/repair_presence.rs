use super::{cas_dir::Dir, debt::REPAIRS, *};

type Item = (Key, u64);

fn key(id: u32) -> Key {
    let mut key = [0x3d; 32];
    key[..4].copy_from_slice(&id.to_be_bytes());
    key
}

fn open(dir: &Dir, existing: bool) -> Store {
    Store::open_large_authority(&dir.0, 1024, 4, 8, existing).unwrap()
}

fn assert_unrecorded(store: &Store, input: Vec<Item>, mut expected: Vec<Item>) {
    let mut actual = store.unrecorded_repairs(input).unwrap();
    // Order is unspecified. Preserve multiplicity so this also catches
    // dropping an unrecorded duplicate or filtering every size of a key.
    actual.sort_unstable();
    expected.sort_unstable();
    assert_eq!(actual, expected);
}

#[test]
fn repair_presence_empty_table_preserves_every_requested_pair() {
    let dir = Dir::new();
    let mut store = open(&dir, false);
    let a = (key(1), 41);
    let b = (key(2), 128 << 20);
    let empty = (digest(b""), 0);
    let input = vec![a, b, (a.0, 42), empty, a];

    assert_unrecorded(&store, Vec::new(), Vec::new());
    assert_unrecorded(&store, input.clone(), input.clone());
    assert!(matches!(
        store.db.begin_read().unwrap().open_table(REPAIRS),
        Err(redb::TableError::TableDoesNotExist(_))
    ));
    assert!(store.pending_repairs(None).unwrap().is_empty());

    // Exercise a persisted table with zero entries as well as no table.
    store.queue_repairs(&[a]).unwrap();
    store.complete_repairs(&[a]).unwrap();
    assert_unrecorded(&store, input.clone(), input);
    assert!(store.pending_repairs(None).unwrap().is_empty());
    assert!(!store.repair_pending(a.0, a.1).unwrap());
}

#[test]
fn repair_presence_follows_exact_durable_rows_and_retirements() {
    let dir = Dir::new();
    let mut store = open(&dir, false);
    let small = (key(1), 97);
    let boundary = (key(2), 16 << 20);
    let over = (key(3), (16 << 20) + 1);
    let middle = (key(4), 64 << 20);
    let max = (key(5), 128 << 20);
    let empty = (digest(b""), 0);
    let novel = (key(6), over.1);
    let wrong_middle = (middle.0, middle.1 - 1);
    let wrong_max = (max.0, max.1 + 1);
    let original = [small, boundary, over, middle, max, empty];

    store.queue_repairs(&original).unwrap();
    let before = store.pending_repairs(None).unwrap();
    let input = vec![
        max,
        wrong_middle,
        empty,
        small,
        wrong_max,
        boundary,
        novel,
        over,
        max,
        middle,
        novel,
        wrong_middle,
    ];
    let unrecorded = vec![wrong_middle, wrong_max, novel, novel, wrong_middle];
    assert_unrecorded(&store, input.clone(), unrecorded.clone());
    assert_eq!(store.pending_repairs(None).unwrap(), before);
    assert!(store.repair_pending(middle.0, middle.1).unwrap());
    assert!(
        !store
            .repair_pending(wrong_middle.0, wrong_middle.1)
            .unwrap()
    );
    assert!(!store.repair_pending(novel.0, novel.1).unwrap());

    let error = store.complete_repairs(&[small, wrong_middle]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert_eq!(store.pending_repairs(None).unwrap(), before);
    assert_unrecorded(&store, input.clone(), unrecorded);

    store.complete_repairs(&[small, max]).unwrap();
    store.queue_repairs(&[novel]).unwrap();
    drop(store);

    let store = open(&dir, true);
    assert_unrecorded(
        &store,
        input,
        vec![wrong_middle, wrong_max, small, max, max, wrong_middle],
    );
    let mut remaining = vec![boundary, over, middle, empty, novel];
    remaining.sort_unstable();
    assert_eq!(store.pending_repairs(None).unwrap(), remaining);
    assert!(!store.repair_pending(max.0, max.1).unwrap());
    assert!(store.repair_pending(novel.0, novel.1).unwrap());
    assert_eq!(store.payload.len(), 0, "ledger operations appended payload");
}

#[test]
fn repair_presence_caps_raw_queries_at_4096() {
    let dir = Dir::new();
    let mut store = open(&dir, false);
    let recorded: Vec<_> = (0..4096).map(|id| (key(id), 17)).collect();
    let at_limit = vec![recorded[0]; 4096];
    let above_limit = vec![recorded[0]; 4097];

    assert_unrecorded(&store, at_limit.clone(), at_limit.clone());
    assert_eq!(
        store
            .unrecorded_repairs(above_limit.clone())
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );

    store.queue_repairs(&recorded).unwrap();
    assert_unrecorded(&store, at_limit, Vec::new());
    let mut mixed = Vec::with_capacity(4096);
    let mut absent = Vec::with_capacity(2048);
    for id in (2048..4096).rev() {
        mixed.push((key(id), 17));
        let missing = (key(id + 2048), 17);
        mixed.push(missing);
        absent.push(missing);
    }
    assert_unrecorded(&store, mixed, absent);
    assert_eq!(
        store.unrecorded_repairs(above_limit).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        store.pending_repairs(Some(key(4093))).unwrap(),
        recorded[4094..]
    );
}

#[test]
fn repair_presence_rejects_corrupt_requested_rows_even_for_a_wrong_size() {
    let dir = Dir::new();
    let mut store = open(&dir, false);
    let healthy = (key(1), 53);
    let corrupt = (key(2), 128 << 20);
    let novel = (key(3), 71);
    store.queue_repairs(&[healthy, corrupt]).unwrap();

    let row = (corrupt.1, [0u8; 32]);
    let oversized = (key(4), corrupt.1 + 1);
    // A matching seal alone cannot legalize a size beyond the large policy.
    let oversized_seal: Key = Sha256::new()
        .chain_update(b"forge-repair-v1\0")
        .chain_update(oversized.0)
        .chain_update(oversized.1.to_be_bytes())
        .finalize()
        .into();
    let tx = store.db.begin_write().unwrap();
    {
        let mut table = tx.open_table(REPAIRS).unwrap();
        table.insert(&corrupt.0, (row.0, &row.1)).unwrap();
        table
            .insert(&oversized.0, (oversized.1, &oversized_seal))
            .unwrap();
    }
    tx.commit().unwrap();
    // Targeted lookup still checks only the requested keys. A whole-ledger
    // audit is separate and would see the untouched corrupt row.
    assert_unrecorded(&store, vec![healthy, novel], vec![novel]);
    for requested in [corrupt, (corrupt.0, corrupt.1 - 1), oversized] {
        let error = store
            .unrecorded_repairs(vec![novel, healthy, requested])
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(
            store
                .repair_pending(requested.0, requested.1)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
    }
    assert!(store.repair_pending(healthy.0, healthy.1).unwrap());
    assert!(!store.repair_pending(novel.0, novel.1).unwrap());

    let tx = store.db.begin_read().unwrap();
    let table = tx.open_table(REPAIRS).unwrap();
    let record = table.get(&corrupt.0).unwrap().unwrap();
    let (size, seal) = record.value();
    assert_eq!((size, *seal), row, "lookup changed the damaged record");
    assert_eq!(table.len().unwrap(), 3);
}

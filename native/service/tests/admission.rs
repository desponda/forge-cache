#![cfg(target_os = "linux")]

use forge_service::store::{Placement, Store};
use sha2::{Digest, Sha256};
use std::io::ErrorKind;

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

fn key(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

fn expect(db: &Store, bytes: &[u8], present: bool) {
    let result = db.get(key(bytes), bytes.len() as u64).unwrap();
    assert!(result.as_deref() == present.then_some(bytes));
}

fn forbidden() -> impl Iterator<Item = [u8; 32]> {
    std::iter::from_fn(|| panic!("unexpected candidate lookup"))
}

#[test]
fn append_duplicate_invalid_and_existing_gap_never_consume_candidates() {
    let dir = cas_dir::Dir::new();
    let mut db = Store::open(&dir.0, 8192, 2, 2).unwrap();
    db.enable_ownership_with_actions(|_| unreachable!())
        .unwrap();
    let [a, b, c] = [1, 2, 3].map(|id| vec![id; 4096]);
    let store = |db: &mut Store, data: &[u8]| {
        assert_eq!(
            db.put_with_reclamation(key(data), data, forbidden())
                .unwrap(),
            Placement::Stored
        );
    };
    store(&mut db, &a);
    store(&mut db, &b);
    store(&mut db, &b);
    let error = db
        .put_with_reclamation(key(&a), &c, forbidden())
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    expect(&db, &a, true);
    assert_eq!(db.evict_for_gap(key(&a), 4096).unwrap(), Some(4096));
    store(&mut db, &c);
    expect(&db, &a, false);
    expect(&db, &b, true);
    expect(&db, &c, true);
}

#[test]
fn four_candidate_budget_counts_misses_and_protected_objects() {
    let dir = cas_dir::Dir::new();
    let open = || Store::open(&dir.0, 8192 + 32, 3, 3).unwrap();
    let mut db = open();
    db.enable_ownership_with_actions(|digest| Ok(vec![(digest.try_into().unwrap(), 4096)]))
        .unwrap();
    let [a, b, c] = [1, 2, 3].map(|id| vec![id; 4096]);
    db.put(key(&a), &a).unwrap();
    db.put(key(&b), &b).unwrap();
    let action = key(b"action");
    db.put_action(action, 6, &key(&a)).unwrap();

    let refused = [key(&a), key(b"x"), key(b"y"), key(b"z")];
    assert_eq!(
        db.put_with_reclamation(key(&c), &c, refused.into_iter().chain(forbidden()))
            .unwrap(),
        Placement::Full
    );
    expect(&db, &a, true);
    expect(&db, &b, true);
    expect(&db, &c, false);
    let fourth = [key(&a), key(b"x"), key(b"y"), key(&b)];
    assert_eq!(
        db.put_with_reclamation(key(&c), &c, fourth).unwrap(),
        Placement::Tail(key(&b))
    );
    drop(db);
    let db = open();
    assert_eq!(db.get_action(action, 6).unwrap().unwrap(), key(&a));
    expect(&db, &a, true);
    expect(&db, &b, false);
    expect(&db, &c, true);
    db.audit(None).unwrap();
}

const CHUNK: usize = 256 << 10;

#[test]
fn candidate_must_cover_missing_chunks_after_removing_its_last_references() {
    let [a, b, survivor] = [7, 8, 9].map(|id| vec![id; CHUNK]);
    let victim = a.repeat(2);
    let loses_a = [&a[..], &b].concat();
    let fits = [&survivor[..], &b, &b].concat();
    for tail in [false, true] {
        let dir = cas_dir::Dir::new();
        let open = || Store::open(&dir.0, (2 * CHUNK) as u64, 2, 4).unwrap();
        let mut db = open();
        db.enable_ownership_with_actions(|_| unreachable!())
            .unwrap();
        let mut inputs = [&victim, &survivor];
        if tail {
            inputs.reverse();
        }
        for data in inputs {
            db.put(key(data), data).unwrap();
        }
        // A appears twice in the victim. Losing both references makes A and B
        // missing, but this eviction would release only one physical chunk.
        let replace = |db: &mut Store, data: &[u8]| {
            db.put_with_reclamation(key(data), data, [key(&victim)])
                .unwrap()
        };
        assert_eq!(replace(&mut db, &loses_a), Placement::Full);
        expect(&db, &victim, true);
        expect(&db, &loses_a, false);

        // The survivor stays live. Repeated B consumes one chunk and two parts.
        let expected = if tail {
            Placement::Tail(key(&victim))
        } else {
            Placement::Gap(key(&victim))
        };
        assert_eq!(replace(&mut db, &fits), expected);
        drop(db);
        let db = open();
        expect(&db, &victim, false);
        expect(&db, &fits, true);
        expect(&db, &survivor, true);
        let audit = db.audit(None).unwrap();
        assert_eq!((audit.parts, audit.end), (4, (2 * CHUNK) as u64));
    }
}

#[test]
fn metadata_pressure_and_replacement_limits_leave_the_victim_intact() {
    let [a, b] = [7, 8].map(|id| vec![id; CHUNK]);
    // The incoming object needs only one new chunk, regardless of repetitions.
    for (blocks, objects, parts, copies) in [
        (2, 1, 32, 1),  // object quota only
        (2, 2, 1, 1),   // ordered reference quota only
        (1, 2, 2, 3),   // still exceeds the part quota after replacement
        (1, 2, 32, 17), // logical input exceeds 4 MiB
    ] {
        let dir = cas_dir::Dir::new();
        let mut db = Store::open(&dir.0, blocks * CHUNK as u64, objects, parts).unwrap();
        db.enable_ownership_with_actions(|_| unreachable!())
            .unwrap();
        db.put(key(&a), &a).unwrap();
        let input = b.repeat(copies);
        assert_eq!(
            db.put_with_reclamation(key(&input), &input, [key(&a)])
                .unwrap(),
            Placement::Full
        );
        expect(&db, &a, true);
        expect(&db, &input, false);
        assert_eq!(db.audit(None).unwrap().parts, 1);
    }
}

#[test]
fn losing_shared_input_crosses_the_group_limit_before_removal() {
    // CDC v1 minimum-boundary vector. The victim is the only owner of
    // chunk zero. There is enough physical space for all 65 after removal.
    let short = |id: u8| {
        let mut part = vec![id; 16384];
        part.extend([104, 108]);
        part
    };
    let victim: Vec<_> = std::iter::once(0).chain(100..165).flat_map(short).collect();
    let incoming: Vec<_> = (0..65).flat_map(short).collect();
    let dir = cas_dir::Dir::new();
    let mut db = Store::open(&dir.0, victim.len() as u64, 2, 128).unwrap();
    db.put(key(&victim), &victim).unwrap();
    assert_eq!(
        db.put_with_reclamation(key(&incoming), &incoming, forbidden())
            .unwrap_err()
            .kind(),
        ErrorKind::Unsupported
    );
    db.enable_ownership_with_actions(|_| unreachable!())
        .unwrap();
    assert_eq!(db.audit(None).unwrap().parts, 66);
    let replace = |db: &mut Store, bytes: &[u8]| {
        db.put_with_reclamation(key(bytes), bytes, [key(&victim)])
            .unwrap()
    };
    assert_eq!(replace(&mut db, &incoming), Placement::Full);
    expect(&db, &victim, true);
    let fits = &incoming[..64 * 16386];
    assert_eq!(replace(&mut db, fits), Placement::Tail(key(&victim)));
    expect(&db, fits, true);
    assert_eq!(db.audit(None).unwrap().parts, 64);
}

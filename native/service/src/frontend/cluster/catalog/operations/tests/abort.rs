//! An aborted append retires only its candidate owners. Its publication
//! fence remains different from both the preceding and the next prepare.
use super::*;
use crate::frontend::cluster::catalog::routes::Routes;

const APPEND_A: [u16; 3] = [4, 5, 6];
const PINS_A: [[u8; 32]; 3] = [[4; 32], [5; 32], [6; 32]];
const APPEND_B: [u16; 3] = [7, 8, 9];
const PINS_B: [[u8; 32]; 3] = [[7; 32], [8; 32], [9; 32]];
const REPLACEMENT_PINS: [[u8; 32]; 3] = [[17; 32], [18; 32], [19; 32]];

fn write(fixture: &Fixture, routes: &Routes) -> Entry {
    let mut ledger = fixture.ledger();
    ledger.write([put(CONFIG, routes.encode(&fixture.catalog.base).unwrap())]);
    ledger.rows[CONFIG].clone()
}

fn current(catalog: &Catalog, expected: &Members, aborts: u64) {
    let installed = catalog.installed().unwrap().unwrap();
    let routes = &installed.routes;
    assert_eq!(routes.current.generation, expected.generation);
    assert_eq!(routes.current.added, expected.added);
    assert_eq!(routes.current.ids, expected.ids);
    assert_eq!(routes.aborts, aborts);
    assert!(
        routes.next.is_none(),
        "aborted pending pins are still cached"
    );
}

#[tokio::test]
async fn abort_and_identical_reprepare_keep_distinct_fences() {
    let fixture = Fixture::start([0; 3]).await;
    let catalog = &fixture.catalog;
    catalog.ready().await.unwrap();
    let initial = catalog.installed().unwrap().unwrap();
    let pending = initial
        .routes
        .begin(&catalog.base, APPEND_A, PINS_A, 2)
        .unwrap();
    let first = write(&fixture, &pending);
    assert_eq!(first.version, 2);
    catalog.ready().await.unwrap();

    // The admitting writer initially sees the old prepare. Change CONFIG
    // immediately before its transaction compares and publishes the receipt.
    let aborted = pending.abort().unwrap();
    let aborted_bytes = aborted.encode(&catalog.base).unwrap();
    assert_ne!(aborted_bytes, initial.bytes);
    assert_ne!(aborted_bytes, first.value);
    fixture.fault(Fault::Concurrent(vec![put(CONFIG, aborted_bytes.clone())]));
    assert!(
        !catalog
            .publish_at(&[FIRST], Some(first.revision))
            .await
            .unwrap()
    );

    let stopped = fixture.ledger().rows[CONFIG].clone();
    assert_eq!((stopped.created, stopped.version), (initial.origin, 3));
    assert!(stopped.revision > first.revision);
    assert_eq!(stopped.value, aborted_bytes);
    assert_eq!(
        catalog.installed().unwrap().unwrap().revision,
        stopped.revision
    );
    current(catalog, &catalog.base.members, 1);
    {
        let ledger = fixture.ledger();
        assert_eq!(ledger.calls.writes.iter().sum::<usize>(), 1);
        assert_eq!(ledger.calls.committed, 0);
        assert!(!ledger.rows.contains_key(&object(FIRST)));
        ledger.assert_accounting([0; 3]);
    }

    // The aborted active layout can still publish on a fresh admission.
    assert!(
        catalog
            .publish_at(&[FIRST], Some(stopped.revision))
            .await
            .unwrap()
    );
    let again = aborted.begin(&catalog.base, APPEND_A, PINS_A, 2).unwrap();
    let second = write(&fixture, &again);
    assert_eq!((second.created, second.version), (initial.origin, 4));
    assert!(second.revision > stopped.revision);
    assert_ne!(second.value, first.value);
    assert_ne!(second.value, stopped.value);

    // The candidate topology is byte-for-byte the same at the membership
    // level. Neither evidence from that older prepare nor the intervening
    // steady state is evidence for this new prepare.
    catalog.ready().await.unwrap();
    let fresh = catalog.installed().unwrap().unwrap();
    assert_eq!(fresh.revision, second.revision);
    assert_eq!(fresh.routes.aborts, 1);
    let old_next = pending.next.as_ref().unwrap();
    let new_next = fresh.routes.next.as_ref().unwrap();
    assert_eq!(fresh.routes.current.generation, 1);
    assert_eq!(
        (new_next.generation, &new_next.added, &new_next.ids),
        (old_next.generation, &old_next.added, &old_next.ids)
    );
    for stale in [initial.revision, first.revision, stopped.revision] {
        assert!(!catalog.publish_at(&[SECOND], Some(stale)).await.unwrap());
    }
    let cold = Catalog::new(&catalog.base).unwrap();
    cold.ready().await.unwrap();
    assert_eq!(cold.installed().unwrap().unwrap().revision, second.revision);
    assert!(
        !cold
            .publish_at(&[SECOND], Some(first.revision))
            .await
            .unwrap()
    );

    let ledger = fixture.ledger();
    assert_eq!(ledger.calls.committed, 1);
    assert!(!ledger.rows.contains_key(&object(SECOND)));
    ledger.assert_accounting([1, 0, 0]);
}

#[tokio::test]
async fn abort_preserves_committed_pins_and_retires_only_pending_pins() {
    let fixture = Fixture::start([0; 3]).await;
    let catalog = &fixture.catalog;
    catalog.ready().await.unwrap();
    let initial = catalog.installed().unwrap().unwrap();
    let first = initial
        .routes
        .begin(&catalog.base, APPEND_A, PINS_A, 3)
        .unwrap();
    write(&fixture, &first);
    let committed = first.finish().unwrap();
    let committed_row = write(&fixture, &committed);
    assert_eq!(committed_row.version, 3);
    catalog.ready().await.unwrap();
    current(catalog, &committed.current, 0);

    let pending = committed.begin(&catalog.base, APPEND_B, PINS_B, 5).unwrap();
    let retiring = write(&fixture, &pending);
    assert_eq!(retiring.version, 4);
    catalog.ready().await.unwrap();
    let aborted = pending.abort().unwrap();
    let stopped = write(&fixture, &aborted);
    assert_eq!((stopped.created, stopped.version), (initial.origin, 5));
    assert!(stopped.revision > retiring.revision);
    assert_ne!(stopped.value, committed_row.value);

    // A malformed abort retains the base pins but replaces an already
    // committed appended pin. Even valid encoding and version cannot make
    // this a successor of the router's known route.
    let mut forged = pending.abort().unwrap();
    forged.current.ids[3] = [101; 32];
    let mut bad = stopped.clone();
    bad.value = forged.encode(&catalog.base).unwrap();
    assert!(catalog.install(bad, initial.origin).is_err());
    assert_eq!(
        catalog.installed().unwrap().unwrap().revision,
        retiring.revision
    );

    catalog.ready().await.unwrap();
    current(catalog, &committed.current, 1);
    // A delayed read may retain its own epoch for fencing, but it must
    // never reinstall the retired prepare over the newer steady route.
    let _ = catalog.install(retiring.clone(), initial.origin);
    current(catalog, &committed.current, 1);
    assert_eq!(
        catalog.installed().unwrap().unwrap().revision,
        stopped.revision
    );
    assert!(
        !catalog
            .publish_at(&[FIRST], Some(retiring.revision))
            .await
            .unwrap()
    );

    let cold = Catalog::new(&catalog.base).unwrap();
    cold.ready().await.unwrap();
    current(&cold, &committed.current, 1);
    assert!(
        !cold
            .publish_at(&[FIRST], Some(retiring.revision))
            .await
            .unwrap()
    );

    // An abandoned candidate does not reserve its pins forever. Reuse its
    // ports with a newly pinned triple, continuing the same active history.
    let replacement = aborted
        .begin(&catalog.base, APPEND_B, REPLACEMENT_PINS, 5)
        .unwrap();
    let next = write(&fixture, &replacement);
    assert_eq!(next.version, 6);
    cold.ready().await.unwrap();
    let installed = cold.installed().unwrap().unwrap();
    assert_eq!(installed.routes.aborts, 1);
    let active = &installed.routes.current;
    let candidate = installed.routes.next.as_ref().unwrap();
    assert_eq!(active.ids, committed.current.ids);
    assert_eq!(active.added, [(APPEND_A, 3)]);
    assert_eq!(candidate.ids[active.ids.len()..], REPLACEMENT_PINS);
    assert_eq!(candidate.added, [(APPEND_A, 3), (APPEND_B, 5)]);
    assert!(
        !cold
            .publish_at(&[FIRST], Some(retiring.revision))
            .await
            .unwrap()
    );

    let ledger = fixture.ledger();
    assert_eq!(ledger.calls.committed, 0);
    ledger.assert_accounting([0; 3]);
}

#[tokio::test]
async fn cold_open_checks_abort_versions_against_the_persisted_history() {
    let fixture = Fixture::start([0; 3]).await;
    let catalog = &fixture.catalog;
    catalog.ready().await.unwrap();
    let initial = catalog.installed().unwrap().unwrap();
    let pending = initial
        .routes
        .begin(&catalog.base, APPEND_A, PINS_A, 2)
        .unwrap();
    let aborted = pending.abort().unwrap();
    let again = aborted.begin(&catalog.base, APPEND_A, PINS_A, 2).unwrap();
    let twice = again.abort().unwrap();

    for state in [&pending, &aborted, &again, &twice] {
        write(&fixture, state);
    }
    let durable = fixture.ledger().rows[CONFIG].clone();
    assert_eq!((durable.created, durable.version), (initial.origin, 5));
    assert_ne!(durable.value, initial.bytes);

    // The live reader was idle for both attempts. It can jump directly
    // across the intermediate observations, as can a new router.
    catalog.ready().await.unwrap();
    current(catalog, &catalog.base.members, 2);
    let cold = Catalog::new(&catalog.base).unwrap();
    cold.ready().await.unwrap();
    current(&cold, &catalog.base.members, 2);
    assert_eq!(
        cold.installed().unwrap().unwrap().revision,
        durable.revision
    );

    for (label, row) in [
        (
            "skipped CONFIG versions",
            Entry {
                version: 3,
                ..durable.clone()
            },
        ),
        (
            "extra CONFIG rewrite",
            Entry {
                version: 6,
                ..durable.clone()
            },
        ),
        (
            "revision gap too short",
            Entry {
                revision: initial.origin + 3,
                ..durable
            },
        ),
    ] {
        let cold = Catalog::new(&catalog.base).unwrap();
        assert!(
            cold.install(row, initial.origin).is_err(),
            "{label} accepted during cold open"
        );
        assert!(cold.installed().unwrap().is_none());
    }
    fixture.ledger().assert_accounting([0; 3]);
}

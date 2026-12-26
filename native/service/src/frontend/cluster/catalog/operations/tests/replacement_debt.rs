//! Replacement and turnover may carry debt while fencing old owner waves.
use super::*;
use hyper::header::HeaderValue;

const BASE: [[u8; 32]; 3] = [[1; 32], [2; 32], [3; 32]];
const ADDED: [[u8; 32]; 3] = [[4; 32], [5; 32], [6; 32]];
const NEW: [u8; 32] = [9; 32];

fn roster(ids: &[[u8; 32]]) -> Vec<HeaderValue> {
    ids.iter().map(crate::incoming::member_header).collect()
}

fn mutations(fixture: &Fixture) -> (usize, usize) {
    let ledger = fixture.ledger();
    (ledger.calls.writes.iter().sum(), ledger.calls.committed)
}

#[tokio::test]
async fn roster_proof_survives_abort_but_rejects_a_reordered_view() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let c = &fixture.catalog;
    let active = c.snapshot(&[]).await.unwrap().epoch;
    let next = active.routes.begin(&c.base, [4, 5, 6], ADDED, 1).unwrap();
    let pending = c.advance(&active, &next, None).await.unwrap();
    assert_eq!(
        c.enqueue_repairs_from(&roster(&BASE), 0, &[FIRST])
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    c.advance(&pending, &next.abort().unwrap(), None)
        .await
        .unwrap();
    let mut reordered = roster(&BASE);
    reordered.swap(0, 1);
    let before = mutations(&fixture);
    assert_eq!(
        c.enqueue_repairs_from(&reordered, 0, &[FIRST])
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    assert_eq!(mutations(&fixture), before);
    c.enqueue_repairs_from(&roster(&BASE), 0, &[FIRST])
        .await
        .unwrap();
    fixture.ledger().assert_accounting([1, 0, 0]);
}

#[tokio::test]
async fn same_count_replacement_wins_the_publish_compare_for_an_appended_slot() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let c = &fixture.catalog;
    let active = c.snapshot(&[]).await.unwrap().epoch;
    let append = active.routes.begin(&c.base, [4, 5, 6], ADDED, 1).unwrap();
    let pending = c.advance(&active, &append, None).await.unwrap();
    let worker = c.claim(&pending, None).await.unwrap();
    let appended = c
        .advance(&pending, &append.finish().unwrap(), Some(worker))
        .await
        .unwrap();
    let replacement = appended
        .routes
        .begin_replacement(&c.base, 4, ADDED[1], NEW)
        .unwrap();
    let old = roster(&[BASE, ADDED].concat());
    let before = mutations(&fixture);
    fixture.fault(Fault::Concurrent(vec![put(
        CONFIG,
        replacement.encode(&c.base).unwrap(),
    )]));
    assert_eq!(
        c.enqueue_repairs_from(&old, 0, &[FIRST])
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    assert_eq!(mutations(&fixture), (before.0 + 1, before.1));
    assert!(!fixture.ledger().rows.contains_key(&object(FIRST)));
    let new = roster(&[BASE, [ADDED[0], NEW, ADDED[2]]].concat());
    c.enqueue_repairs_from(&new, 0, &[FIRST]).await.unwrap();
    fixture.ledger().assert_accounting([1, 0, 0]);
}

#[tokio::test]
async fn carried_debt_survives_rebuild_and_requires_current_proof_for_retirement() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let c = &fixture.catalog;
    c.enqueue_repairs_from(&roster(&BASE), 0, &[FIRST, SECOND])
        .await
        .unwrap();
    let old = c.repair_work(None).await.unwrap().unwrap();
    let active = c.snapshot(&[]).await.unwrap().epoch;
    let replacement = active
        .routes
        .begin_replacement(&c.base, 1, BASE[1], NEW)
        .unwrap();
    fixture
        .ledger()
        .write([put(CONFIG, replacement.encode(&c.base).unwrap())]);
    let rebuilding = c.repair_work(None).await.unwrap().unwrap();
    assert!(old.revision < rebuilding.revision);
    assert_eq!(old.tickets, rebuilding.tickets);
    let before = mutations(&fixture);
    let first = (FIRST, old.tickets[&FIRST]);
    assert_eq!(
        c.retire_repairs(old.revision, &[first])
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    assert_eq!(mutations(&fixture), before);

    // Debt survived replacement start. A renewal changes the exact ticket
    // revision. Completion of the rebuild is not a repair acknowledgement.
    c.enqueue_repairs_from(&roster(&[BASE[0], NEW, BASE[2]]), 0, &[FIRST])
        .await
        .unwrap();
    let finished = replacement.finish_replacement().unwrap();
    fixture
        .ledger()
        .write([put(CONFIG, finished.encode(&c.base).unwrap())]);
    let current = c.repair_work(None).await.unwrap().unwrap();
    assert!(current.revision > rebuilding.revision);
    assert!(current.tickets[&FIRST] > first.1);
    assert_eq!(current.tickets[&SECOND], old.tickets[&SECOND]);
    let before = mutations(&fixture);
    assert!(
        c.retire_repairs(current.revision, &[first])
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(mutations(&fixture), before);
    let carried = (SECOND, current.tickets[&SECOND]);
    let receipt_key = object(SECOND);
    let receipt = fixture.ledger().rows.remove(&receipt_key).unwrap();
    assert!(
        c.retire_repairs(current.revision, &[carried])
            .await
            .is_err(),
        "current proof cannot delete a ticket without its authenticated receipt"
    );
    assert_eq!(mutations(&fixture), before);
    fixture.ledger().rows.insert(receipt_key, receipt);
    assert_eq!(
        c.retire_repairs(current.revision, &[carried])
            .await
            .unwrap(),
        [SECOND]
    );
    assert_eq!(c.repair_snapshot().await.unwrap().1, 1);
    fixture.ledger().assert_accounting([2, 0, 0]);
}

#[tokio::test]
async fn replacement_does_not_relax_ticket_origin_or_receipt_authenticity() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let c = &fixture.catalog;
    c.enqueue_repairs_from(&roster(&BASE), 0, &[FIRST])
        .await
        .unwrap();
    let active = c.snapshot(&[]).await.unwrap().epoch;
    let replacement = active
        .routes
        .begin_replacement(&c.base, 0, BASE[0], NEW)
        .unwrap();
    fixture
        .ledger()
        .write([put(CONFIG, replacement.encode(&c.base).unwrap())]);
    let current = c.repair_work(None).await.unwrap().unwrap();
    let key = record::ticket(FIRST.0, FIRST.1);
    let expected = current.tickets[&FIRST];
    let ticket = fixture.ledger().rows[&key].clone();
    fixture.ledger().rows.get_mut(&key).unwrap().created = active.origin;
    assert_eq!(
        c.repair_work(None).await.err().unwrap().code(),
        Code::DataLoss
    );
    fixture.ledger().rows.insert(key, ticket);

    let key = object(FIRST);
    let receipt = fixture.ledger().rows[&key].clone();
    let wrong = c.fingerprint.map(|byte| !byte);
    fixture.ledger().rows.get_mut(&key).unwrap().value = record::seal(&key, &wrong);
    assert_eq!(
        c.repair_work(None).await.err().unwrap().code(),
        Code::DataLoss
    );
    let before = mutations(&fixture);
    assert_eq!(
        c.retire_repairs(current.revision, &[(FIRST, expected)])
            .await
            .unwrap_err()
            .code(),
        Code::DataLoss
    );
    assert_eq!(mutations(&fixture), before);
    fixture.ledger().rows.insert(key, receipt);
    fixture.ledger().assert_accounting([1, 0, 0]);
}

#[tokio::test]
async fn turnover_mark_refuses_even_existing_receipts_without_publishing_siblings() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let c = &fixture.catalog;
    let pins = roster(&BASE);
    c.publish(&[FIRST]).await.unwrap();
    let created = fixture.ledger().rows[&object(FIRST)].created;
    let initial = c.snapshot(&[]).await.unwrap().epoch;
    let enabled = initial.routes.enable_turnover().unwrap();
    let marked = enabled
        .mark_turnover(vec![(FIRST.0, FIRST.1, created)])
        .unwrap();
    {
        let mut ledger = fixture.ledger();
        ledger.write([put(CONFIG, enabled.encode(&c.base).unwrap())]);
        ledger.write([put(CONFIG, marked.encode(&c.base).unwrap())]);
    }
    let before = mutations(&fixture);
    for serial in [enabled.serial(), marked.serial()] {
        let error = c
            .enqueue_repairs_from(&pins, serial, &[SECOND, FIRST, FIRST])
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
    }
    assert_eq!(mutations(&fixture), before);
    assert!(!fixture.ledger().rows.contains_key(&object(SECOND)));
    assert_eq!(c.repair_snapshot().await.unwrap().1, 0);

    let cleared = marked.clear_turnover().unwrap();
    fixture
        .ledger()
        .write([put(CONFIG, cleared.encode(&c.base).unwrap())]);
    assert_eq!(
        c.enqueue_repairs_from(&pins, marked.serial(), &[FIRST])
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    c.enqueue_repairs_from(&pins, cleared.serial(), &[FIRST])
        .await
        .unwrap();
    assert_eq!(c.repair_snapshot().await.unwrap().1, 1);
    assert_eq!(fixture.ledger().rows[&object(FIRST)].created, created);
}

#[tokio::test]
async fn turnover_barrier_wins_the_publish_compare_without_changing_pins() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let c = &fixture.catalog;
    let pins = roster(&BASE);
    let initial = c.snapshot(&[]).await.unwrap().epoch;
    let enabled = initial.routes.enable_turnover().unwrap();
    fixture
        .ledger()
        .write([put(CONFIG, enabled.encode(&c.base).unwrap())]);
    let barrier = enabled.barrier().unwrap();
    fixture.fault(Fault::Concurrent(vec![put(
        CONFIG,
        barrier.encode(&c.base).unwrap(),
    )]));

    let before = mutations(&fixture);
    assert_eq!(
        c.enqueue_repairs_from(&pins, enabled.serial(), &[FIRST])
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    assert_eq!(mutations(&fixture), (before.0 + 1, before.1));
    assert!(!fixture.ledger().rows.contains_key(&object(FIRST)));
    c.enqueue_repairs_from(&pins, barrier.serial(), &[FIRST])
        .await
        .unwrap();
    assert_eq!(c.repair_snapshot().await.unwrap().1, 1);
}

#[tokio::test]
async fn turnover_carries_existing_debt_but_still_requires_its_exact_receipt() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let c = &fixture.catalog;
    c.enqueue_repairs_from(&roster(&BASE), 0, &[FIRST])
        .await
        .unwrap();
    let old = c.repair_work(None).await.unwrap().unwrap();
    let initial = c.snapshot(&[]).await.unwrap().epoch;
    let enabled = initial.routes.enable_turnover().unwrap();
    fixture
        .ledger()
        .write([put(CONFIG, enabled.encode(&c.base).unwrap())]);

    let current = c.repair_work(None).await.unwrap().unwrap();
    assert!(current.revision > old.revision);
    assert_eq!(current.tickets, old.tickets);
    let item = (FIRST, current.tickets[&FIRST]);
    let before = mutations(&fixture);
    assert_eq!(
        c.retire_repairs(old.revision, &[item])
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    let key = object(FIRST);
    let receipt = fixture.ledger().rows[&key].clone();
    let wrong = c.fingerprint.map(|byte| !byte);
    fixture.ledger().rows.get_mut(&key).unwrap().value = record::seal(&key, &wrong);
    assert_eq!(
        c.enqueue_repairs_from(&roster(&BASE), enabled.serial(), &[FIRST])
            .await
            .unwrap_err()
            .code(),
        Code::DataLoss
    );
    assert_eq!(
        c.repair_work(None).await.err().unwrap().code(),
        Code::DataLoss
    );
    assert_eq!(
        c.retire_repairs(current.revision, &[item])
            .await
            .unwrap_err()
            .code(),
        Code::DataLoss
    );
    assert_eq!(mutations(&fixture), before);
    fixture.ledger().rows.insert(key, receipt);
    assert_eq!(
        c.retire_repairs(current.revision, &[item]).await.unwrap(),
        [FIRST]
    );
    assert_eq!(c.repair_snapshot().await.unwrap().1, 0);
    fixture.ledger().assert_accounting([1, 0, 0]);
}

#[tokio::test]
async fn revision_fenced_admission_refuses_a_restored_roster_at_a_new_revision() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let catalog = &fixture.catalog;
    let active = catalog.snapshot(&[]).await.unwrap().epoch;
    let append = active
        .routes
        .begin(&catalog.base, [4, 5, 6], ADDED, 1)
        .unwrap();
    let pending = catalog.advance(&active, &append, None).await.unwrap();
    let restored = catalog
        .advance(&pending, &append.abort().unwrap(), None)
        .await
        .unwrap();
    assert_eq!(restored.routes.current.ids, active.routes.current.ids);
    assert_eq!(restored.routes.serial(), active.routes.serial());
    assert!(restored.revision > active.revision);

    let roster = roster(&BASE);
    let before = mutations(&fixture);
    for items in [&[FIRST][..], &[]] {
        let failure = catalog
            .enqueue_repairs_from_at(&roster, 0, active.revision, items)
            .await
            .unwrap_err();
        assert_eq!(failure.code(), Code::Aborted);
        assert_eq!(
            failure.message(),
            "degraded publication lost CONFIG revision"
        );
    }
    assert_eq!(mutations(&fixture), before);
    assert!(!fixture.ledger().rows.contains_key(&object(FIRST)));
    assert!(
        !fixture
            .ledger()
            .rows
            .contains_key(&record::ticket(FIRST.0, FIRST.1))
    );

    catalog
        .enqueue_repairs_from_at(&roster, 0, restored.revision, &[FIRST])
        .await
        .unwrap();
    let page = catalog.repair_work(None).await.unwrap().unwrap();
    assert_eq!(page.revision, restored.revision);
    assert_eq!(page.tickets.len(), 1);
    assert!(page.tickets.contains_key(&FIRST));
}

#[tokio::test]
async fn revision_fenced_admission_retries_accounting_conflicts_only_on_the_admitted_route() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let catalog = &fixture.catalog;
    let active = catalog.snapshot(&[]).await.unwrap().epoch;
    let roster = roster(&BASE);
    let append = active
        .routes
        .begin(&catalog.base, [4, 5, 6], ADDED, 1)
        .unwrap();

    fixture.fault(Fault::Concurrent(vec![put(
        CONFIG,
        append.encode(&catalog.base).unwrap(),
    )]));
    let before = mutations(&fixture);
    let failure = catalog
        .enqueue_repairs_from_at(&roster, 0, active.revision, &[FIRST])
        .await
        .unwrap_err();
    assert_eq!(failure.code(), Code::Aborted);
    assert_eq!(
        failure.message(),
        "degraded publication lost CONFIG revision"
    );
    assert_eq!(mutations(&fixture), (before.0 + 1, before.1));
    assert!(!fixture.ledger().rows.contains_key(&object(FIRST)));

    let pending = catalog.snapshot(&[]).await.unwrap().epoch;
    let restored = catalog
        .advance(&pending, &append.abort().unwrap(), None)
        .await
        .unwrap();
    let usage = fixture.ledger().rows[USAGE_KEY].value.clone();
    fixture.fault(Fault::Concurrent(vec![put(USAGE_KEY, usage)]));
    let before = mutations(&fixture);
    catalog
        .enqueue_repairs_from_at(&roster, 0, restored.revision, &[FIRST])
        .await
        .unwrap();
    assert_eq!(mutations(&fixture), (before.0 + 2, before.1 + 1));
    let ledger = fixture.ledger();
    assert_eq!(ledger.rows[CONFIG].revision, restored.revision);
    assert_eq!(
        ledger.rows[&object(FIRST)].revision,
        ledger.rows[&record::ticket(FIRST.0, FIRST.1)].revision
    );
    ledger.assert_accounting([1, 0, 0]);
}

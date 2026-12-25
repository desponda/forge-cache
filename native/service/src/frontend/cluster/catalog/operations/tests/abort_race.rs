//! Check foreground abandonment at the catalog transaction boundary.
use super::*;
use crate::frontend::cluster::catalog::routing::Epoch;

const TARGET: [u16; 3] = [4, 5, 6];
const PINS: [[u8; 32]; 3] = [[4; 32], [5; 32], [6; 32]];

async fn prepare(catalog: &Catalog, active: &Epoch) -> Arc<Epoch> {
    let next = active.routes.begin(&catalog.base, TARGET, PINS, 2).unwrap();
    catalog.advance(active, &next, None).await.unwrap()
}

fn mutations(ledger: &Ledger) -> (usize, usize) {
    (ledger.calls.writes.iter().sum(), ledger.calls.committed)
}

fn assert_original_claim(ledger: &Ledger, placement: i64) {
    let row = &ledger.rows[FIXTURE_WORKER_KEY];
    let revision = placement + 1;
    assert_eq!(
        (row.created, row.revision, row.version, row.lease),
        (revision, revision, 1, 0)
    );
    assert_eq!(
        worker_revisions(&row.value, &ledger.fingerprint),
        (placement, 0)
    );
}

#[tokio::test]
async fn foreground_abandon_loses_to_worker_activation_at_the_compare() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let writer = &fixture.catalog;
    let active = writer.snapshot(&[]).await.unwrap().epoch;
    let pending = prepare(writer, &active).await;
    let worker = writer.claim(&pending, None).await.unwrap();
    assert_eq!(worker.0, pending.revision + 1);
    let finished = pending
        .routes
        .finish()
        .unwrap()
        .encode(&writer.base)
        .unwrap();
    let (attempted, committed) = mutations(&fixture.ledger());

    // The worker wins after the writer's last placement read but before
    // the abandonment transaction compares CONFIG.
    fixture.fault(Fault::Concurrent(vec![put(CONFIG, finished.clone())]));
    assert_eq!(
        writer.abandon_pending(pending.revision).await.unwrap(),
        None
    );
    let activated = writer.installed().unwrap().unwrap();
    assert_eq!(activated.routes.current.generation, 2);
    assert_eq!(activated.routes.current.added, [(TARGET, 2)]);
    assert!(activated.routes.next.is_none());
    assert_eq!(activated.routes.aborts, 0);
    assert_eq!(writer.worker_revision(&activated).await.unwrap(), None);

    // An old-route receipt or repair ticket cannot acknowledge these
    // source-only bytes once the active membership has advanced.
    assert!(
        !writer
            .publish_at(&[FIRST], Some(pending.revision))
            .await
            .unwrap()
    );
    let failure = writer.enqueue_repairs(1, &[FIRST]).await.unwrap_err();
    assert_eq!(failure.code(), Code::Aborted);
    let ledger = fixture.ledger();
    assert_eq!(mutations(&ledger), (attempted + 1, committed));
    assert_eq!(ledger.rows[CONFIG].revision, worker.0 + 1);
    assert_eq!(ledger.rows[CONFIG].value, finished);
    assert_eq!(ledger.rows[FIXTURE_DEBT_KEY].revision, active.origin);
    assert!(!ledger.rows.contains_key(&object(FIRST)));
    assert_original_claim(&ledger, pending.revision);
    ledger.assert_accounting([0; 3]);
}

#[tokio::test]
async fn delayed_foreground_abandon_cannot_clear_an_identical_new_prepare() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let writer = &fixture.catalog;
    let active = writer.snapshot(&[]).await.unwrap().epoch;
    let old = prepare(writer, &active).await;

    let controller = Catalog::new(&writer.base).unwrap();
    controller.ready().await.unwrap();
    let stopped = controller
        .advance(&old, &old.routes.abort().unwrap(), None)
        .await
        .unwrap();
    let new = prepare(&controller, &stopped).await;
    assert_eq!(writer.installed().unwrap().unwrap().revision, old.revision);
    assert_ne!(old.bytes, new.bytes);
    let (attempted, committed) = mutations(&fixture.ledger());

    assert_eq!(writer.abandon_pending(old.revision).await.unwrap(), None);
    let observed = writer.installed().unwrap().unwrap();
    assert_eq!(observed.revision, new.revision);
    assert_eq!(observed.routes.aborts, 1);
    assert_eq!(observed.routes.next.as_ref().unwrap().added, [(TARGET, 2)]);
    let reads = fixture.ledger().calls.reads;
    assert_eq!(writer.abandon_pending(old.revision).await.unwrap(), None);
    assert_eq!(fixture.ledger().calls.reads, reads);
    assert!(
        !writer
            .publish_at(&[FIRST], Some(stopped.revision))
            .await
            .unwrap()
    );
    assert_eq!(
        writer
            .enqueue_repairs(1, &[FIRST])
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    {
        let ledger = fixture.ledger();
        assert_eq!(mutations(&ledger), (attempted + 1, committed));
        assert_eq!(ledger.rows[CONFIG].revision, new.revision);
        assert_eq!(ledger.rows[CONFIG].value, new.bytes);
        assert!(!ledger.rows.contains_key(&object(FIRST)));
        ledger.assert_accounting([0; 3]);
    }

    // A caller admitted on the replacement revision can abandon it.
    assert_eq!(
        writer.abandon_pending(new.revision).await.unwrap(),
        Some(new.revision + 1)
    );
    let ledger = fixture.ledger();
    assert_eq!(mutations(&ledger), (attempted + 2, committed + 1));
    assert_eq!(ledger.rows[CONFIG].version, 5);
}

#[tokio::test]
async fn installed_abort_is_not_reusable_after_another_prepare_or_abort() {
    for abort_again in [false, true] {
        let fixture = Fixture::start_two_copy([0; 3]).await;
        let writer = &fixture.catalog;
        let active = writer.snapshot(&[]).await.unwrap().epoch;
        let pending = prepare(writer, &active).await;
        let stopped = writer
            .abandon_pending(pending.revision)
            .await
            .unwrap()
            .unwrap();

        // The local cache still shows the exact successor, but a different
        // router has already prepared the same ports, possibly canceled too.
        let controller = Catalog::new(&writer.base).unwrap();
        let restored = controller.snapshot(&[]).await.unwrap().epoch;
        let again = prepare(&controller, &restored).await;
        let latest = if abort_again {
            controller
                .advance(&again, &again.routes.abort().unwrap(), None)
                .await
                .unwrap()
        } else {
            again
        };
        assert_eq!(writer.installed().unwrap().unwrap().revision, stopped);
        let writes = mutations(&fixture.ledger());
        assert_eq!(
            writer.abandon_pending(pending.revision).await.unwrap(),
            None
        );
        assert_eq!(
            writer.installed().unwrap().unwrap().revision,
            latest.revision
        );
        assert_eq!(
            writer.abandon_pending(pending.revision).await.unwrap(),
            None
        );
        let ledger = fixture.ledger();
        assert_eq!(mutations(&ledger), writes);
        assert_eq!(ledger.rows[CONFIG].value, latest.bytes);
        ledger.assert_accounting([0; 3]);
    }
}

#[tokio::test]
async fn lost_foreground_abort_reply_is_confirmed_without_mutation_replay() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let writer = &fixture.catalog;
    let active = writer.snapshot(&[]).await.unwrap().epoch;
    let pending = prepare(writer, &active).await;
    let worker = writer.claim(&pending, None).await.unwrap();
    assert_eq!(worker.0, pending.revision + 1);
    let (attempted, committed) = mutations(&fixture.ledger());

    fixture.fault(Fault::LoseReply);
    assert_eq!(
        writer.abandon_pending(pending.revision).await.unwrap(),
        Some(worker.0 + 1)
    );
    let stopped = writer.installed().unwrap().unwrap();
    assert_eq!(stopped.revision, worker.0 + 1);
    assert_eq!(stopped.routes.current.ids, active.routes.current.ids);
    assert!(stopped.routes.current.added.is_empty());
    assert!(stopped.routes.next.is_none());
    assert_eq!(stopped.routes.aborts, 1);
    assert_eq!(writer.worker_revision(&stopped).await.unwrap(), None);

    // A second upload on this same router was admitted before the abort.
    // It may confirm the exact successor, but must never try another put.
    let reads = fixture.ledger().calls.reads;
    assert_eq!(
        writer.abandon_pending(pending.revision).await.unwrap(),
        Some(stopped.revision)
    );
    assert!(fixture.ledger().calls.reads > reads);
    {
        let ledger = fixture.ledger();
        assert_eq!(mutations(&ledger), (attempted + 1, committed + 1));
        assert_eq!(ledger.rows[CONFIG].revision, stopped.revision);
        assert_eq!(ledger.rows[CONFIG].version, 3);
        assert_eq!(ledger.rows[CONFIG].value, stopped.bytes);
        assert_eq!(ledger.rows[FIXTURE_DEBT_KEY].revision, active.origin);
        assert_original_claim(&ledger, pending.revision);
        ledger.assert_accounting([0; 3]);
    }

    assert!(
        !writer
            .publish_at(&[FIRST], Some(pending.revision))
            .await
            .unwrap()
    );
    assert!(
        writer
            .advance(&pending, &pending.routes.finish().unwrap(), Some(worker))
            .await
            .is_err()
    );
    {
        let ledger = fixture.ledger();
        assert_eq!(mutations(&ledger), (attempted + 2, committed + 1));
        assert!(!ledger.rows.contains_key(&object(FIRST)));
    }

    // Model two freshly acknowledged copies on the restored active route.
    // The retry creates exactly one receipt and one ticket in one commit.
    writer.enqueue_repairs(1, &[FIRST]).await.unwrap();
    let ticket = [FIXTURE_DEBT_PREFIX, &FIRST.0, &FIRST.1.to_be_bytes()].concat();
    let ledger = fixture.ledger();
    assert_eq!(mutations(&ledger), (attempted + 3, committed + 2));
    let receipt = &ledger.rows[&object(FIRST)];
    assert_eq!(receipt.revision, ledger.rows[&ticket].revision);
    assert_eq!(receipt.revision, ledger.rows[FIXTURE_DEBT_KEY].revision);
    assert_eq!(ledger.rows[CONFIG].revision, stopped.revision);
    assert_original_claim(&ledger, pending.revision);
    ledger.assert_accounting([1, 0, 0]);
}

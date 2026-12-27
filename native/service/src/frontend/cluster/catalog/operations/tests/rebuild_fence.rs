//! Schedule an independent winning transaction at the losing client's
//! compare boundary. No sleeps or synthetic owner acknowledgements on wire.
use super::*;
use crate::frontend::cluster::catalog::{routes::Routes, routing::Epoch};

const OLD: Key = [2; 32];
const NEW: Key = [9; 32];
const SLOT: usize = 1;
const DESTINATION: [u16; 3] = [4, 5, 6];
const DESTINATION_PINS: [Key; 3] = [[4; 32], [5; 32], [6; 32]];
const ACTION_SIZE: u64 = 29;

fn replace(c: &Catalog, active: &Epoch) -> Routes {
    active
        .routes
        .begin_replacement(&c.base, SLOT, OLD, NEW)
        .unwrap()
}

fn append(c: &Catalog, active: &Epoch) -> Routes {
    active
        .routes
        .begin(&c.base, DESTINATION, DESTINATION_PINS, 1)
        .unwrap()
}

fn attempts(f: &Fixture) -> (usize, usize) {
    let ledger = f.ledger();
    (ledger.calls.writes.iter().sum(), ledger.calls.committed)
}

fn assert_winner(f: &Fixture, bytes: &[u8], revision: i64) {
    let ledger = f.ledger();
    let row = &ledger.rows[CONFIG];
    assert_eq!(row.value, bytes);
    assert_eq!(row.revision, revision);
    assert_eq!(
        ledger.revision, revision,
        "stale mutation advanced the ledger"
    );
}

#[tokio::test]
async fn rebuild_takeover_at_completion_compare_preserves_new_worker() {
    let f = Fixture::start_two_copy([0; 3]).await;
    let c = &f.catalog;
    let active = c.snapshot(&[]).await.unwrap().epoch;
    let requested = replace(c, &active);
    let rebuilding = c.advance(&active, &requested, None).await.unwrap();
    let old = c
        .claim(&rebuilding, None)
        .await
        .expect("claim a rebuilding epoch");
    let finished = requested.finish_replacement().unwrap();

    // Independently encode the exact successful takeover from a competing
    // operator. The ledger inserts it after the stale finish is sent and
    // before any of that finish's compares are evaluated.
    let mut witness = f.ledger().fingerprint.to_vec();
    witness.extend(rebuilding.revision.to_be_bytes());
    witness.extend(old.0.to_be_bytes());
    let new_revision = f.ledger().revision + 1;
    let before = attempts(&f);
    f.fault(Fault::Concurrent(vec![put(
        FIXTURE_WORKER_KEY,
        record::seal(FIXTURE_WORKER_KEY, &witness),
    )]));
    assert!(c.advance(&rebuilding, &finished, Some(old)).await.is_err());
    assert_eq!(attempts(&f), (before.0 + 1, before.1));
    {
        let ledger = f.ledger();
        assert_eq!(ledger.rows[CONFIG].value, rebuilding.bytes);
        assert_eq!(ledger.rows[CONFIG].revision, rebuilding.revision);
        assert_eq!(ledger.rows[FIXTURE_WORKER_KEY].revision, new_revision);
        assert_eq!(
            worker_revisions(&ledger.rows[FIXTURE_WORKER_KEY].value, &ledger.fingerprint),
            (rebuilding.revision, old.0)
        );
        assert_eq!(ledger.revision, new_revision);
        ledger.assert_accounting([0; 3]);
    }
    assert_eq!(
        c.worker_revision(&rebuilding).await.unwrap(),
        Some(new_revision)
    );
    assert!(c.claim(&rebuilding, Some(old.0)).await.is_err());
    assert_eq!(attempts(&f), (before.0 + 1, before.1));

    // A current token can finish the same transition. A blanket refusal
    // to finish replacements must not satisfy the takeover test.
    let current = c.claim(&rebuilding, Some(new_revision)).await.unwrap();
    let completed = c
        .advance(&rebuilding, &finished, Some(current))
        .await
        .unwrap();
    assert_eq!(completed.routes.rebuilding(), None);
    assert_eq!(completed.routes.current.ids[SLOT], NEW);
    assert_eq!(c.worker_revision(&completed).await.unwrap(), None);
}

#[tokio::test]
async fn large_rebuild_cutover_confirmation_binds_exact_worker() {
    let f = Fixture::start_profile([0; 3], true, true).await;
    let c = &f.catalog;
    c.publish(&[FIRST]).await.unwrap();
    let active = c.snapshot(&[]).await.unwrap().epoch;
    let requested = replace(c, &active);
    let rebuilding = c.advance(&active, &requested, None).await.unwrap();
    assert_eq!(rebuilding.routes.rebuilding(), Some(SLOT));
    let old = c.claim(&rebuilding, None).await.unwrap();

    let successor = Catalog::new(&c.base).unwrap();
    let current = successor.claim(&rebuilding, Some(old.0)).await.unwrap();
    let finished = rebuilding.routes.finish_replacement().unwrap();
    let bytes = finished.encode(&c.base).unwrap();
    let before = attempts(&f);

    // The winning coordinator commits recovery, but loses the mutation
    // reply. Confirming the installed cut must not send another mutation.
    f.fault(Fault::LoseReply);
    let completed = successor
        .advance(&rebuilding, &finished, Some(current))
        .await
        .unwrap();
    assert_eq!(attempts(&f), (before.0 + 1, before.1 + 1));
    assert!(completed.routes.current.large);
    assert_eq!(completed.routes.current.generation, 2);
    assert_eq!(completed.routes.rebuilding(), None);
    assert_eq!(completed.routes.current.ids, [[1; 32], NEW, [3; 32]]);
    assert_eq!(
        completed.routes.current.ports(&c.base.groups).unwrap(),
        c.base.groups,
        "replacement moved a slot to another port"
    );
    assert_winner(&f, &bytes, completed.revision);

    // Both coordinators derive the same active CONFIG for the same port
    // and pin. Only the worker whose claim is still installed can confirm.
    assert!(c.advance(&rebuilding, &finished, Some(old)).await.is_err());
    assert_eq!(attempts(&f), (before.0 + 2, before.1 + 1));
    assert_winner(&f, &bytes, completed.revision);
    let confirmed = successor
        .advance(&rebuilding, &finished, Some(current))
        .await
        .unwrap();
    assert_eq!(confirmed.revision, completed.revision);
    assert_eq!(attempts(&f), (before.0 + 3, before.1 + 1));
    assert_winner(&f, &bytes, completed.revision);

    // The read-only confirmation must also compare the observed CONFIG
    // revision. Keep its bytes and the correct worker unchanged, but
    // replace the CONFIG revision after the confirmation snapshot.
    f.fault(Fault::RewriteBeforeWorkerConfirmation);
    assert!(
        successor
            .advance(&rebuilding, &finished, Some(current))
            .await
            .is_err(),
        "worker confirmation accepted an overtaken CONFIG snapshot"
    );
    assert_eq!(attempts(&f), (before.0 + 4, before.1 + 1));
    assert_winner(&f, &bytes, completed.revision + 1);

    let ledger = f.ledger();
    let worker = &ledger.rows[FIXTURE_WORKER_KEY];
    assert_eq!(worker.revision, current.0);
    assert_eq!(
        worker_revisions(&worker.value, &ledger.fingerprint),
        (rebuilding.revision, old.0)
    );
    ledger.assert_accounting([1, 0, 0]);
}

#[tokio::test]
async fn full_wave_receipt_compare_loses_to_replacement() {
    let f = Fixture::start_two_copy([0; 3]).await;
    let c = &f.catalog;
    c.publish(&[SECOND]).await.unwrap();
    let active = c.snapshot(&[]).await.unwrap().epoch;
    let replacement = replace(c, &active).encode(&c.base).unwrap();
    let successor_revision = f.ledger().revision + 1;
    let before = attempts(&f);
    f.fault(Fault::Concurrent(vec![put(CONFIG, replacement.clone())]));

    // FIRST represents completed full owner I/O under the old exact epoch.
    assert!(!c.publish_at(&[FIRST], Some(active.revision)).await.unwrap());
    assert_eq!(attempts(&f), (before.0 + 1, before.1));
    assert_winner(&f, &replacement, successor_revision);
    assert!(c.missing(&[FIRST]).await.unwrap().missing.contains(&FIRST));
    // Even the existing-receipt case must refuse an explicitly stale epoch.
    assert!(
        !c.publish_at(&[SECOND], Some(active.revision))
            .await
            .unwrap()
    );
    assert_eq!(attempts(&f), (before.0 + 1, before.1));
    f.ledger().assert_accounting([1, 0, 0]);

    // Only a separately admitted wave on the successor can publish FIRST.
    assert!(
        c.publish_at(&[FIRST], Some(successor_revision))
            .await
            .unwrap()
    );
    f.ledger().assert_accounting([2, 0, 0]);
}

#[tokio::test]
async fn action_proof_compare_loses_to_replacement_without_overwriting_result() {
    let f = Fixture::start_two_copy([0; 3]).await;
    let c = &f.catalog;
    c.put_action(ACTION, ACTION_SIZE, b"existing action")
        .await
        .unwrap();
    let active = c.snapshot(&[]).await.unwrap().epoch;
    let replacement = replace(c, &active).encode(&c.base).unwrap();
    let successor_revision = f.ledger().revision + 1;
    let key = record::action_key(ACTION, ACTION_SIZE);
    let original = f.ledger().rows[&key].encode_to_vec();
    let before = attempts(&f);
    f.fault(Fault::Concurrent(vec![put(CONFIG, replacement.clone())]));

    assert!(
        !c.put_action_at(
            ACTION,
            ACTION_SIZE,
            b"old owner proof",
            Some(active.revision)
        )
        .await
        .unwrap()
    );
    assert_eq!(attempts(&f), (before.0 + 1, before.1));
    assert_winner(&f, &replacement, successor_revision);
    assert_eq!(
        c.action(ACTION, ACTION_SIZE).await.unwrap(),
        b"existing action"
    );
    assert_eq!(f.ledger().rows[&key].encode_to_vec(), original);
    f.ledger().assert_accounting([0, 1, 15]);
}

#[tokio::test]
async fn retirement_compare_loses_to_replacement_without_credit_or_debt_loss() {
    let f = Fixture::start_two_copy([0; 3]).await;
    let c = &f.catalog;
    c.enqueue_repairs(1, &[FIRST]).await.unwrap();
    let old = c.repair_work(None).await.unwrap().unwrap();
    let active = c.snapshot(&[]).await.unwrap().epoch;
    let replacement = replace(c, &active).encode(&c.base).unwrap();
    let successor_revision = f.ledger().revision + 1;
    let key = record::ticket(FIRST.0, FIRST.1);
    let (ticket, debt, receipt) = {
        let ledger = f.ledger();
        (
            ledger.rows[&key].encode_to_vec(),
            ledger.rows[FIXTURE_DEBT_KEY].encode_to_vec(),
            ledger.rows[&object(FIRST)].encode_to_vec(),
        )
    };
    let before = attempts(&f);
    f.fault(Fault::Concurrent(vec![put(CONFIG, replacement.clone())]));

    assert_eq!(
        c.retire_repairs(old.revision, &[(FIRST, old.tickets[&FIRST])])
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    assert_eq!(attempts(&f), (before.0 + 1, before.1));
    assert_winner(&f, &replacement, successor_revision);
    let current = c.repair_work(None).await.unwrap().unwrap();
    assert_eq!(
        (current.revision, current.tickets),
        (successor_revision, old.tickets)
    );
    let ledger = f.ledger();
    assert_eq!(ledger.rows[&key].encode_to_vec(), ticket);
    assert_eq!(ledger.rows[FIXTURE_DEBT_KEY].encode_to_vec(), debt);
    assert_eq!(ledger.rows[&object(FIRST)].encode_to_vec(), receipt);
    ledger.assert_accounting([1, 0, 0]);
}

#[tokio::test]
async fn append_prepare_and_replacement_start_are_mutually_exclusive_at_compare() {
    for replacement_wins in [false, true] {
        let f = Fixture::start_two_copy([0; 3]).await;
        let c = &f.catalog;
        let active = c.snapshot(&[]).await.unwrap().epoch;
        let prepare = append(c, &active);
        let replacement = replace(c, &active);
        let (winner, loser) = if replacement_wins {
            (replacement, prepare)
        } else {
            (prepare, replacement)
        };
        let bytes = winner.encode(&c.base).unwrap();
        f.fault(Fault::Concurrent(vec![put(CONFIG, bytes.clone())]));
        assert!(c.advance(&active, &loser, None).await.is_err());
        assert_winner(&f, &bytes, active.revision + 1);
        assert_eq!(attempts(&f), (1, 0));
        let current = c.snapshot(&[]).await.unwrap().epoch;
        if replacement_wins {
            assert_eq!(current.routes.rebuilding(), Some(SLOT));
            assert!(
                current
                    .routes
                    .begin(&c.base, DESTINATION, DESTINATION_PINS, 1)
                    .is_err()
            );
            assert!(current.routes.abort().is_err());
        } else {
            assert!(current.routes.next.is_some());
            assert!(
                current
                    .routes
                    .begin_replacement(&c.base, SLOT, OLD, NEW)
                    .is_err()
            );
        }
    }
}

#[tokio::test]
async fn stale_append_abort_cannot_clear_rebuild_started_after_legal_abort() {
    let f = Fixture::start_two_copy([0; 3]).await;
    let c = &f.catalog;
    let active = c.snapshot(&[]).await.unwrap().epoch;
    let pending = c.advance(&active, &append(c, &active), None).await.unwrap();
    let abort = pending.routes.abort().unwrap();
    let aborted = c.advance(&pending, &abort, None).await.unwrap();
    let rebuilding = c
        .advance(&aborted, &replace(c, &aborted), None)
        .await
        .unwrap();
    let before = attempts(&f);

    assert_eq!(c.abandon_pending(pending.revision).await.unwrap(), None);
    assert_eq!(attempts(&f), before);
    assert!(c.advance(&pending, &abort, None).await.is_err());
    assert_eq!(attempts(&f), (before.0 + 1, before.1));
    assert_winner(&f, &rebuilding.bytes, rebuilding.revision);
    assert_eq!(rebuilding.routes.rebuilding(), Some(SLOT));
    assert_eq!(rebuilding.routes.aborts, 1);
}

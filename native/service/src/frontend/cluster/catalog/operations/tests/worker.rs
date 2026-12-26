//! Exercise the claim and cutover fences against the independent KV ledger.
use super::*;
use crate::frontend::cluster::catalog::routing::Epoch;

const WORKER_KEY: &[u8] = b"/forge/v1/worker";
const PORTS: [u16; 3] = [4, 5, 6];
const PINS: [[u8; 32]; 3] = [[4; 32], [5; 32], [6; 32]];

async fn prepare(fixture: &Fixture) -> Arc<Epoch> {
    let catalog = &fixture.catalog;
    catalog.ready().await.unwrap();
    let current = catalog.installed().unwrap().unwrap();
    let routes = current.routes.begin(&catalog.base, PORTS, PINS, 2).unwrap();
    // Seed the independently observed preparation row. Claim and cutover
    // themselves must pass the simulated transaction's real comparisons.
    fixture
        .ledger()
        .write([put(CONFIG, routes.encode(&catalog.base).unwrap())]);
    catalog.ready().await.unwrap();
    catalog.installed().unwrap().unwrap()
}

fn payload(fingerprint: [u8; 32], placement: i64, previous: i64) -> Vec<u8> {
    [
        fingerprint.as_slice(),
        &placement.to_be_bytes(),
        &previous.to_be_bytes(),
    ]
    .concat()
}

fn assert_worker(fixture: &Fixture, placement: i64, previous: i64, revision: i64, version: i64) {
    let ledger = fixture.ledger();
    let entry = &ledger.rows[WORKER_KEY];
    assert_eq!(
        (entry.revision, entry.version, entry.lease),
        (revision, version, 0)
    );
    assert_eq!(
        record::open(WORKER_KEY, &entry.value).unwrap(),
        payload(fixture.catalog.fingerprint, placement, previous)
    );
}

#[tokio::test]
async fn one_claim_wins_and_only_the_explicit_takeover_can_cut_over() {
    let fixture = Fixture::start([0; 3]).await;
    let catalog = &fixture.catalog;
    let epoch = prepare(&fixture).await;
    let second = Catalog::new(&catalog.base).unwrap();
    assert_eq!(catalog.worker_revision(&epoch).await.unwrap(), None);

    let (first_claim, second_claim) =
        tokio::join!(catalog.claim(&epoch, None), second.claim(&epoch, None));
    let winner = match (first_claim, second_claim) {
        (Ok(worker), Err(_)) | (Err(_), Ok(worker)) => worker,
        _ => panic!("expected exactly one initial claimant"),
    };
    assert!(winner.0 > epoch.revision);
    assert_worker(&fixture, epoch.revision, 0, winner.0, 1);
    assert_eq!(fixture.ledger().calls.committed, 1);
    assert_eq!(
        second.worker_revision(&epoch).await.unwrap(),
        Some(winner.0)
    );

    let guard = Predicate::decode(winner.guard().encode_to_vec().as_slice()).unwrap();
    assert_eq!((guard.comparison, guard.target), (0, 2));
    assert_eq!(guard.key, WORKER_KEY);
    assert_eq!(guard.modified, Some(winner.0));

    assert!(second.claim(&epoch, Some(epoch.revision)).await.is_err());
    assert!(second.claim(&epoch, None).await.is_err());
    assert_eq!(fixture.ledger().calls.committed, 1);

    let takeover = second.claim(&epoch, Some(winner.0)).await.unwrap();
    assert!(takeover.0 > winner.0);
    assert_worker(&fixture, epoch.revision, winner.0, takeover.0, 2);

    let committed = epoch.routes.finish().unwrap();
    assert!(
        catalog
            .advance(&epoch, &committed, Some(winner))
            .await
            .is_err()
    );
    {
        let ledger = fixture.ledger();
        assert_eq!(ledger.rows[CONFIG].revision, epoch.revision);
        assert_eq!(ledger.rows[CONFIG].value, epoch.bytes);
        assert_eq!(ledger.calls.committed, 2);
    }
    // The winner commits despite losing the response, then confirms the
    // exact cut without replaying its transaction.
    let writes = fixture.ledger().calls.writes.iter().sum::<usize>();
    fixture.fault(Fault::LoseReply);
    let active = second
        .advance(&epoch, &committed, Some(takeover))
        .await
        .unwrap();
    assert_eq!(
        fixture.ledger().calls.writes.iter().sum::<usize>(),
        writes + 1
    );
    assert_eq!(active.routes.current.generation, 2);
    assert_eq!(active.routes.current.added, [(PORTS, 2)]);
    assert!(active.routes.next.is_none());

    // The losing worker now observes identical successor bytes despite
    // having failed both its worker and CONFIG comparisons.
    assert!(
        catalog
            .advance(&epoch, &committed, Some(winner))
            .await
            .is_err(),
        "the superseded worker claimed the winner's identical cutover"
    );
    assert_eq!(fixture.ledger().rows[CONFIG].revision, active.revision);
    assert_worker(&fixture, epoch.revision, winner.0, takeover.0, 2);

    let retry = second
        .advance(&epoch, &committed, Some(takeover))
        .await
        .unwrap();
    assert_eq!(
        retry.revision, active.revision,
        "same-target retry rewrote CONFIG"
    );
    assert_eq!(fixture.ledger().calls.committed, 3);
}

#[tokio::test]
async fn identical_racing_claim_bytes_do_not_turn_a_compare_failure_into_a_win() {
    let fixture = Fixture::start([0; 3]).await;
    let catalog = &fixture.catalog;
    let epoch = prepare(&fixture).await;
    // Both workers plan the same initial record. Inject the competing
    // commit after this caller reads no worker and before it compares.
    let value = record::seal(WORKER_KEY, &payload(catalog.fingerprint, epoch.revision, 0));
    fixture.fault(Fault::Concurrent(vec![put(WORKER_KEY, value.clone())]));
    assert!(catalog.claim(&epoch, None).await.is_err());
    let ledger = fixture.ledger();
    assert_eq!(ledger.rows[WORKER_KEY].value, value);
    assert_eq!(ledger.rows[WORKER_KEY].version, 1);
    assert_eq!(ledger.calls.writes.iter().sum::<usize>(), 1);
    assert_eq!(
        ledger.calls.committed, 0,
        "caller also committed a worker claim"
    );
}

#[tokio::test]
async fn abort_leaves_the_old_claim_as_history_and_same_target_needs_a_new_worker() {
    let fixture = Fixture::start([0; 3]).await;
    let catalog = &fixture.catalog;
    let first = prepare(&fixture).await;
    let old_worker = catalog.claim(&first, None).await.unwrap();
    let stopped = catalog
        .advance(&first, &first.routes.abort().unwrap(), None)
        .await
        .unwrap();
    assert!(stopped.revision > old_worker.0);
    assert_eq!(catalog.worker_revision(&stopped).await.unwrap(), None);
    assert!(catalog.claim(&stopped, None).await.is_err());
    assert!(catalog.worker_revision(&first).await.is_err());
    assert!(
        catalog
            .advance(&first, &first.routes.finish().unwrap(), Some(old_worker))
            .await
            .is_err(),
        "an aborted worker could still commit against its admitted CONFIG"
    );
    assert_eq!(fixture.ledger().rows[CONFIG].revision, stopped.revision);

    let again = stopped.routes.begin(&catalog.base, PORTS, PINS, 2).unwrap();
    let retry = catalog.advance(&stopped, &again, None).await.unwrap();
    assert_eq!(
        retry.routes.next.as_ref().unwrap().ids,
        first.routes.next.as_ref().unwrap().ids
    );
    assert_ne!(retry.bytes, first.bytes);
    assert_eq!(catalog.worker_revision(&retry).await.unwrap(), None);
    assert!(catalog.claim(&retry, Some(old_worker.0)).await.is_err());

    let finish = retry.routes.finish().unwrap();
    // Supply the new CONFIG fence with an old worker fence. The worker
    // existed on the same destination, but never claimed this attempt.
    // The old CONFIG fence is tested separately after the new claim.
    let new_worker = catalog.claim(&retry, None).await.unwrap();
    assert!(new_worker.0 > retry.revision);
    assert_worker(&fixture, retry.revision, old_worker.0, new_worker.0, 2);
    assert!(
        catalog
            .advance(&retry, &finish, Some(old_worker))
            .await
            .is_err()
    );
    assert!(
        catalog
            .advance(&first, &finish, Some(new_worker))
            .await
            .is_err()
    );
    assert_eq!(fixture.ledger().rows[CONFIG].revision, retry.revision);
    assert_eq!(fixture.ledger().calls.committed, 4);

    let active = catalog
        .advance(&retry, &finish, Some(new_worker))
        .await
        .unwrap();
    assert_eq!(active.routes.current.generation, 2);
    assert_eq!(active.routes.aborts, 1);
    assert_eq!(fixture.ledger().calls.committed, 5);
}

#[tokio::test]
async fn invalid_worker_rows_cannot_be_reclaimed_or_used_as_takeover_evidence() {
    let fixture = Fixture::start([0; 3]).await;
    let catalog = &fixture.catalog;
    let epoch = prepare(&fixture).await;
    let valid = payload(catalog.fingerprint, epoch.revision, 0);
    let next_revision = fixture.ledger().revision + 1;
    for (label, bytes, lease) in [
        (
            "wrong fingerprint",
            record::seal(WORKER_KEY, &payload([99; 32], epoch.revision, 0)),
            0,
        ),
        ("wrong key binding", record::seal(CONFIG, &valid), 0),
        ("short payload", record::seal(WORKER_KEY, &valid[..47]), 0),
        (
            "future placement",
            record::seal(
                WORKER_KEY,
                &payload(catalog.fingerprint, epoch.revision + 1, 0),
            ),
            0,
        ),
        (
            "impossible previous revision",
            record::seal(
                WORKER_KEY,
                &payload(catalog.fingerprint, epoch.revision, next_revision + 4),
            ),
            0,
        ),
        ("unexpected lease", record::seal(WORKER_KEY, &valid), 17),
    ] {
        let revision = {
            let mut ledger = fixture.ledger();
            ledger.write([put(WORKER_KEY, bytes.clone())]);
            let worker = ledger.rows.get_mut(WORKER_KEY).unwrap();
            worker.lease = lease;
            worker.revision
        };
        assert!(catalog.worker_revision(&epoch).await.is_err(), "{label}");
        assert!(
            catalog.claim(&epoch, Some(revision)).await.is_err(),
            "{label}"
        );
        let ledger = fixture.ledger();
        assert_eq!(ledger.rows[WORKER_KEY].revision, revision);
        assert_eq!(ledger.rows[WORKER_KEY].value, bytes);
        assert_eq!(ledger.rows[CONFIG].revision, epoch.revision);
        ledger.assert_read_only();
    }
}

#[tokio::test]
async fn copy_window_refuses_later_objects_after_takeover_or_replanning() {
    use crate::frontend::cluster::catalog::growth::CopyWindow;
    use tokio::time::Instant;

    for abort in [false, true] {
        let fixture = Fixture::start([0; 3]).await;
        let catalog = &fixture.catalog;
        let epoch = prepare(&fixture).await;
        let worker = catalog.claim(&epoch, None).await.unwrap();
        let mut window = CopyWindow::new(Instant::now());
        window
            .admit(catalog, &epoch, worker, 8 << 20)
            .await
            .unwrap();

        // Cancellation does not retract an admitted transfer. A subsequent
        // object crossing the byte budget must observe the new authority,
        // even if the group is identical and the old page has more rows.
        let other = Catalog::new(&catalog.base).unwrap();
        other.ready().await.unwrap();
        let (new_epoch, successor) = if abort {
            let cleared = other
                .advance(&epoch, &epoch.routes.abort().unwrap(), None)
                .await
                .unwrap();
            let next = cleared.routes.begin(&other.base, PORTS, PINS, 2).unwrap();
            let next = other.advance(&cleared, &next, None).await.unwrap();
            let claim = other.claim(&next, None).await.unwrap();
            (next, claim)
        } else {
            (
                epoch.clone(),
                other.claim(&epoch, Some(worker.0)).await.unwrap(),
            )
        };
        let writes = fixture.ledger().calls.committed;
        assert!(window.admit(catalog, &epoch, worker, 1).await.is_err());
        assert!(
            catalog
                .advance(&epoch, &epoch.routes.finish().unwrap(), Some(worker))
                .await
                .is_err()
        );
        assert_eq!(fixture.ledger().calls.committed, writes);
        let committed = other
            .advance(
                &new_epoch,
                &new_epoch.routes.finish().unwrap(),
                Some(successor),
            )
            .await
            .unwrap();
        assert_eq!(committed.routes.current.generation, 2);
    }
}

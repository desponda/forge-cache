//! Full owner acknowledgements still need a router-local receipt turn.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fully_acknowledged_queued_batch_waits_for_prior_publication_turn() {
    timeout(Duration::from_secs(10), exercise_turn())
        .await
        .expect("queued publication fixture deadline");
}

async fn exercise_turn() {
    // Both callers get full acknowledgements. The exclusive turn models
    // earlier receipt work independently of the owner writer seats.
    let (ports, mut visits, _owners) = start_owners(None).await;
    let Fixture {
        catalog,
        ledger,
        _peers,
    } = Fixture::start_on([0; 3], true, false, ports).await;
    let catalog = Arc::new(catalog);
    let router = base_router(catalog.clone()).unwrap();
    let turn = catalog.batch_publication_turn().await.unwrap();
    let remaining_seats = catalog.batch_writers.try_acquire_many(2).unwrap();
    let first_seat = catalog.batch_writers.try_acquire().unwrap();
    let mut leader = Box::pin(put(router.clone(), GOOD));
    let mut follower = Box::pin(put(router, CANCELLED));
    enqueue(&catalog, leader.as_mut(), 1).await;
    enqueue(&catalog, follower.as_mut(), 2).await;
    drop(first_seat);

    let first = tokio::select! {
        result = &mut leader => panic!("first caller finished before owner proof: {result:?}"),
        visit = visits.recv() => visit.unwrap(),
    };
    assert_eq!(first.member, 0);
    assert_eq!(first.tags, [GOOD, CANCELLED]);
    first.resume.send(()).unwrap();
    for member in 1..3 {
        let visit = visits.recv().await.unwrap();
        assert_eq!(visit.member, member);
        assert_eq!(visit.tags, [GOOD, CANCELLED]);
        visit.resume.send(()).unwrap();
    }

    // Without the publication turn, the fully acknowledged group commits
    // and either caller can answer before this queue ever has a waiter.
    while catalog.publications.waiting_len() == 0 {
        tokio::select! {
            biased;
            result = &mut leader => panic!("first caller bypassed the receipt FIFO: {result:?}"),
            result = &mut follower => panic!("second caller bypassed the receipt FIFO: {result:?}"),
            visit = visits.recv() => panic!("unexpected repeat owner dispatch: {visit:?}"),
            () = tokio::task::yield_now() => {}
        }
    }
    assert_eq!(catalog.publications.waiting_len(), 1);
    ledger.lock().unwrap().assert_read_only();
    drop(turn);

    let (first, second) = tokio::join!(leader, follower);
    assert_eq!(first.unwrap(), Code::Ok);
    assert_eq!(second.unwrap(), Code::Ok);
    drop(remaining_seats);
    assert_eq!(catalog.publications.waiting_len(), 0);
    assert!(
        visits.try_recv().is_err(),
        "unexpected repeat owner dispatch"
    );
    let ledger = ledger.lock().unwrap();
    ledger.assert_accounting([2, 0, 0]);
    assert_eq!(ledger.calls.committed, 1);
    assert_eq!(ledger.calls.writes.iter().sum::<usize>(), 1);
    for tag in [GOOD, CANCELLED] {
        let receipt = &ledger.rows[&object((Sha256::digest(body(tag)).into(), 4096))];
        assert_eq!(
            (
                receipt.created,
                receipt.revision,
                receipt.version,
                receipt.lease
            ),
            (ledger.revision, ledger.revision, 1, 0)
        );
        assert_eq!(
            record::open(&receipt.key, &receipt.value).unwrap(),
            ledger.fingerprint
        );
    }
}

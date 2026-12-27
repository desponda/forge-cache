//! Full owner acknowledgements still need a router-local receipt turn.
use super::*;

const BLOCKED: [u8; 2] = [GOOD, CANCELLED];
const NEXT: [u8; 2] = [13, 14];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fully_acknowledged_queued_batch_waits_for_prior_publication_turn() {
    timeout(Duration::from_secs(10), exercise_turn(false))
        .await
        .expect("queued publication fixture deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fully_acknowledged_queued_batch_expires_without_publishing() {
    timeout(Duration::from_secs(10), exercise_turn(true))
        .await
        .expect("queued publication expiry fixture deadline");
}

async fn exercise_turn(expire: bool) {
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
    let mut leader = Box::pin(put(router.clone(), BLOCKED[0]));
    let mut follower = Box::pin(put(router.clone(), BLOCKED[1]));
    acknowledge_queued(
        &catalog,
        &mut visits,
        BLOCKED,
        leader.as_mut(),
        follower.as_mut(),
    )
    .await;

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
    let (committed, (first, second)) = if expire {
        // Keep the predecessor's turn until the blocked callers report the
        // actual queue deadline. No timer in the test decides when to release it.
        let (first, second) = tokio::join!(leader, follower);
        for reply in [first, second] {
            let error = reply.expect_err("expired publication acknowledged a caller");
            assert_eq!(error.code(), Code::ResourceExhausted);
            assert_eq!(error.message(), "catalog publication wait expired");
        }
        assert_eq!(catalog.publications.waiting_len(), 0);
        ledger.lock().unwrap().assert_read_only();
        drop(turn);

        // Keep the two writer seats occupied and send a new queued group so
        // recovery exercises the same owner and publication paths.
        let mut leader = Box::pin(put(router.clone(), NEXT[0]));
        let mut follower = Box::pin(put(router, NEXT[1]));
        acknowledge_queued(
            &catalog,
            &mut visits,
            NEXT,
            leader.as_mut(),
            follower.as_mut(),
        )
        .await;
        (NEXT, tokio::join!(leader, follower))
    } else {
        drop(turn);
        (BLOCKED, tokio::join!(leader, follower))
    };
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
    if expire {
        for tag in BLOCKED {
            let key = object((Sha256::digest(body(tag)).into(), 4096));
            assert!(
                !ledger.rows.contains_key(&key),
                "expired caller {tag} published late"
            );
        }
    }
    for tag in committed {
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

async fn acknowledge_queued(
    catalog: &Catalog,
    visits: &mut mpsc::Receiver<Visit>,
    tags: [u8; 2],
    mut leader: Pin<&mut impl Future<Output = Result<Code, Status>>>,
    follower: Pin<&mut impl Future<Output = Result<Code, Status>>>,
) {
    let first_seat = catalog.batch_writers.acquire().await.unwrap();
    enqueue(catalog, leader.as_mut(), 1).await;
    enqueue(catalog, follower, 2).await;
    drop(first_seat);

    let first = tokio::select! {
        result = &mut leader => panic!("first caller finished before owner proof: {result:?}"),
        visit = visits.recv() => visit.unwrap(),
    };
    assert_eq!(first.member, 0);
    assert_eq!(first.tags, tags);
    first.resume.send(()).unwrap();
    for member in 1..3 {
        let visit = visits.recv().await.unwrap();
        assert_eq!(visit.member, member);
        assert_eq!(visit.tags, tags);
        visit.resume.send(()).unwrap();
    }
}

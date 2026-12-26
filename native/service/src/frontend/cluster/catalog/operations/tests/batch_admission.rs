//! Exercise receipt pricing through the pinned client on both sides of
//! cohort selection. A lost waiter must neither steal quota before pickup
//! nor invalidate the already selected publication of a shared digest.
use super::super::gather::Admission;
use super::*;
use std::{future::poll_fn, task::Waker, time::Duration};

const THIRD: Blob = ([3; 32], 560);
const FOURTH: Blob = ([4; 32], 640);
const FIFTH: Blob = ([5; 32], 720);

#[tokio::test(flavor = "current_thread")]
async fn cancelling_before_and_after_pickup_preserves_exact_fifo_receipts() {
    tokio::time::timeout(Duration::from_secs(5), exercise())
        .await
        .expect("bounded publication test");
}

async fn exercise() {
    let fixture = Fixture::start([OBJECT_LIMIT - 2, 0, 0]).await;
    let catalog = &fixture.catalog;
    let revision = catalog.snapshot(&[]).await.unwrap().epoch.revision;
    fixture.ledger().calls = Calls::default();

    let Admission::Leader(hold) = catalog
        .publications
        .enter(revision, &[FIFTH])
        .await
        .unwrap()
    else {
        panic!("idle queue failed to grant sentinel slot");
    };

    let unpicked = [SECOND, FIFTH];
    let first = [FIRST];
    let picked = [FIRST, THIRD];
    let excess = [THIRD, FOURTH];
    let duplicate = [THIRD];

    // Poll in arrival order on one runtime to make the quota ordering
    // independent of worker scheduling.
    let mut calls = [&unpicked[..], &first, &picked, &excess, &duplicate]
        .map(|items| Box::pin(catalog.publish_batch_at(items, revision)));
    for call in &mut calls {
        assert!(
            std::future::Future::poll(call.as_mut(), &mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }
    let [unpicked, mut leader, picked, excess, duplicate] = calls;
    drop(unpicked);
    assert_eq!(fixture.ledger().calls, Calls::default());
    drop(hold);

    // A ledger read witnesses selection of the flight. The mock and test
    // share one thread, so we drop the selected follower before polling
    // the leader with the returned snapshot and before its mutation.
    poll_fn(|cx| {
        if fixture.ledger().calls.reads == 1 {
            return Poll::Ready(());
        }
        assert!(std::future::Future::poll(leader.as_mut(), cx).is_pending());
        Poll::Pending
    })
    .await;
    assert_eq!(fixture.ledger().calls.writes, [0; 3]);
    drop(picked);

    assert!(leader.await.unwrap());
    let refused = excess.await.unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted);
    assert!(duplicate.await.unwrap());

    let ledger = fixture.ledger();
    let actual: BTreeSet<_> = ledger
        .rows
        .keys()
        .filter(|key| key.starts_with(b"/forge/v1/b/"))
        .cloned()
        .collect();
    assert_eq!(
        actual,
        [FIRST, THIRD]
            .map(object)
            .into_iter()
            .collect::<BTreeSet<_>>()
    );
    assert_eq!(
        ledger.calls,
        Calls {
            reads: 1,
            writes: [1, 0, 0],
            committed: 1,
        }
    );
    ledger.assert_accounting([OBJECT_LIMIT, 0, 0]);
    assert_eq!(ledger.rows[CONFIG].revision, revision);
    for blob in [FIRST, THIRD] {
        let row = &ledger.rows[&object(blob)];
        assert_eq!(row.created, ledger.rows[USAGE_KEY].revision);
        assert_eq!(row.created, row.revision);
        assert_eq!(row.version, 1);
    }
}

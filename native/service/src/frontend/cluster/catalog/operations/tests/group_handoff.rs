//! Exercise the handoff between two actual publication flights through
//! the pinned client. The first flight's commit is durable before its
//! leader either loses the response or is cancelled.
use super::super::gather::Admission;
use super::*;
use std::{
    future::{Future, poll_fn},
    pin::Pin,
    task::Waker,
    time::Duration,
};

const THIRD: Blob = ([3; 32], 560);
const FOURTH: Blob = ([4; 32], 640);

fn pending(future: Pin<&mut impl Future>) {
    let mut context = Context::from_waker(Waker::noop());
    assert!(future.poll(&mut context).is_pending());
}

#[derive(Clone, Copy)]
enum Interruption {
    CancelLeader,
    LostReply,
}

#[tokio::test(flavor = "current_thread")]
async fn cancellation_after_commit_keeps_durable_receipts_for_the_next_flight() {
    tokio::time::timeout(Duration::from_secs(5), handoff(Interruption::CancelLeader))
        .await
        .expect("bounded publication handoff");
}

#[tokio::test(flavor = "current_thread")]
async fn lost_group_reply_does_not_replay_or_poison_the_next_flight() {
    tokio::time::timeout(Duration::from_secs(5), handoff(Interruption::LostReply))
        .await
        .expect("bounded publication handoff");
}

async fn handoff(interruption: Interruption) {
    let fixture = Fixture::start([OBJECT_LIMIT - 3, 0, 0]).await;
    let catalog = &fixture.catalog;
    let revision = catalog.snapshot(&[]).await.unwrap().epoch.revision;
    fixture.ledger().calls = Calls::default();

    // Hold the local gather slot just long enough to queue both callers.
    // This sentinel does not enter the catalog transaction path.
    let Admission::Leader(hold) = catalog
        .publications
        .enter(revision, &[FOURTH])
        .await
        .unwrap()
    else {
        panic!("idle queue failed to grant the sentinel slot");
    };
    let first = [FIRST];
    let second = [SECOND];
    let mut leader = Box::pin(catalog.publish_batch_at(&first, revision));
    let mut follower = Box::pin(catalog.publish_batch_at(&second, revision));
    pending(leader.as_mut());
    pending(follower.as_mut());
    if matches!(interruption, Interruption::LostReply) {
        fixture.fault(Fault::LoseReply);
    }
    drop(hold);

    // The mock peer runs on this same current-thread runtime. Check its
    // ledger before each poll so the leader cannot consume the result
    // after the commit. No transport timing or sleeps decide this edge.
    poll_fn(|cx| {
        if fixture.ledger().calls.committed != 0 {
            return Poll::Ready(());
        }
        assert!(leader.as_mut().poll(cx).is_pending());
        Poll::Pending
    })
    .await;
    let (old_revision, resident) = {
        let ledger = fixture.ledger();
        assert_eq!(
            ledger.calls,
            Calls {
                reads: 1,
                writes: [1, 0, 0],
                committed: 1
            },
        );
        ledger.assert_accounting([OBJECT_LIMIT - 1, 0, 0]);
        let old_revision = ledger.rows[USAGE_KEY].revision;
        let resident = [FIRST, SECOND].map(|blob| {
            let receipt = &ledger.rows[&object(blob)];
            assert_eq!(receipt.created, old_revision);
            receipt.encode_to_vec()
        });
        (old_revision, resident)
    };

    // Queue the next group while the first leader still owns the slot.
    // It must see both durable duplicates and exactly one fresh slot.
    let reuse_and_fill = [FIRST, THIRD];
    let reuse = [SECOND];
    let excess = [FOURTH];
    let mut fill = Box::pin(catalog.publish_batch_at(&reuse_and_fill, revision));
    let mut duplicate = Box::pin(catalog.publish_batch_at(&reuse, revision));
    let mut refuse = Box::pin(catalog.publish_batch_at(&excess, revision));
    pending(fill.as_mut());
    pending(duplicate.as_mut());
    pending(refuse.as_mut());

    match interruption {
        Interruption::CancelLeader => drop(leader),
        Interruption::LostReply => {
            assert_eq!(leader.await.unwrap_err().code(), Code::Unavailable);
        }
    }
    assert_eq!(follower.await.unwrap_err().code(), Code::Unavailable);

    assert!(fill.await.unwrap());
    assert!(duplicate.await.unwrap());
    assert_eq!(refuse.await.unwrap_err().code(), Code::ResourceExhausted);

    let ledger = fixture.ledger();
    assert_eq!(
        ledger.calls,
        Calls {
            reads: 2,
            writes: [2, 0, 0],
            committed: 2
        },
    );
    ledger.assert_accounting([OBJECT_LIMIT, 0, 0]);
    assert_eq!(ledger.rows[CONFIG].revision, revision);
    assert_eq!(
        [FIRST, SECOND].map(|blob| ledger.rows[&object(blob)].encode_to_vec()),
        resident,
    );
    let third = &ledger.rows[&object(THIRD)];
    assert!(third.created > old_revision);
    assert_eq!(third.created, ledger.rows[USAGE_KEY].revision);
    assert!(!ledger.rows.contains_key(&object(FOURTH)));
}

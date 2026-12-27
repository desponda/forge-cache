//! Use the independent ledger's committed revisions, not client replies,
//! as the oracle for publication and recovery.
use super::*;

const COUNTER: &[u8] = b"/forge/v1/debt";
const THIRD: Blob = ([3; 32], 560);

fn ticket((digest, size): Blob) -> Vec<u8> {
    [b"/forge/v1/d/".as_slice(), &digest, &size.to_be_bytes()].concat()
}

fn mutations(fixture: &Fixture) -> (usize, usize) {
    let ledger = fixture.ledger();
    (ledger.calls.writes.iter().sum(), ledger.calls.committed)
}

fn pending(fixture: &Fixture) -> u64 {
    let ledger = fixture.ledger();
    let row = &ledger.rows[COUNTER];
    let n = u64::from_be_bytes(
        record::open(COUNTER, &row.value)
            .unwrap()
            .try_into()
            .unwrap(),
    );
    assert_eq!(
        n,
        ledger
            .rows
            .keys()
            .filter(|k| k.starts_with(b"/forge/v1/d/"))
            .count() as u64
    );
    n
}

#[tokio::test]
async fn lost_degraded_commit_keeps_the_receipt_and_its_only_ticket() {
    let f = Fixture::start_two_copy([0; 3]).await;
    let c = &f.catalog;
    c.ready().await.unwrap();
    f.fault(Fault::LoseReply);
    assert!(c.enqueue_repairs(1, &[FIRST, FIRST]).await.is_err());
    assert_eq!(pending(&f), 1);
    {
        let ledger = f.ledger();
        assert_eq!(ledger.calls.committed, 1);
        for key in [
            object(FIRST),
            ticket(FIRST),
            COUNTER.to_vec(),
            USAGE_KEY.to_vec(),
        ] {
            assert_eq!(ledger.rows[&key].revision, ledger.revision);
        }
    }
    let other = Catalog::new(&c.base).unwrap();
    other.ready().await.unwrap();
    assert!(other.missing(&[FIRST]).await.unwrap().missing.is_empty());
    let (s, count) = other.repair_snapshot().await.unwrap();
    assert_eq!((s.usage.blobs, count), (1, 1));
}

#[tokio::test]
async fn competing_retirement_cannot_erase_a_newer_obligation() {
    let f = Fixture::start_two_copy([0; 3]).await;
    let c = &f.catalog;
    c.enqueue_repairs(1, &[FIRST]).await.unwrap();
    let before = f.ledger().rows[&ticket(FIRST)].revision;
    let epoch = c.installed().unwrap().unwrap();
    let other = Catalog::new(&c.base).unwrap();
    other.enqueue_repairs(1, &[FIRST, SECOND]).await.unwrap();
    let current = f.ledger().rows[&ticket(FIRST)].revision;
    assert!(current > before);
    assert_eq!(f.ledger().rows[&object(FIRST)].revision, before);
    assert_eq!(pending(&f), 2);
    let counts = mutations(&f);
    let stale = c
        .retire_repairs(epoch.revision, &[(FIRST, before)])
        .await
        .unwrap();
    assert!(stale.is_empty());
    assert_eq!(mutations(&f), counts);
    assert_eq!(pending(&f), 2);
    let page = [(FIRST, current), (SECOND, current)];
    let before_loss = f.ledger().revision;
    f.fault(Fault::LoseReply);
    assert!(other.retire_repairs(epoch.revision, &page).await.is_err());
    assert_eq!(mutations(&f), (counts.0 + 1, counts.1 + 1));
    assert_eq!(f.ledger().revision, before_loss + 1);
    assert_eq!(pending(&f), 0);
    let counts = mutations(&f);
    let retry = c.retire_repairs(epoch.revision, &page).await.unwrap();
    assert!(
        retry.is_empty(),
        "a lost reply cannot be reclaimed as credit"
    );
    assert_eq!(mutations(&f), counts);

    c.enqueue_repairs(1, &[FIRST]).await.unwrap();
    let replacement_revision = f.ledger().rows[&ticket(FIRST)].revision;
    let counts = mutations(&f);
    let retry = other.retire_repairs(epoch.revision, &page).await.unwrap();
    assert!(retry.is_empty());
    assert_eq!(mutations(&f), counts);
    assert_eq!(
        f.ledger().rows[&ticket(FIRST)].revision,
        replacement_revision
    );
    assert_eq!(pending(&f), 1);
    assert!(
        c.missing(&[FIRST, SECOND])
            .await
            .unwrap()
            .missing
            .is_empty()
    );
}

#[tokio::test]
async fn mixed_page_credits_only_the_exact_ticket_deleted_on_retry() {
    let f = Fixture::start_two_copy([0; 3]).await;
    let c = &f.catalog;
    c.enqueue_repairs(1, &[FIRST, SECOND, THIRD]).await.unwrap();
    let epoch = c.installed().unwrap().unwrap();
    let original = f.ledger().rows[&ticket(FIRST)].revision;
    c.enqueue_repairs(1, &[FIRST]).await.unwrap();
    let first_new = f.ledger().rows[&ticket(FIRST)].revision;
    assert!(first_new > original);
    let second_key = ticket(SECOND);
    let second_value = f.ledger().rows[&second_key].value.clone();
    // The fake rewrites SECOND just before the first mutation compares. Even
    // identical bytes at a different revision represent a different repair.
    // A real renewal rewrites the accounting row in the same transaction
    // even when the number of objects stays constant.
    let usage = f.ledger().rows[USAGE_KEY].value.clone();
    f.fault(Fault::Concurrent(vec![
        put(&second_key, second_value),
        put(USAGE_KEY, usage),
    ]));
    let before = mutations(&f);
    let credited = c
        .retire_repairs(
            epoch.revision,
            &[(FIRST, original), (SECOND, original), (THIRD, original)],
        )
        .await
        .unwrap();
    assert_eq!(credited, [THIRD]);
    assert_eq!(mutations(&f), (before.0 + 2, before.1 + 1));
    assert_eq!(pending(&f), 2);
    let ledger = f.ledger();
    assert_eq!(ledger.rows[&ticket(FIRST)].revision, first_new);
    assert!(ledger.rows[&second_key].revision > first_new);
    assert!(!ledger.rows.contains_key(&ticket(THIRD)));
    for blob in [FIRST, SECOND, THIRD] {
        assert_eq!(ledger.rows[&object(blob)].revision, original);
    }
    ledger.assert_accounting([3, 0, 0]);
}

#[tokio::test]
async fn a_renewal_newer_than_the_usage_snapshot_fails_closed() {
    let f = Fixture::start_two_copy([0; 3]).await;
    let c = &f.catalog;
    c.enqueue_repairs(1, &[FIRST]).await.unwrap();
    let epoch = c.installed().unwrap().unwrap();
    let key = ticket(FIRST);
    let row = f.ledger().rows[&key].clone();
    f.fault(Fault::Concurrent(vec![put(&key, row.value)]));
    let before = mutations(&f);
    let error = c
        .retire_repairs(epoch.revision, &[(FIRST, row.revision)])
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::DataLoss);
    assert_eq!(mutations(&f), (before.0 + 1, before.1));
    assert_eq!(pending(&f), 1);
}

#[tokio::test]
async fn duplicate_workers_share_exactly_one_credit() {
    let f = Fixture::start_two_copy([0; 3]).await;
    let c = &f.catalog;
    c.enqueue_repairs(1, &[FIRST]).await.unwrap();
    let epoch = c.installed().unwrap().unwrap();
    let ticket_revision = f.ledger().rows[&ticket(FIRST)].revision;
    let other = Catalog::new(&c.base).unwrap();
    other.ready().await.unwrap();
    let items = [(FIRST, ticket_revision)];
    let before = mutations(&f);
    let (left, right) = tokio::join!(
        c.retire_repairs(epoch.revision, &items),
        other.retire_repairs(epoch.revision, &items)
    );
    let credited: Vec<_> = left.unwrap().into_iter().chain(right.unwrap()).collect();
    assert_eq!(credited, [FIRST]);
    assert_eq!(mutations(&f).1, before.1 + 1);
    assert_eq!(pending(&f), 0);
    assert_eq!(f.ledger().rows[&object(FIRST)].revision, ticket_revision);
    f.ledger().assert_accounting([1, 0, 0]);
}

#[tokio::test]
async fn wrong_placement_revision_and_ticket_fingerprint_cannot_retire() {
    let f = Fixture::start_two_copy([0; 3]).await;
    let c = &f.catalog;
    c.enqueue_repairs(1, &[FIRST]).await.unwrap();
    let epoch = c.installed().unwrap().unwrap();
    let key = ticket(FIRST);
    let ticket_revision = f.ledger().rows[&key].revision;
    let counts = mutations(&f);
    let error = c
        .retire_repairs(epoch.revision + 1, &[(FIRST, ticket_revision)])
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Aborted);
    assert_eq!(mutations(&f), counts);
    assert_eq!(f.ledger().rows[&key].revision, ticket_revision);

    let wrong_fingerprint = c.fingerprint.map(|byte| !byte);
    f.ledger()
        .write([put(&key, record::seal(&key, &wrong_fingerprint))]);
    let corrupt_revision = f.ledger().rows[&key].revision;
    let error = c
        .retire_repairs(epoch.revision, &[(FIRST, corrupt_revision)])
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::DataLoss);
    assert_eq!(mutations(&f), counts);
    assert_eq!(f.ledger().rows[&key].revision, corrupt_revision);
    assert_eq!(pending(&f), 1);
}

#[tokio::test]
async fn outstanding_repairs_and_prepared_growth_exclude_each_other() {
    let f = Fixture::start_two_copy([0; 3]).await;
    let c = &f.catalog;
    let initial = c.snapshot(&[]).await.unwrap().epoch;
    let route = initial
        .routes
        .begin(&c.base, [4, 5, 6], [[4; 32], [5; 32], [6; 32]], 1)
        .unwrap();
    c.enqueue_repairs(1, &[FIRST]).await.unwrap();
    assert!(c.advance(&initial, &route, None).await.is_err());
    let t = f.ledger().rows[&ticket(FIRST)].revision;
    let credited = c
        .retire_repairs(initial.revision, &[(FIRST, t)])
        .await
        .unwrap();
    assert_eq!(credited, [FIRST]);
    let pending_epoch = c.advance(&initial, &route, None).await.unwrap();
    assert!(c.enqueue_repairs(1, &[SECOND]).await.is_err());
    assert_eq!(pending(&f), 0);
    let w = c.claim(&pending_epoch, None).await.unwrap();
    c.advance(&pending_epoch, &route.finish().unwrap(), Some(w))
        .await
        .unwrap();
    assert!(c.enqueue_repairs(1, &[SECOND]).await.is_err());
    assert!(!f.ledger().rows.contains_key(&object(SECOND)));
    c.enqueue_repairs(2, &[SECOND]).await.unwrap();
    assert_eq!(pending(&f), 1);
}

#[tokio::test]
async fn bad_counter_and_capacity_never_create_unrepairable_receipts() {
    let strict = Fixture::start([0; 3]).await;
    assert!(strict.catalog.enqueue_repairs(1, &[FIRST]).await.is_err());
    assert!(!strict.ledger().rows.contains_key(&object(FIRST)));
    for count in [4096u64, 4097] {
        let f = Fixture::start_two_copy([4096, 0, 0]).await;
        let bytes = record::seal(COUNTER, &count.to_be_bytes());
        f.ledger().write([put(COUNTER, bytes)]);
        let err = f.catalog.enqueue_repairs(1, &[FIRST]).await.unwrap_err();
        assert_eq!(
            err.code(),
            if count == 4096 {
                Code::ResourceExhausted
            } else {
                Code::DataLoss
            }
        );
        let ledger = f.ledger();
        assert!(!ledger.rows.contains_key(&object(FIRST)));
        assert!(!ledger.rows.contains_key(&ticket(FIRST)));
    }
}

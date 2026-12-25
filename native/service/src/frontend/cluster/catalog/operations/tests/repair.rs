//! Use the independent ledger's committed revisions, not client replies,
//! as the oracle for publication and recovery.
use super::*;

const COUNTER: &[u8] = b"/forge/v1/debt";
fn ticket((digest, size): Blob) -> Vec<u8> {
    [b"/forge/v1/d/".as_slice(), &digest, &size.to_be_bytes()].concat()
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
    assert!(other.missing(&[FIRST]).await.unwrap().is_empty());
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
    c.retire_repairs(epoch.revision, &[(FIRST, before)])
        .await
        .unwrap();
    assert_eq!(pending(&f), 2);
    let page = [(FIRST, current), (SECOND, current)];
    f.fault(Fault::LoseReply);
    assert!(other.retire_repairs(epoch.revision, &page).await.is_err());
    assert_eq!(pending(&f), 0);
    c.enqueue_repairs(1, &[FIRST]).await.unwrap();
    other.retire_repairs(epoch.revision, &page).await.unwrap();
    assert_eq!(pending(&f), 1);
    assert!(c.missing(&[FIRST, SECOND]).await.unwrap().is_empty());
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
    c.retire_repairs(initial.revision, &[(FIRST, t)])
        .await
        .unwrap();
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

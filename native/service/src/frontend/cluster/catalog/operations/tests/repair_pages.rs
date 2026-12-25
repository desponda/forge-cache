//! Drive genuine publications and retirements through the pinned catalog client.
use super::*;

#[tokio::test]
async fn repair_pages_keep_the_frontier_across_retirements_and_retry() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let scanner = &fixture.catalog;
    let other = Catalog::new(&scanner.base).unwrap();

    // The fixed one-byte payloads generate distinct real object digests.
    // Publish in reverse digest order to separate receipt age from key order.
    let mut ordered: Vec<Blob> = (0..65u8)
        .map(|byte| (Sha256::digest([byte]).into(), 1))
        .collect();
    ordered.sort_unstable();
    let reverse: Vec<_> = ordered.iter().copied().rev().collect();
    scanner.enqueue_repairs(1, &reverse).await.unwrap();
    let (snapshot, debt) = scanner.repair_snapshot().await.unwrap();
    assert_eq!((snapshot.usage.blobs, debt), (65, 65));
    let revision = snapshot.epoch.revision;

    let first = scanner.repair_work(None).await.unwrap().unwrap();
    assert_eq!(first.revision, revision);
    assert!(first.more, "the 65th ticket needs a second page");
    {
        let ledger = fixture.ledger();
        let expected: BTreeMap<_, _> = ordered[..64]
            .iter()
            .map(|&blob| (blob, ledger.rows[&object(blob)].revision))
            .collect();
        assert_eq!(first.tickets, expected);
    }
    let behind = ordered[0];
    let frontier = ordered[63];
    let ahead = ordered[64];
    let ahead_revision = fixture.ledger().rows[&object(ahead)].revision;

    // Interleave a second router's completions after the first page has
    // been handed out. Delete the frontier itself as well as one row on
    // either side. Re-admission creates new ticket revisions on both sides
    // and preserves the original immutable receipts.
    let retired = [
        (behind, first.tickets[&behind]),
        (frontier, first.tickets[&frontier]),
        (ahead, ahead_revision),
    ];
    assert_eq!(
        other.retire_repairs(revision, &retired).await.unwrap(),
        [behind, frontier, ahead]
    );
    other.enqueue_repairs(1, &[behind, ahead]).await.unwrap();
    let renewed_revision = fixture.ledger().revision;
    assert!(renewed_revision > first.tickets[&behind]);
    assert!(renewed_revision > ahead_revision);
    assert!(
        scanner
            .retire_repairs(revision, &retired[..1])
            .await
            .unwrap()
            .is_empty(),
        "a stale page credited a fresh obligation"
    );

    // Return a missing immutable receipt on the exact-key re-read after
    // the range lookup. Leave the repair row and counter intact so the
    // failure can only be detected by validating the returned work.
    let ahead_key = object(ahead);
    let saved = fixture.ledger().rows.remove(&ahead_key).unwrap();
    let result = scanner.repair_work(Some(frontier)).await;
    assert!(fixture.ledger().rows.insert(ahead_key, saved).is_none());
    match result {
        Err(error) => assert_eq!(error.code(), Code::NotFound),
        Ok(_) => panic!("page escaped without its immutable receipt"),
    }

    let second = scanner.repair_work(Some(frontier)).await.unwrap().unwrap();
    assert_eq!(second.revision, revision);
    assert_eq!(second.tickets, BTreeMap::from([(ahead, renewed_revision)]));
    assert!(!second.more, "a one-row suffix must terminate the sweep");
    assert_eq!(
        other
            .retire_repairs(revision, &[(ahead, renewed_revision)])
            .await
            .unwrap(),
        [ahead]
    );
    assert!(scanner.repair_work(Some(frontier)).await.unwrap().is_none());

    // An empty suffix is compatible with positive debt. A fresh sweep
    // includes the renewed prefix ticket and skips the two retired keys.
    let rollover = scanner.repair_work(None).await.unwrap().unwrap();
    assert_eq!(rollover.revision, revision);
    assert!(!rollover.more);
    let mut remaining = first.tickets;
    assert!(remaining.remove(&frontier).is_some());
    remaining.insert(behind, renewed_revision);
    assert_eq!(rollover.tickets, remaining);
    let (snapshot, debt) = scanner.repair_snapshot().await.unwrap();
    assert_eq!((snapshot.usage.blobs, debt), (65, 63));
    fixture.ledger().assert_accounting([65, 0, 0]);
}

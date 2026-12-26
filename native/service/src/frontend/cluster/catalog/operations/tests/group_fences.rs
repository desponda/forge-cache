//! Faults at the snapshot-to-mutation boundary of grouped CAS publication.
use super::*;
use crate::frontend::cluster::catalog::routing::Epoch;

const THIRD: Blob = ([0x31; 32], 544);
const COMPETING: Blob = ([0x42; 32], 672);

fn batches() -> [Vec<Blob>; 2] {
    [vec![FIRST, SECOND], vec![THIRD]]
}

async fn installed(fixture: &Fixture) -> Arc<Epoch> {
    let epoch = fixture.catalog.snapshot(&[]).await.unwrap().epoch;
    fixture.ledger().calls = Calls::default();
    epoch
}

fn assert_group_commit(ledger: &Ledger, items: &[Blob], count: u64) {
    ledger.assert_accounting([count, 0, 0]);
    let revision = ledger.rows[USAGE_KEY].revision;
    for &item in items {
        let key = object(item);
        let receipt = &ledger.rows[&key];
        assert_eq!(
            (receipt.created, receipt.revision, receipt.version),
            (revision, revision, 1)
        );
        assert_eq!(
            record::open(&key, &receipt.value).unwrap(),
            ledger.fingerprint
        );
    }
}

fn assert_unpublished(ledger: &Ledger) {
    for item in [FIRST, SECOND, THIRD] {
        assert!(!ledger.rows.contains_key(&object(item)));
    }
    ledger.assert_accounting([0; 3]);
}

#[tokio::test]
async fn definite_conflict_replans_once_against_the_competing_usage_commit() {
    let fixture = Fixture::start([0; 3]).await;
    let epoch = installed(&fixture).await;
    let competing = object(COMPETING);
    fixture.fault(Fault::Concurrent(vec![
        put(
            &competing,
            record::seal(&competing, &fixture.catalog.fingerprint),
        ),
        put(USAGE_KEY, usage([1, 0, 0])),
    ]));

    let outcomes = fixture
        .catalog
        .publish_group(epoch.revision, &batches())
        .await
        .unwrap();
    assert!(matches!(outcomes.as_slice(), [Ok(true), Ok(true)]));

    let ledger = fixture.ledger();
    assert_eq!(
        ledger.calls,
        Calls {
            reads: 2,
            writes: [2, 0, 0],
            committed: 1
        }
    );
    assert!(ledger.rows[&competing].created < ledger.rows[USAGE_KEY].revision);
    assert_group_commit(&ledger, &[FIRST, SECOND, THIRD], 4);
}

#[tokio::test]
async fn persistent_compare_conflicts_fail_the_entire_group() {
    let fixture = Fixture::start([0; 3]).await;
    let epoch = installed(&fixture).await;
    fixture.fault(Fault::BumpUsage);

    let error = fixture
        .catalog
        .publish_group(epoch.revision, &batches())
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Aborted);
    let ledger = fixture.ledger();
    assert_eq!(
        ledger.calls,
        Calls {
            reads: 2,
            writes: [8, 0, 0],
            committed: 0
        }
    );
    super::failure_reads::assert_eight_attempts(
        &ledger,
        &[object(FIRST), object(SECOND), object(THIRD)],
    );
    assert_unpublished(&ledger);
}

#[tokio::test]
async fn lost_commit_reply_is_outer_unavailable_without_replaying_any_batch() {
    let fixture = Fixture::start([0; 3]).await;
    let epoch = installed(&fixture).await;
    fixture.fault(Fault::LoseReply);

    let failure = fixture
        .catalog
        .publish_group(epoch.revision, &batches())
        .await
        .unwrap_err();
    assert_eq!(failure.code(), Code::Unavailable);

    let revision = {
        let ledger = fixture.ledger();
        assert_eq!(
            ledger.calls,
            Calls {
                reads: 1,
                writes: [1, 0, 0],
                committed: 1
            }
        );
        assert_group_commit(&ledger, &[FIRST, SECOND, THIRD], 3);
        ledger.rows[USAGE_KEY].revision
    };
    let reopened = Catalog::new(&fixture.catalog.base).unwrap();
    for (key, size) in [FIRST, SECOND, THIRD] {
        assert_eq!(
            reopened.receipt_revision(key, size).await.unwrap(),
            revision
        );
    }
    let ledger = fixture.ledger();
    assert_eq!(ledger.calls.writes, [1, 0, 0]);
    assert_eq!(ledger.calls.committed, 1);
}

#[tokio::test]
async fn same_generation_turnover_fence_wins_between_group_snapshot_and_commit() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let catalog = &fixture.catalog;
    let original = installed(&fixture).await;
    let enabled = catalog
        .advance(&original, &original.routes.enable_turnover().unwrap(), None)
        .await
        .unwrap();
    let successor = enabled.routes.barrier().unwrap();
    assert_eq!(successor.current, enabled.routes.current);
    assert!(successor.serial() > enabled.routes.serial());
    let successor_bytes = successor.encode(&catalog.base).unwrap();
    fixture.ledger().calls = Calls::default();
    fixture.fault(Fault::Concurrent(vec![put(
        CONFIG,
        successor_bytes.clone(),
    )]));

    let outcomes = catalog
        .publish_group(enabled.revision, &batches())
        .await
        .unwrap();
    assert!(matches!(outcomes.as_slice(), [Ok(false), Ok(false)]));
    let current = catalog.installed().unwrap().unwrap();
    assert!(current.revision > enabled.revision);
    assert_eq!(current.bytes, successor_bytes);
    let ledger = fixture.ledger();
    assert_eq!(ledger.calls.writes, [1, 0, 0]);
    assert_eq!(ledger.calls.committed, 0);
    assert_eq!(ledger.rows[CONFIG].revision, current.revision);
    assert_unpublished(&ledger);
}

#[tokio::test]
async fn group_mutation_fences_both_config_value_and_revision() {
    for fault in [Fault::OtherCluster, Fault::RewriteConfig { lease: 0 }] {
        let fixture = Fixture::start([0; 3]).await;
        let epoch = installed(&fixture).await;
        fixture.fault(fault);

        let error = fixture
            .catalog
            .publish_group(epoch.revision, &batches())
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        let ledger = fixture.ledger();
        assert_eq!(ledger.calls.writes, [1, 0, 0]);
        assert_eq!(ledger.calls.committed, 0);
        assert_unpublished(&ledger);
    }
}

#[tokio::test]
async fn marked_receipt_refuses_its_whole_batch_without_blocking_a_later_batch() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let catalog = &fixture.catalog;
    catalog.publish(&[FIRST]).await.unwrap();
    let original = installed(&fixture).await;
    let enabled = catalog
        .advance(&original, &original.routes.enable_turnover().unwrap(), None)
        .await
        .unwrap();
    let marked_receipt = fixture.ledger().rows[&object(FIRST)].clone();
    let cohort = [(FIRST.0, FIRST.1, marked_receipt.created)];
    let marked = enabled.routes.mark_turnover(cohort.to_vec()).unwrap();
    assert!(
        catalog
            .client
            .turnover(
                (&enabled.bytes, enabled.revision),
                marked.encode(&catalog.base).unwrap(),
                &cohort,
                None,
            )
            .await
            .unwrap()
    );
    let epoch = installed(&fixture).await;
    assert_eq!(epoch.routes.marked(), &cohort);

    let outcomes = catalog
        .publish_group(epoch.revision, &batches())
        .await
        .unwrap();
    let [Err(blocked), Ok(true)] = outcomes.as_slice() else {
        panic!("expected only the marked caller to fail: {outcomes:?}");
    };
    assert_eq!(blocked.code(), Code::FailedPrecondition);
    {
        let ledger = fixture.ledger();
        assert_eq!(
            ledger.calls,
            Calls {
                reads: 1,
                writes: [1, 0, 0],
                committed: 1
            }
        );
        assert_eq!(
            ledger.rows[&object(FIRST)].encode_to_vec(),
            marked_receipt.encode_to_vec()
        );
        assert!(!ledger.rows.contains_key(&object(SECOND)));
        assert_eq!(ledger.rows[CONFIG].revision, epoch.revision);
        assert_group_commit(&ledger, &[THIRD], 2);
    }
    assert_eq!(
        catalog.receipt_revision(FIRST.0, FIRST.1).await.unwrap(),
        marked_receipt.created
    );
}

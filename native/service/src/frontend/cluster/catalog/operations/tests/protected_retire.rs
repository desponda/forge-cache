//! The fake voter executes the real catalog comparisons. Its bounded grace
//! gates stop before the historical action scan and destructive transaction.
use super::*;
use crate::{
    api::{ActionResult, Digest as ApiDigest, OutputFile},
    frontend::cluster::catalog::{routes::Candidate, routing::Epoch, turnover::retire_after},
};
use std::time::Duration;
use tokio::{sync::oneshot, time::timeout};

const WAIT: Duration = Duration::from_secs(5);

async fn protect(catalog: &Catalog, active: &Epoch) -> Arc<Epoch> {
    let next = active.routes.protect_turnover().unwrap();
    let protected = catalog.advance(active, &next, None).await.unwrap();
    assert!(protected.routes.protected_turnover());
    assert_eq!(protected.routes.serial(), active.routes.serial() + 1);
    protected
}

async fn mark(catalog: &Catalog, active: &Epoch, cohort: &[Candidate]) -> Arc<Epoch> {
    let next = active.routes.mark_turnover(cohort.to_vec()).unwrap();
    assert!(
        catalog
            .client
            .turnover(
                (&active.bytes, active.revision),
                next.encode(&catalog.base).unwrap(),
                cohort,
                None,
            )
            .await
            .unwrap()
    );
    let observed = catalog.snapshot(&[]).await.unwrap().epoch;
    assert_eq!(observed.routes.marked(), cohort);
    assert_eq!(
        observed.routes.protected_turnover(),
        active.routes.protected_turnover()
    );
    observed
}

async fn marked_protected(fixture: &Fixture) -> (Arc<Epoch>, [Candidate; 1]) {
    let catalog = &fixture.catalog;
    let active = catalog.snapshot(&[]).await.unwrap().epoch;
    let protected = protect(catalog, &active).await;
    let created = catalog.receipt_revision(FIRST.0, FIRST.1).await.unwrap();
    let cohort = [(FIRST.0, FIRST.1, created)];
    (mark(catalog, &protected, &cohort).await, cohort)
}

fn write_counts(fixture: &Fixture) -> ([usize; 3], usize) {
    let ledger = fixture.ledger();
    (ledger.calls.writes, ledger.calls.committed)
}

fn receipt(fixture: &Fixture) -> Vec<u8> {
    fixture.ledger().rows[&object(FIRST)].encode_to_vec()
}

async fn refuse_without_wait(catalog: &Catalog, epoch: &Epoch) -> String {
    timeout(
        WAIT,
        retire_after(catalog, epoch, async {
            panic!("ineligible retirement entered the grace wait");
        }),
    )
    .await
    .unwrap()
    .unwrap_err()
    .to_string()
}

#[tokio::test]
async fn protected_retirement_checks_profile_mark_and_selected_debt_before_wait() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let catalog = &fixture.catalog;
    catalog.publish(&[FIRST]).await.unwrap();
    let original = receipt(&fixture);
    let active = catalog.snapshot(&[]).await.unwrap().epoch;
    let enabled = catalog
        .advance(&active, &active.routes.enable_turnover().unwrap(), None)
        .await
        .unwrap();
    let created = catalog.receipt_revision(FIRST.0, FIRST.1).await.unwrap();
    let cohort = [(FIRST.0, FIRST.1, created)];
    let legacy_mark = mark(catalog, &enabled, &cohort).await;
    let writes = write_counts(&fixture);
    assert!(!refuse_without_wait(catalog, &legacy_mark).await.is_empty());
    assert_eq!(write_counts(&fixture), writes);

    let cancelled = catalog
        .advance(
            &legacy_mark,
            &legacy_mark.routes.clear_turnover().unwrap(),
            None,
        )
        .await
        .unwrap();
    let protected = protect(catalog, &cancelled).await;
    let writes = write_counts(&fixture);
    assert!(!refuse_without_wait(catalog, &protected).await.is_empty());
    assert_eq!(write_counts(&fixture), writes);

    let marked = mark(catalog, &protected, &cohort).await;
    let ticket = record::ticket(FIRST.0, FIRST.1);
    // Normal ticket admission already refuses a marked receipt. Inject an
    // independently sealed ticket to exercise retirement's own check.
    fixture.ledger().write([
        put(&ticket, record::seal(&ticket, &catalog.fingerprint)),
        put(record::DEBT_COUNT, record::count_bytes(1)),
        put(USAGE_KEY, usage([1, 0, 0])),
    ]);
    let writes = write_counts(&fixture);
    let error = refuse_without_wait(catalog, &marked).await;
    assert!(error.contains("repair"), "{error}");
    assert_eq!(write_counts(&fixture), writes);
    assert_eq!(receipt(&fixture), original);
    assert_eq!(catalog.repair_snapshot().await.unwrap().1, 1);
}

#[tokio::test]
async fn protected_retirement_refuses_a_recreated_receipt_before_wait() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let catalog = &fixture.catalog;
    catalog.publish(&[FIRST]).await.unwrap();
    let (marked, cohort) = marked_protected(&fixture).await;
    let key = object(FIRST);
    {
        let mut voter = fixture.ledger();
        let original = voter.rows[&key].value.clone();
        // This is an injected broken writer, not a legal v4 publication.
        // Preserve the mark and account for the replacement as one receipt.
        drop(voter.apply_mutations([
            Op::delete(key.clone()).op.unwrap(),
            RequestOp::Put(put(USAGE_KEY, usage([0, 0, 0]))),
        ]));
        voter.write([put(&key, original), put(USAGE_KEY, usage([1, 0, 0]))]);
        assert!(voter.rows[&key].created > cohort[0].2);
    }
    let before = (receipt(&fixture), write_counts(&fixture));
    let error = refuse_without_wait(catalog, &marked).await;
    assert!(error.contains("receipt"), "{error}");
    assert_eq!((receipt(&fixture), write_counts(&fixture)), before);
}

#[tokio::test]
async fn protected_retirement_wait_requires_exact_mark_even_after_identical_remark() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let catalog = &fixture.catalog;
    catalog.publish(&[FIRST]).await.unwrap();
    let (marked, cohort) = marked_protected(&fixture).await;
    let peer = Catalog::new(&catalog.base).unwrap();
    let original = receipt(&fixture);
    let writes = write_counts(&fixture);
    let (enter, entered) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let retirement = retire_after(catalog, &marked, async {
        enter.send(()).unwrap();
        released.await.unwrap();
    });
    let (outcome, after) = timeout(WAIT, async {
        tokio::join!(retirement, async {
            entered.await.unwrap();
            assert_eq!(receipt(&fixture), original);
            assert_eq!(write_counts(&fixture), writes);

            // Use the same catalog client for unrelated traffic, so the
            // waiting operation cannot monopolize its metadata admission.
            catalog.require(&[FIRST]).await.unwrap();
            catalog.publish(&[SECOND]).await.unwrap();
            catalog.require(&[SECOND]).await.unwrap();
            let cancelled = peer
                .advance(&marked, &marked.routes.clear_turnover().unwrap(), None)
                .await
                .unwrap();
            let renewed = mark(&peer, &cancelled, &cohort).await;
            assert!(renewed.revision > marked.revision);
            assert_eq!(renewed.routes.marked(), marked.routes.marked());
            let after = write_counts(&fixture);
            release.send(()).unwrap();
            after
        })
    })
    .await
    .unwrap();

    assert!(
        outcome.is_err(),
        "old wait authorized an identical new mark"
    );
    assert!(!refuse_without_wait(&peer, &marked).await.is_empty());
    assert_eq!(write_counts(&fixture), after);
    assert_eq!(receipt(&fixture), original);
    assert_eq!(
        peer.snapshot(&[]).await.unwrap().epoch.routes.marked(),
        &cohort
    );
}

#[tokio::test]
async fn every_protected_retirement_coordinator_waits_on_the_same_durable_mark() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let catalog = &fixture.catalog;
    // Keep a genuine action reference live across both attempts. The
    // production scan must still decide eligibility after either wait.
    catalog.publish(&[FIRST]).await.unwrap();
    let action = ActionResult {
        output_files: vec![OutputFile {
            path: "out".into(),
            digest: Some(ApiDigest {
                hash: "01".repeat(32),
                size_bytes: FIRST.1 as i64,
            }),
            ..Default::default()
        }],
        ..Default::default()
    }
    .encode_to_vec();
    catalog.put_action(ACTION, 1, &action).await.unwrap();
    let (before, cohort) = marked_protected(&fixture).await;
    let snapshot = fixture.ledger().rows.clone();

    for _ in 0..2 {
        let coordinator = Catalog::new(&catalog.base).unwrap();
        let current = coordinator.snapshot(&[]).await.unwrap().epoch;
        assert_eq!(current.revision, before.revision);
        assert_eq!(current.routes.marked(), &cohort);
        let (enter, entered) = oneshot::channel();
        let mut attempt = Box::pin(retire_after(&coordinator, &current, async {
            enter.send(()).unwrap();
            std::future::pending::<()>().await;
        }));
        timeout(WAIT, async {
            tokio::select! {
                result = &mut attempt => panic!("coordinator bypassed grace: {result:?}"),
                result = entered => result.unwrap(),
            }
        })
        .await
        .unwrap();
        drop(attempt);
        let voter = fixture.ledger();
        assert_eq!(voter.rows.len(), snapshot.len());
        for (key, prior) in &snapshot {
            assert_eq!(voter.rows[key].encode_to_vec(), prior.encode_to_vec());
        }
    }
}

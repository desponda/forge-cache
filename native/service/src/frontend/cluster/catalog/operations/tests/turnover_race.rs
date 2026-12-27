use super::*;
use crate::{
    api::{ActionResult, Digest as ApiDigest, OutputFile},
    frontend::cluster::catalog::{Publication, base_router, routing::Epoch},
};

async fn enable(catalog: &Catalog) -> Arc<Epoch> {
    let active = catalog.snapshot(&[]).await.unwrap().epoch;
    catalog
        .advance(&active, &active.routes.enable_turnover().unwrap(), None)
        .await
        .unwrap()
}

fn attempts(fixture: &Fixture) -> (usize, usize) {
    let ledger = fixture.ledger();
    (ledger.calls.writes.iter().sum(), ledger.calls.committed)
}

#[tokio::test]
async fn stale_full_ack_cannot_republish_a_withdrawn_receipt_with_unchanged_pins() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let operator = &fixture.catalog;
    operator.publish(&[FIRST, SECOND]).await.unwrap();
    let enabled = enable(operator).await;
    let (created, survivor) = {
        let ledger = fixture.ledger();
        (
            ledger.rows[&object(FIRST)].created,
            ledger.rows[&object(SECOND)].encode_to_vec(),
        )
    };

    // This is a duplicate at admission, but v3 still fences its owner ACKs.
    let writer = Arc::new(Catalog::new(&operator.base).unwrap());
    let root = base_router(writer.clone()).unwrap();
    assert!(
        writer
            .preflight(&[FIRST, SECOND])
            .await
            .unwrap()
            .missing
            .is_empty()
    );
    let (admitted, revision) = root.routed().unwrap();
    assert_eq!(revision, enabled.revision);
    assert_eq!(admitted.receipt_serial(), enabled.routes.serial());

    let cohort = [(FIRST.0, FIRST.1, created)];
    let marked = enabled.routes.mark_turnover(cohort.to_vec()).unwrap();
    assert!(
        operator
            .client
            .turnover(
                &enabled,
                marked.encode(&operator.base).unwrap(),
                &cohort,
                None,
            )
            .await
            .unwrap()
    );
    let marked_epoch = operator.snapshot(&[]).await.unwrap().epoch;
    assert_eq!(marked_epoch.routes.marked(), &cohort);
    let cleared = marked.clear_turnover().unwrap();
    {
        // The shared fixture's RPC validator does not accept receipt deletes.
        // Inject the competing withdrawal as one ledger transaction, while
        // running the delayed writer through the real routed publication path.
        let ops = [
            Op::put(CONFIG.to_vec(), cleared.encode(&operator.base).unwrap()),
            Op::delete(object(FIRST)),
            Op::put(USAGE_KEY.to_vec(), usage([1, 0, 0])),
        ];
        let mut ledger = fixture.ledger();
        assert_eq!(ledger.rows[&object(FIRST)].revision, created);
        assert!(!ledger.rows.contains_key(&record::ticket(FIRST.0, FIRST.1)));
        drop(ledger.apply_mutations(ops.into_iter().map(|op| op.op.unwrap())));
        ledger.assert_accounting([1, 0, 0]);
    }
    let withdrawn = operator.snapshot(&[]).await.unwrap().epoch;
    let barrier = operator
        .advance(&withdrawn, &cleared.barrier().unwrap(), None)
        .await
        .unwrap();
    assert_eq!(barrier.routes.current.ids, enabled.routes.current.ids);
    assert!(barrier.routes.serial() > admitted.receipt_serial());

    let before = attempts(&fixture);
    let error = root
        .publish_routed(
            &writer,
            &admitted,
            revision,
            Publication::Batch(&[FIRST, SECOND]),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Aborted);
    assert_eq!(
        error.message(),
        "receipt lifecycle changed during owner writes"
    );
    assert_eq!(attempts(&fixture), before);
    {
        let ledger = fixture.ledger();
        assert_eq!(ledger.revision, barrier.revision);
        assert!(!ledger.rows.contains_key(&object(FIRST)));
        assert_eq!(ledger.rows[&object(SECOND)].encode_to_vec(), survivor);
        ledger.assert_accounting([1, 0, 0]);
    }
    assert_eq!(
        writer.require(&[SECOND]).await.unwrap(),
        barrier.routes.serial()
    );

    // A fresh admission on the same router can publish a new incarnation.
    let missing = writer.preflight(&[FIRST, SECOND]).await.unwrap().missing;
    assert_eq!(missing, HashSet::from([FIRST]));
    let (fresh, revision) = root.routed().unwrap();
    assert_eq!(revision, barrier.revision);
    assert_eq!(fresh.receipt_serial(), barrier.routes.serial());
    root.publish_routed(
        &writer,
        &fresh,
        revision,
        Publication::Batch(&[FIRST, SECOND]),
    )
    .await
    .unwrap();
    assert_eq!(attempts(&fixture), (before.0 + 1, before.1 + 1));
    let ledger = fixture.ledger();
    assert!(ledger.rows[&object(FIRST)].created > barrier.revision);
    assert_eq!(ledger.rows[&object(SECOND)].encode_to_vec(), survivor);
    ledger.assert_accounting([2, 0, 0]);
}

#[tokio::test]
async fn a_mark_wins_at_the_dependent_action_publication_compare() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let catalog = &fixture.catalog;
    catalog.publish(&[FIRST]).await.unwrap();
    let enabled = enable(catalog).await;
    let created = catalog.receipt_revision(FIRST.0, FIRST.1).await.unwrap();
    let marked = enabled
        .routes
        .mark_turnover(vec![(FIRST.0, FIRST.1, created)])
        .unwrap();
    let bytes = marked.encode(&catalog.base).unwrap();
    let action = ActionResult {
        output_files: vec![OutputFile {
            path: "out".into(),
            digest: Some(ApiDigest {
                hash: "01".repeat(32),
                size_bytes: 400,
            }),
            ..Default::default()
        }],
        ..Default::default()
    }
    .encode_to_vec();
    assert_eq!(
        crate::actions::stored_dependencies(&action).unwrap(),
        [FIRST]
    );
    assert_eq!(
        catalog.require(&[FIRST]).await.unwrap(),
        enabled.routes.serial()
    );

    let key = record::action_key(ACTION, 0);
    let before = attempts(&fixture);
    fixture.fault(Fault::Concurrent(vec![put(CONFIG, bytes.clone())]));
    assert!(
        !catalog
            .put_action_at(ACTION, 0, &action, Some(enabled.revision))
            .await
            .unwrap()
    );
    assert_eq!(attempts(&fixture), (before.0 + 1, before.1));
    let current = catalog.snapshot(&[]).await.unwrap().epoch;
    assert_eq!(current.bytes, bytes);
    assert!(current.revision > enabled.revision);
    let blocked = catalog
        .put_action_at(ACTION, 0, &action, Some(current.revision))
        .await
        .unwrap_err();
    assert_eq!(blocked.code(), Code::FailedPrecondition);
    assert_eq!(blocked.message(), "object is marked for retirement");
    assert_eq!(attempts(&fixture), (before.0 + 1, before.1));
    {
        let ledger = fixture.ledger();
        assert!(!ledger.rows.contains_key(&key));
        assert_eq!(ledger.rows[&object(FIRST)].created, created);
        ledger.assert_accounting([1, 0, 0]);
    }

    // Cancel the mark without withdrawing the dependency. A newly
    // admitted action can then publish the exact same valid result.
    let cleared = catalog
        .advance(&current, &marked.clear_turnover().unwrap(), None)
        .await
        .unwrap();
    assert_eq!(
        catalog.require(&[FIRST]).await.unwrap(),
        cleared.routes.serial()
    );
    assert!(
        catalog
            .put_action_at(ACTION, 0, &action, Some(cleared.revision))
            .await
            .unwrap()
    );
    assert_eq!(catalog.action(ACTION, 0).await.unwrap(), action);
    fixture
        .ledger()
        .assert_accounting([1, 1, action.len() as u64]);
}

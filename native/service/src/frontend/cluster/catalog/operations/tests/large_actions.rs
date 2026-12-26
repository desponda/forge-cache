use super::*;
use crate::api;

#[tokio::test]
async fn publication_requires_receipts_even_on_duplicate_and_proof_from_exact_config() {
    let fixture = Fixture::start_profile([0; 3], true, true).await;
    let catalog = &fixture.catalog;
    let large: Blob = ([0xa5; 32], 128 << 20);
    let action = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "large.out".into(),
            digest: Some(api::Digest {
                hash: "a5".repeat(32),
                size_bytes: large.1 as i64,
            }),
            ..Default::default()
        }],
        ..Default::default()
    }
    .encode_to_vec();
    let action_key = record::action_key(ACTION, 0);
    let revision = catalog.snapshot(&[]).await.unwrap().epoch.revision;
    assert_eq!(catalog.action_profile(), OutputProfile::Large);

    for proof in [None, Some(revision)] {
        let error = catalog
            .put_action_at(ACTION, 0, &action, proof)
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        let ledger = fixture.ledger();
        assert!(!ledger.rows.contains_key(&action_key));
        ledger.assert_accounting([0; 3]);
        assert_eq!(ledger.calls.committed, 0);
    }

    catalog.publish(&[large]).await.unwrap();
    assert!(
        !catalog
            .put_action_at(ACTION, 0, &action, Some(revision + 1))
            .await
            .unwrap()
    );
    assert!(
        catalog
            .put_action_at(ACTION, 0, &action, Some(revision))
            .await
            .unwrap()
    );
    assert_eq!(
        catalog.action_at(ACTION, 0).await.unwrap(),
        (action.clone(), revision)
    );
    catalog.confirm_action_epoch(revision).await.unwrap();
    assert_eq!(
        catalog
            .confirm_action_epoch(revision + 1)
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    assert!(
        catalog
            .put_action_at(ACTION, 0, &action, Some(revision))
            .await
            .unwrap()
    );
    let removed = {
        let mut ledger = fixture.ledger();
        assert_eq!(ledger.rows[&action_key].version, 1);
        ledger.assert_accounting([1, 1, action.len() as u64]);
        assert_eq!(ledger.calls.committed, 2);

        // Simulate a damaged catalog that has lost only the receipt. An
        // identical ActionResult must not get a successful duplicate reply.
        ledger.rows.remove(&object(large)).unwrap()
    };
    assert_eq!(
        catalog
            .put_action_at(ACTION, 0, &action, Some(revision))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    let mut ledger = fixture.ledger();
    assert!(!ledger.rows.contains_key(&object(large)));
    ledger.rows.insert(object(large), removed);
    assert_eq!(ledger.rows[&action_key].version, 1);
    ledger.assert_accounting([1, 1, action.len() as u64]);
    assert_eq!(ledger.calls.committed, 2);
}

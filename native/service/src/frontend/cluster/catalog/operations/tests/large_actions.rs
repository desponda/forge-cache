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

#[tokio::test]
async fn moving_tree_leaf_requires_target_proof_and_reproof_after_activation() {
    use crate::{
        actions::Stored,
        api::{GetActionResultRequest, action_cache_server::ActionCache},
        frontend::cluster::actions::large_two_ack_tests::{GrowthOwners, Object},
    };
    use std::time::Duration;

    tokio::time::timeout(Duration::from_secs(45), async {
        let owners = GrowthOwners::new().await;
        let fixture = Fixture::start_on([0; 3], true, true, owners.source).await;
        let catalog = &fixture.catalog;
        let writer = Arc::new(Catalog::new(&catalog.base).unwrap());
        let router = owners.router(writer.clone());
        let [descriptor, leaf] = owners.edges;
        let key = record::action_key(ACTION, 0);
        let prior = api::ActionResult {
            exit_code: 17,
            ..Default::default()
        }
        .encode_to_vec();

        let active = catalog.snapshot(&[]).await.unwrap().epoch;
        catalog.publish(&[descriptor]).await.unwrap();
        assert!(
            catalog
                .put_action_at(ACTION, 0, &prior, Some(active.revision))
                .await
                .unwrap()
        );
        let next = active
            .routes
            .begin(&catalog.base, owners.target, [[4; 32], [5; 32], [6; 32]], 1)
            .unwrap();
        let pending = catalog.advance(&active, &next, None).await.unwrap();
        let source_tree = [(Object::Tree, 0), (Object::Tree, 1), (Object::Tree, 2)];
        let source_leaf = [(Object::Large, 0), (Object::Large, 1), (Object::Large, 2)];
        let target_leaf = [(Object::Large, 3), (Object::Large, 4), (Object::Large, 5)];

        // The bytes exist on all owner fixtures, but an unpublished
        // descendant must be stopped before any leaf read.
        let error = owners.publish(&router, ACTION).await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        assert_eq!(owners.visits(), source_tree);
        catalog.publish(&[leaf]).await.unwrap();

        owners.fault(Some((Object::Large, 5, Code::DataLoss)));
        let error = owners.publish(&router, ACTION).await.unwrap_err();
        assert_eq!(error.code(), Code::DataLoss);
        assert_eq!(
            owners.visits(),
            [source_tree, source_leaf, target_leaf].concat()
        );
        {
            let ledger = fixture.ledger();
            assert_eq!(ledger.rows[CONFIG].revision, pending.revision);
            assert_eq!(ledger.rows[&key].version, 1);
            assert_eq!(
                record::open_action(&key, &ledger.rows[&key].value).unwrap(),
                prior.as_slice()
            );
            ledger.assert_accounting([2, 1, prior.len() as u64]);
        }

        owners.fault(None);
        let worker = catalog.claim(&pending, None).await.unwrap();
        let finished = pending
            .routes
            .finish()
            .unwrap()
            .encode(&catalog.base)
            .unwrap();
        {
            // Preserve the fixture's 32-operation tripwire for each phase.
            let mut ledger = fixture.ledger();
            let setup = std::mem::take(&mut ledger.calls);
            assert_eq!(setup.committed, 5);
        }
        // Model the claimed worker winning at the action's CONFIG CAS,
        // after the full pending action proof and before its metadata write.
        fixture.fault(Fault::Concurrent(vec![put(CONFIG, finished.clone())]));
        owners.publish(&router, ACTION).await.unwrap();
        assert_eq!(
            owners.visits(),
            [
                source_tree,
                source_leaf,
                target_leaf,
                source_tree,
                target_leaf
            ]
            .concat()
        );

        // Inspect exact sealed metadata independently of the public hit.
        {
            let ledger = fixture.ledger();
            assert_eq!(ledger.rows[CONFIG].revision, worker.0 + 1);
            assert_eq!(ledger.rows[CONFIG].value, finished);
            assert_eq!(ledger.rows[&key].version, 2);
            assert_eq!(ledger.calls.committed, 1);
            assert_eq!(ledger.calls.writes.iter().sum::<usize>(), 2);
            let stored = record::open_action(&key, &ledger.rows[&key].value).unwrap();
            let decoded = Stored::decode(stored).unwrap();
            let mut expected = owners.edges.to_vec();
            expected.sort_unstable();
            assert_eq!(&decoded.result, owners.result());
            assert_eq!(decoded.edges, Some(expected));
            ledger.assert_accounting([2, 1, stored.len() as u64]);
        }

        let hit = router
            .get_action_result(Request::new(GetActionResultRequest {
                action_digest: Some(api::Digest {
                    hash: "03".repeat(32),
                    size_bytes: 0,
                }),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(&hit, owners.result());
        let lookup = owners.visits();
        assert_eq!(lookup.len(), 2);
        assert!(source_tree.contains(&lookup[0]));
        assert!(target_leaf.contains(&lookup[1]));
    })
    .await
    .unwrap();
}

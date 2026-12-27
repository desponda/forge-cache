//! Exercise the real protected-retirement fences over the bounded fake voter.
use super::*;
use crate::{
    api::{ActionResult, Digest, OutputFile},
    frontend::cluster::catalog::turnover::retire_after,
};
use forge_service::store::LARGE_OBJECT_LIMIT;
use std::time::Duration;
use tokio::{sync::oneshot, time::timeout};

const LARGE: Blob = ([0xa5; 32], LARGE_OBJECT_LIMIT as u64);

#[derive(Debug, PartialEq, Eq)]
struct DurableState {
    revision: i64,
    writes: [usize; 3],
    committed: usize,
    rows: BTreeMap<Vec<u8>, Vec<u8>>,
}

fn durable_state(fixture: &Fixture) -> DurableState {
    let voter = fixture.ledger();
    DurableState {
        revision: voter.revision,
        writes: voter.calls.writes,
        committed: voter.calls.committed,
        rows: voter
            .rows
            .iter()
            .map(|(key, row)| (key.clone(), row.encode_to_vec()))
            .collect(),
    }
}

#[tokio::test]
async fn large_grace_restarted_worker_rechecks_receipt_incarnation_after_waiting() {
    timeout(Duration::from_secs(5), async {
        let fixture = Fixture::start_profile([0; 3], true, true).await;
        let catalog = &fixture.catalog;
        let active = catalog.snapshot(&[]).await.unwrap().epoch;
        catalog.publish(&[FIRST, LARGE]).await.unwrap();
        let action = ActionResult {
            output_files: vec![OutputFile {
                path: "large.out".into(),
                digest: Some(Digest {
                    hash: "a5".repeat(32),
                    size_bytes: LARGE.1 as i64,
                }),
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec();
        assert!(
            catalog
                .put_action_at(ACTION, 0, &action, Some(active.revision))
                .await
                .unwrap()
        );

        let protected = catalog
            .advance(&active, &active.routes.protect_turnover().unwrap(), None)
            .await
            .unwrap();
        assert!(protected.routes.protected_turnover());
        assert!(protected.bytes.starts_with(b"forge-catalog-routes-v5\0"));
        let cohort = [
            (
                FIRST.0,
                FIRST.1,
                catalog.receipt_revision(FIRST.0, FIRST.1).await.unwrap(),
            ),
            (
                LARGE.0,
                LARGE.1,
                catalog.receipt_revision(LARGE.0, LARGE.1).await.unwrap(),
            ),
        ];
        let mark = protected.routes.mark_turnover(cohort.to_vec()).unwrap();
        assert!(
            catalog
                .client
                .turnover(
                    &protected,
                    mark.encode(&catalog.base).unwrap(),
                    &cohort,
                    None,
                )
                .await
                .unwrap()
        );
        let marked = catalog.snapshot(&[]).await.unwrap().epoch;
        assert_eq!(marked.routes.marked(), &cohort);
        let before = durable_state(&fixture);

        {
            let coordinator = Catalog::new(&catalog.base).unwrap();
            let epoch = coordinator.snapshot(&[]).await.unwrap().epoch;
            assert_eq!(epoch.revision, marked.revision);
            let (enter, entered) = oneshot::channel();
            let (release, released) = oneshot::channel::<()>();
            let mut attempt = Box::pin(retire_after(&coordinator, &epoch, async {
                enter.send(()).unwrap();
                released.await.unwrap();
            }));
            tokio::select! {
                result = &mut attempt => panic!("first worker bypassed grace: {result:?}"),
                result = entered => result.unwrap(),
            }
            drop(attempt);
            assert!(
                release.send(()).is_err(),
                "the abandoned wait is still live"
            );
        }
        assert_eq!(durable_state(&fixture), before);

        let resumed = Catalog::new(&catalog.base).unwrap();
        let epoch = resumed.snapshot(&[]).await.unwrap().epoch;
        assert_eq!(epoch.revision, marked.revision);
        assert_eq!(epoch.bytes, marked.bytes);
        let (enter, entered) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let attempt = retire_after(&resumed, &epoch, async {
            enter.send(()).unwrap();
            released.await.unwrap();
        });
        let (outcome, after_recreation) = tokio::join!(attempt, async {
            entered
                .await
                .expect("the replacement worker must enter its own grace wait");
            assert_eq!(durable_state(&fixture), before);

            // Model a broken writer recreating only the large receipt after
            // the replacement worker's pre-grace check. The key, sealed
            // value, mark and usage are identical, but creation is newer.
            let key = object(LARGE);
            {
                let mut voter = fixture.ledger();
                let sealed = voter.rows[&key].value.clone();
                drop(voter.apply_mutations([Op::delete(key.clone()).op.unwrap()]));
                // Keep the usage watermark current. Otherwise the snapshot
                // fails its accounting check before it can compare births.
                let usage = voter.rows[USAGE_KEY].value.clone();
                voter.write([put(&key, sealed), put(USAGE_KEY, usage)]);
                assert!(voter.rows[&key].created > cohort[1].2);
                assert_eq!(voter.rows[CONFIG].revision, marked.revision);
                voter.assert_accounting([2, 1, action.len() as u64]);
            }
            let state = durable_state(&fixture);
            release.send(()).unwrap();
            state
        });
        let error = outcome.expect_err("a wait cannot authorize a different receipt incarnation");
        assert_eq!(
            error.to_string(),
            "receipt differs from the selected revision"
        );
        assert_eq!(durable_state(&fixture), after_recreation);
    })
    .await
    .expect("large protected retirement test timed out");
}

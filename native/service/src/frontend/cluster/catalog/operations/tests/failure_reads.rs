//! Independent failure-branch checks at the pinned-client transaction boundary.
use super::*;

const THIRD: Blob = ([3; 32], 560);

pub(super) fn assert_eight_attempts(ledger: &Ledger, snapshot: &[Vec<u8>]) {
    let mut expected = snapshot.to_vec();
    expected.extend([CONFIG.to_vec(), USAGE_KEY.to_vec()]);
    let [first, middle @ .., last] = ledger.failure_branches.as_slice() else {
        panic!("missing mutation attempts");
    };
    assert!(first.is_empty(), "first attempt sent failure reads");
    assert!(last.is_empty(), "last attempt sent failure reads");
    assert_eq!(middle.len(), 6);
    for (index, branch) in middle.iter().enumerate() {
        assert_eq!(
            branch,
            &expected,
            "incorrect failure reads at attempt {}",
            index + 2
        );
    }
}

fn ticket((digest, size): Blob) -> Vec<u8> {
    [FIXTURE_DEBT_PREFIX, &digest[..], &size.to_be_bytes()].concat()
}

#[tokio::test]
async fn persistent_degraded_conflicts_read_pairs_in_original_order_without_publishing() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let catalog = &fixture.catalog;
    catalog.publish(&[FIRST]).await.unwrap();
    let resident = {
        let mut ledger = fixture.ledger();
        ledger.calls = Calls::default();
        ledger.failure_branches.clear();
        ledger.rows[&object(FIRST)].encode_to_vec()
    };
    fixture.fault(Fault::BumpUsage);

    // Include a resident receipt after a new key. Its value must participate
    // in the refreshed snapshot even though the mutation cannot rewrite it.
    assert_eq!(
        catalog
            .enqueue_repairs(1, &[SECOND, FIRST])
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    let ledger = fixture.ledger();
    assert_eq!(
        ledger.calls,
        Calls {
            reads: 2,
            writes: [8, 0, 0],
            committed: 0
        }
    );
    assert_eight_attempts(
        &ledger,
        &[
            FIXTURE_DEBT_KEY.to_vec(),
            object(SECOND),
            ticket(SECOND),
            object(FIRST),
            ticket(FIRST),
        ],
    );
    assert_eq!(ledger.rows[&object(FIRST)].encode_to_vec(), resident);
    for key in [object(SECOND), ticket(FIRST), ticket(SECOND)] {
        assert!(!ledger.rows.contains_key(&key));
    }
    ledger.assert_accounting([1, 0, 0]);
}

#[tokio::test]
async fn returned_snapshot_reprices_a_group_after_the_second_compare_loss() {
    let fixture = Fixture::start([OBJECT_LIMIT - 2, 0, 0]).await;
    let catalog = &fixture.catalog;
    let revision = catalog.snapshot(&[]).await.unwrap().epoch.revision;
    fixture.ledger().calls = Calls::default();
    let competing = object(THIRD);
    fixture.fault(Fault::BumpThenReplace(vec![
        put(&competing, record::seal(&competing, &catalog.fingerprint)),
        put(USAGE_KEY, usage([OBJECT_LIMIT - 1, 0, 0])),
    ]));

    let result = catalog
        .publish_group(revision, &[vec![SECOND, FIRST], vec![FIRST], vec![THIRD]])
        .await
        .unwrap();
    assert_eq!(
        result
            .into_iter()
            .map(|result| result.map_err(|error| error.code()))
            .collect::<Vec<_>>(),
        [Err(Code::ResourceExhausted), Ok(true), Ok(true)]
    );
    let ledger = fixture.ledger();
    assert_eq!(
        ledger.calls,
        Calls {
            reads: 2,
            writes: [3, 0, 0],
            committed: 1
        }
    );
    let paired_snapshot = vec![
        object(SECOND),
        object(FIRST),
        object(THIRD),
        CONFIG.to_vec(),
        USAGE_KEY.to_vec(),
    ];
    assert_eq!(
        ledger.failure_branches,
        [Vec::new(), paired_snapshot.clone(), paired_snapshot]
    );
    assert!(!ledger.rows.contains_key(&object(SECOND)));
    assert!(ledger.rows[&competing].revision < ledger.rows[&object(FIRST)].revision);
    ledger.assert_accounting([OBJECT_LIMIT, 0, 0]);
}

#[tokio::test]
async fn malformed_or_lost_failure_response_cannot_trigger_another_mutation() {
    for (bad_reply, expected) in [
        (BadFailureReply::MissingRow, Code::DataLoss),
        (BadFailureReply::WrongOrder, Code::DataLoss),
        (BadFailureReply::LostReply, Code::Unavailable),
    ] {
        let fixture = Fixture::start([0; 3]).await;
        fixture.fault(Fault::BumpUsageWithFailure(bad_reply));
        let result = fixture.catalog.publish(&[SECOND, FIRST]).await.unwrap_err();
        assert_eq!(result.code(), expected, "{result}");
        let ledger = fixture.ledger();
        assert_eq!(
            ledger.calls,
            Calls {
                reads: 2,
                writes: [2, 0, 0],
                committed: 0
            }
        );
        assert_eq!(
            ledger.failure_branches,
            [
                Vec::new(),
                vec![
                    object(SECOND),
                    object(FIRST),
                    CONFIG.to_vec(),
                    USAGE_KEY.to_vec()
                ]
            ]
        );
        assert_eq!(ledger.rows.len(), 2);
        ledger.assert_accounting([0; 3]);
    }
}

async fn rejects_nonadvancing_failure_read(degraded: bool, rollback: i64) {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let catalog = &fixture.catalog;
    let key = object(FIRST);
    catalog.publish(&[FIRST, SECOND]).await.unwrap();
    let initial = catalog.snapshot(&[]).await.unwrap().epoch;
    let enabled = initial.routes.enable_turnover().unwrap();
    let retired = fixture.ledger().rows[&key].clone();
    let marked = enabled
        .mark_turnover(vec![(FIRST.0, FIRST.1, retired.created)])
        .unwrap();
    {
        let mut ledger = fixture.ledger();
        ledger.write([put(CONFIG, enabled.encode(&catalog.base).unwrap())]);
        ledger.write([put(CONFIG, marked.encode(&catalog.base).unwrap())]);
        // Seed the same atomic retirement as turnover_race. The fixture's
        // generic mutation RPC deliberately refuses receipt deletes.
        let ops = [
            Op::put(
                CONFIG.to_vec(),
                marked
                    .clear_turnover()
                    .unwrap()
                    .encode(&catalog.base)
                    .unwrap(),
            ),
            Op::delete(key.clone()),
            Op::put(USAGE_KEY.to_vec(), usage([1, 0, 0])),
        ];
        drop(ledger.apply_mutations(ops.into_iter().map(|op| op.op.unwrap())));
        ledger.assert_accounting([1, 0, 0]);
        assert!(!ledger.rows.contains_key(&key));
    }

    let active = catalog.snapshot(&[]).await.unwrap().epoch;
    let mut keys = if degraded {
        vec![FIXTURE_DEBT_KEY.to_vec(), key.clone(), ticket(FIRST)]
    } else {
        vec![key.clone()]
    };
    keys.extend([CONFIG.to_vec(), USAGE_KEY.to_vec()]);
    let initial_cut = {
        let mut ledger = fixture.ledger();
        let mut rows: Vec<_> = keys.iter().map(|key| ledger.point_read(key)).collect();
        // Preserve pinned identities, point-read order, consistent row
        // revisions and the exact, valid seal of the withdrawn receipt.
        rows[usize::from(degraded)] = Reply {
            op: Some(ResponseOp::Read(Read {
                count: 1,
                rows: vec![retired],
                more: false,
            })),
        };
        let cut = ledger.revision;
        ledger.calls = Calls::default();
        ledger.failure_branches.clear();
        // After two bumps the last attempted cut is newer than the
        // initial one. An initial-cut-only check would accept either row.
        let revision = cut + 2 - rollback;
        assert!(revision > cut);
        ledger.fault = Fault::BumpUsageWithFailure(BadFailureReply::Stale { revision, rows });
        cut
    };

    let result = if degraded {
        let pins = active
            .routes
            .current
            .ids
            .iter()
            .map(crate::incoming::member_header)
            .collect::<Vec<_>>();
        catalog
            .enqueue_repairs_from(&pins, active.routes.serial(), &[FIRST])
            .await
    } else {
        catalog
            .publish_at(&[FIRST], Some(active.revision))
            .await
            .map(|_| ())
    };
    assert_eq!(
        result.unwrap_err().code(),
        Code::DataLoss,
        "degraded={degraded}, rollback={rollback}"
    );

    let ledger = fixture.ledger();
    assert_eq!(
        ledger.calls,
        Calls {
            reads: 2,
            writes: [3, 0, 0],
            committed: 0
        }
    );
    assert_eq!(ledger.failure_branches, [Vec::new(), keys.clone(), keys]);
    assert_eq!(ledger.revision, initial_cut + 3);
    assert_eq!(ledger.rows[CONFIG].revision, active.revision);
    assert!(!ledger.rows.contains_key(&key));
    assert!(!ledger.rows.contains_key(&ticket(FIRST)));
    ledger.assert_accounting([1, 0, 0]);
}

#[tokio::test]
async fn healthy_compare_rejects_equal_retry_cut() {
    rejects_nonadvancing_failure_read(false, 0).await;
}

#[tokio::test]
async fn healthy_compare_rejects_older_retry_cut() {
    rejects_nonadvancing_failure_read(false, 1).await;
}

#[tokio::test]
async fn degraded_compare_rejects_equal_retry_cut() {
    rejects_nonadvancing_failure_read(true, 0).await;
}

#[tokio::test]
async fn degraded_compare_rejects_older_retry_cut() {
    rejects_nonadvancing_failure_read(true, 1).await;
}

//! Fail closed before reading the historical action prefix or attempting a delete.
use super::*;
use crate::frontend::cluster::catalog::{pressure::tick, routing::Epoch};

const SIZE: u64 = 19;
const FULL: [u64; 3] = [1, ACTION_LIMIT, BYTE_LIMIT];

async fn at_capacity(large: bool) -> (Fixture, Arc<Epoch>) {
    // The rest of the quota represents unrelated rows. Preserve one actual
    // action and one immutable receipt so this fixture can detect a mutation.
    let action = crate::api::ActionResult {
        exit_code: 7,
        ..Default::default()
    }
    .encode_to_vec();
    let baseline = [0, ACTION_LIMIT - 1, BYTE_LIMIT - action.len() as u64];
    let f = Fixture::start_profile(baseline, true, large).await;
    let key = record::action_key(ACTION, SIZE);
    let receipt = object(FIRST);
    {
        let mut ledger = f.ledger();
        ledger.write([
            put(&key, record::seal_action(&key, &action).unwrap()),
            put(&receipt, record::seal(&receipt, &f.catalog.fingerprint)),
            put(USAGE_KEY, usage(FULL)),
        ]);
        ledger.assert_accounting(FULL);
    }
    let snapshot = f.catalog.snapshot(&[]).await.unwrap();
    assert_eq!(snapshot.usage.actions, ACTION_LIMIT);
    assert_eq!(snapshot.usage.action_bytes, BYTE_LIMIT);
    (f, snapshot.epoch)
}

async fn refused(
    f: &Fixture,
    mode: &str,
    (generation, revision): (u64, i64),
    expected: Code,
    snapshot_attempts: usize,
) {
    let encode_rows = |ledger: &Ledger| {
        ledger
            .rows
            .values()
            .map(Message::encode_to_vec)
            .collect::<Vec<_>>()
    };
    let (before, ledger_revision) = {
        let mut ledger = f.ledger();
        ledger.calls = Calls::default();
        (encode_rows(&ledger), ledger.revision)
    };

    let error = tick(
        &f.catalog,
        mode,
        generation,
        revision,
        mode == "watch",
        &mut None,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), expected, "{error}");
    let ledger = f.ledger();
    assert_eq!(ledger.calls.reads, snapshot_attempts, "unexpected sampling");
    ledger.assert_read_only();
    assert_eq!(ledger.revision, ledger_revision);
    assert_eq!(encode_rows(&ledger), before);
}

#[tokio::test]
async fn pressure_rejects_wrong_generation_or_placement_revision_before_sampling() {
    let (f, epoch) = at_capacity(true).await;
    let generation = epoch.routes.current.generation;
    let usage_revision = f.ledger().rows[USAGE_KEY].revision;
    assert!(usage_revision > epoch.revision);
    // The usage row moved after bootstrap, but the placement did not.
    for expected in [
        (generation + 1, epoch.revision),
        (generation, usage_revision),
    ] {
        refused(&f, "once", expected, Code::FailedPrecondition, 1).await;
    }
}

#[tokio::test]
async fn pressure_rejects_standard_two_ack_profile_before_sampling() {
    let (f, epoch) = at_capacity(false).await;
    refused(
        &f,
        "once",
        (epoch.routes.current.generation, epoch.revision),
        Code::FailedPrecondition,
        1,
    )
    .await;
}

#[tokio::test]
async fn pressure_rejects_append_and_rebuild_on_their_exact_current_cuts() {
    let (append, active) = at_capacity(true).await;
    let prepared = active
        .routes
        .begin(
            &append.catalog.base,
            [4, 5, 6],
            [[4; 32], [5; 32], [6; 32]],
            1,
        )
        .unwrap();
    let copying = append
        .catalog
        .advance(&active, &prepared, None)
        .await
        .unwrap();
    assert!(copying.routes.next.is_some());

    let (rebuild, active) = at_capacity(true).await;
    let requested = active
        .routes
        .begin_replacement(&rebuild.catalog.base, 1, [2; 32], [9; 32])
        .unwrap();
    let rebuilding = rebuild
        .catalog
        .advance(&active, &requested, None)
        .await
        .unwrap();
    assert_eq!(rebuilding.routes.rebuilding(), Some(1));

    for (fixture, epoch) in [(&append, copying), (&rebuild, rebuilding)] {
        refused(
            fixture,
            "watch",
            (epoch.routes.current.generation, epoch.revision),
            Code::FailedPrecondition,
            1,
        )
        .await;
    }
}

#[tokio::test]
async fn pressure_propagates_snapshot_quorum_failure_and_bad_usage_without_a_delete() {
    let (f, epoch) = at_capacity(true).await;
    let expected = (epoch.routes.current.generation, epoch.revision);
    f.fault(Fault::LoseReads);
    refused(&f, "watch", expected, Code::Unavailable, VOTERS.len()).await;

    f.fault(Fault::None);
    {
        let mut ledger = f.ledger();
        let mut corrupt = ledger.rows[USAGE_KEY].value.clone();
        corrupt[1] ^= 1;
        ledger.write([put(USAGE_KEY, corrupt)]);
    }
    refused(&f, "once", expected, Code::DataLoss, 1).await;
}

//! Call the grouped publication transaction directly. The fixture charges
//! unrelated rows through its baseline and counts every receipt added here.
use super::*;

const THIRD: Blob = ([3; 32], 560);
const FOURTH: Blob = ([4; 32], 640);
const FIFTH: Blob = ([5; 32], 720);
const SIXTH: Blob = ([6; 32], 800);
const SEVENTH: Blob = ([7; 32], 880);

fn outcomes(actual: Vec<Result<bool, Status>>, expected: &[Result<bool, Code>]) {
    let actual: Vec<_> = actual
        .into_iter()
        .map(|result| result.map_err(|error| error.code()))
        .collect();
    assert_eq!(actual.as_slice(), expected);
}

fn calls(fixture: &Fixture) -> [usize; 3] {
    let ledger = fixture.ledger();
    [
        ledger.calls.reads,
        ledger.calls.writes.iter().sum(),
        ledger.calls.committed,
    ]
}

fn receipts(ledger: &Ledger, expected: &[Blob]) {
    let actual: BTreeSet<_> = ledger
        .rows
        .keys()
        .filter(|key| key.starts_with(b"/forge/v1/b/"))
        .cloned()
        .collect();
    let expected: BTreeSet<_> = expected.iter().copied().map(object).collect();
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn full_batches_are_priced_in_fifo_order_and_refusals_reserve_nothing() {
    let fixture = Fixture::start([OBJECT_LIMIT - 4, ACTION_LIMIT, BYTE_LIMIT]).await;
    let catalog = &fixture.catalog;
    catalog.publish(&[FIRST]).await.unwrap();
    let revision = catalog.snapshot(&[]).await.unwrap().epoch.revision;
    let resident = fixture.ledger().rows[&object(FIRST)].encode_to_vec();
    let [reads, writes, commits] = calls(&fixture);

    // Three fresh slots remain. Client 1 needs four, even though part of
    // it overlaps a later caller. Clients 2 and 3 together need three.
    // Client 4 then has no room. Client 5's exact duplicates cost nothing.
    let result = catalog
        .publish_group(
            revision,
            &[
                vec![SECOND, THIRD, FOURTH, FIFTH],
                vec![THIRD, SIXTH],
                vec![SIXTH, SEVENTH],
                vec![FOURTH],
                vec![FIRST, THIRD, SIXTH, SEVENTH],
            ],
        )
        .await
        .unwrap();
    outcomes(
        result,
        &[
            Err(Code::ResourceExhausted),
            Ok(true),
            Ok(true),
            Err(Code::ResourceExhausted),
            Ok(true),
        ],
    );
    assert_eq!(calls(&fixture), [reads + 1, writes + 1, commits + 1]);

    let ledger = fixture.ledger();
    receipts(&ledger, &[FIRST, THIRD, SIXTH, SEVENTH]);
    assert_eq!(ledger.rows[&object(FIRST)].encode_to_vec(), resident);
    for blob in [THIRD, SIXTH, SEVENTH] {
        assert_eq!(ledger.rows[&object(blob)].created, ledger.revision);
    }
    ledger.assert_accounting([OBJECT_LIMIT, ACTION_LIMIT, BYTE_LIMIT]);
}

#[tokio::test]
async fn exact_resident_duplicates_at_capacity_leave_the_ledger_read_only() {
    let fixture = Fixture::start([OBJECT_LIMIT - 1, 0, 0]).await;
    let catalog = &fixture.catalog;
    catalog.publish(&[FIRST]).await.unwrap();
    let revision = catalog.snapshot(&[]).await.unwrap().epoch.revision;
    let row = fixture.ledger().rows[&object(FIRST)].encode_to_vec();
    let [reads, writes, commits] = calls(&fixture);
    let other_size = (FIRST.0, FIRST.1 + 1);

    outcomes(
        catalog
            .publish_group(
                revision,
                &[
                    vec![FIRST],
                    vec![FIRST, SECOND],
                    vec![other_size],
                    vec![FIRST],
                ],
            )
            .await
            .unwrap(),
        &[
            Ok(true),
            Err(Code::ResourceExhausted),
            Err(Code::ResourceExhausted),
            Ok(true),
        ],
    );
    assert_eq!(calls(&fixture), [reads + 1, writes, commits]);
    let ledger = fixture.ledger();
    receipts(&ledger, &[FIRST]);
    assert_eq!(ledger.rows[&object(FIRST)].encode_to_vec(), row);
    ledger.assert_accounting([OBJECT_LIMIT, 0, 0]);
}

#[tokio::test]
async fn compare_loss_reprices_previously_accepted_and_refused_clients() {
    let fixture = Fixture::start([OBJECT_LIMIT - 2, 0, 0]).await;
    let catalog = &fixture.catalog;
    let revision = catalog.snapshot(&[]).await.unwrap().epoch.revision;
    let [reads, writes, commits] = calls(&fixture);
    let competing_key = object(THIRD);
    fixture.fault(Fault::Concurrent(vec![
        put(
            &competing_key,
            record::seal(&competing_key, &catalog.fingerprint),
        ),
        put(USAGE_KEY, usage([OBJECT_LIMIT - 1, 0, 0])),
    ]));

    // The first quote fits client 1. A competing publication uses one
    // slot for client 3's digest before that commit. At the next cut
    // client 1 cannot fit, client 2 fills the slot, client 3 is a retry.
    outcomes(
        catalog
            .publish_group(revision, &[vec![FIRST, SECOND], vec![FIRST], vec![THIRD]])
            .await
            .unwrap(),
        &[Err(Code::ResourceExhausted), Ok(true), Ok(true)],
    );
    assert_eq!(calls(&fixture), [reads + 2, writes + 2, commits + 1]);
    let ledger = fixture.ledger();
    receipts(&ledger, &[FIRST, THIRD]);
    assert!(ledger.rows[&competing_key].revision < ledger.rows[&object(FIRST)].revision);
    ledger.assert_accounting([OBJECT_LIMIT, 0, 0]);
}

#[tokio::test]
async fn a_mark_blocks_the_whole_client_and_leaves_the_slot_for_another() {
    let fixture = Fixture::start_two_copy([OBJECT_LIMIT - 2, 0, 0]).await;
    let catalog = &fixture.catalog;
    catalog.publish(&[FIRST]).await.unwrap();
    let active = catalog.snapshot(&[]).await.unwrap().epoch;
    let enabled = catalog
        .advance(&active, &active.routes.enable_turnover().unwrap(), None)
        .await
        .unwrap();
    let created = fixture.ledger().rows[&object(FIRST)].created;
    let cohort = [(FIRST.0, FIRST.1, created)];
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
    let epoch = catalog.snapshot(&[]).await.unwrap().epoch;
    assert_eq!(epoch.routes.marked(), &cohort);
    let [reads, writes, commits] = calls(&fixture);

    outcomes(
        catalog
            .publish_group(
                epoch.revision,
                &[vec![FIRST, SECOND], vec![THIRD], vec![THIRD], vec![SECOND]],
            )
            .await
            .unwrap(),
        &[
            Err(Code::FailedPrecondition),
            Ok(true),
            Ok(true),
            Err(Code::ResourceExhausted),
        ],
    );
    assert_eq!(calls(&fixture), [reads + 1, writes + 1, commits + 1]);
    let ledger = fixture.ledger();
    receipts(&ledger, &[FIRST, THIRD]);
    assert_eq!(ledger.rows[CONFIG].revision, epoch.revision);
    assert_eq!(ledger.rows[&object(FIRST)].created, created);
    ledger.assert_accounting([OBJECT_LIMIT, 0, 0]);
}

#[tokio::test]
async fn a_lost_commit_reply_never_replays_or_returns_per_client_success() {
    let fixture = Fixture::start([OBJECT_LIMIT - 1, 0, 0]).await;
    let catalog = &fixture.catalog;
    let revision = catalog.snapshot(&[]).await.unwrap().epoch.revision;
    let [reads, writes, commits] = calls(&fixture);
    let batches = [vec![FIRST], vec![FIRST], vec![SECOND]];
    fixture.fault(Fault::LoseReply);

    let unknown = catalog.publish_group(revision, &batches).await.unwrap_err();
    assert_eq!(unknown.code(), Code::Unavailable);
    assert_eq!(calls(&fixture), [reads + 1, writes + 1, commits + 1]);
    {
        let ledger = fixture.ledger();
        receipts(&ledger, &[FIRST]);
        ledger.assert_accounting([OBJECT_LIMIT, 0, 0]);
    }

    // Only an explicit retry can recover the lost outcomes. The accepted
    // receipt is now resident, so the retry must stay read-only at capacity.
    outcomes(
        catalog.publish_group(revision, &batches).await.unwrap(),
        &[Ok(true), Ok(true), Err(Code::ResourceExhausted)],
    );
    assert_eq!(calls(&fixture), [reads + 2, writes + 1, commits + 1]);
    fixture.ledger().assert_accounting([OBJECT_LIMIT, 0, 0]);
}

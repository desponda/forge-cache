use super::*;

const SIZE: u64 = 19;
const OLD: &[u8] = b"original";
const NEW: &[u8] = b"replacement";

async fn seed(fixture: &Fixture) -> i64 {
    fixture.catalog.publish(&[FIRST]).await.unwrap();
    fixture.catalog.put_action(ACTION, SIZE, OLD).await.unwrap();
    fixture.ledger().rows[&record::action_key(ACTION, SIZE)].revision
}

#[tokio::test]
async fn retire_action_releases_exact_quota_without_mutating_receipts() {
    let fixture = Fixture::start([OBJECT_LIMIT - 1, ACTION_LIMIT - 1, BYTE_LIMIT - 8]).await;
    let revision = seed(&fixture).await;
    let receipt = fixture.ledger().rows[&object(FIRST)].clone();
    fixture
        .catalog
        .retire_action_at(ACTION, SIZE, revision)
        .await
        .unwrap();
    assert_eq!(
        fixture
            .catalog
            .action(ACTION, SIZE)
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    fixture
        .ledger()
        .assert_accounting([OBJECT_LIMIT, ACTION_LIMIT - 1, BYTE_LIMIT - 8]);
    let after = fixture.ledger().rows[&object(FIRST)].clone();
    assert_eq!(receipt.encode_to_vec(), after.encode_to_vec());
    fixture.catalog.put_action(ACTION, SIZE, OLD).await.unwrap();
    assert_eq!(
        fixture
            .catalog
            .retire_action_at(ACTION, SIZE, revision)
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    assert_eq!(fixture.catalog.action(ACTION, SIZE).await.unwrap(), OLD);
}

#[tokio::test]
async fn retire_action_never_replans_after_a_compare_conflict() {
    for race in ["replacement", "usage", "placement"] {
        let fixture = Fixture::start([0; 3]).await;
        let revision = seed(&fixture).await;
        let key = record::action_key(ACTION, SIZE);
        let fault = match race {
            "replacement" => Fault::Concurrent(vec![
                put(&key, record::seal_action(&key, NEW).unwrap()),
                put(USAGE_KEY, usage([1, 1, NEW.len() as u64])),
            ]),
            "usage" => Fault::BumpUsage,
            "placement" => Fault::RewriteConfig { lease: 0 },
            _ => unreachable!(),
        };
        fixture.fault(fault);
        let writes = fixture.ledger().calls.writes.iter().sum::<usize>();
        let committed = fixture.ledger().calls.committed;
        assert_eq!(
            fixture
                .catalog
                .retire_action_at(ACTION, SIZE, revision)
                .await
                .unwrap_err()
                .code(),
            Code::Aborted
        );
        let ledger = fixture.ledger();
        assert_eq!(ledger.calls.writes.iter().sum::<usize>(), writes + 1);
        assert_eq!(ledger.calls.committed, committed);
        let expected = if race == "replacement" { NEW } else { OLD };
        assert_eq!(
            record::open_action(&key, &ledger.rows[&key].value).unwrap(),
            expected
        );
        ledger.assert_accounting([1, 1, expected.len() as u64]);
    }
}

#[tokio::test]
async fn retire_action_lost_response_does_not_repeat_a_committed_delete() {
    let fixture = Fixture::start([0; 3]).await;
    let revision = seed(&fixture).await;
    let writes = fixture.ledger().calls.writes.iter().sum::<usize>();
    fixture.fault(Fault::LoseReply);
    assert_eq!(
        fixture
            .catalog
            .retire_action_at(ACTION, SIZE, revision)
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    assert_eq!(
        fixture
            .catalog
            .action(ACTION, SIZE)
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    let ledger = fixture.ledger();
    assert_eq!(ledger.calls.writes.iter().sum::<usize>(), writes + 1);
    ledger.assert_accounting([1, 0, 0]);
}

#[tokio::test]
async fn retire_action_rejects_locally_inconsistent_usage_without_a_mutation() {
    let fixture = Fixture::start([0; 3]).await;
    let revision = seed(&fixture).await;
    fixture
        .ledger()
        .write([put(USAGE_KEY, usage([1, 1, (OLD.len() + 1) as u64]))]);
    let writes = fixture.ledger().calls.writes;
    assert_eq!(
        fixture
            .catalog
            .retire_action_at(ACTION, SIZE, revision)
            .await
            .unwrap_err()
            .code(),
        Code::DataLoss
    );
    assert_eq!(fixture.ledger().calls.writes, writes);
}

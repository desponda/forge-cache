use super::*;

#[test]
fn large_ticket_range_does_not_widen_standard_or_allow_other_deletes() {
    let digest = [7; 32];
    for (size, standard, large) in [
        (0, false, false),
        (OBJECT_LIMIT as u64, true, true),
        (OBJECT_LIMIT as u64 + 1, false, true),
        (LARGE_OBJECT_LIMIT as u64, false, true),
        (LARGE_OBJECT_LIMIT as u64 + 1, false, false),
    ] {
        let key = record::ticket(digest, size);
        assert_eq!(valid_debt_key(&key, false), standard, "{size}");
        assert_eq!(valid_debt_key(&key, true), large, "{size}");
    }

    let mut key = record::ticket(digest, LARGE_OBJECT_LIMIT as u64);
    assert!(!valid_debt_key(&key[..key.len() - 1], true));
    key.push(0);
    assert!(!valid_debt_key(&key, true));
    assert!(!valid_debt_key(
        &record::object_key(digest, LARGE_OBJECT_LIMIT as u64),
        true
    ));
}

#[tokio::test]
async fn large_delete_without_exact_ticket_revision_is_refused_locally() {
    let client = Client::pinned([1, 2, 3], 1, [1, 2, 3]);
    let key = record::ticket([7; 32], LARGE_OBJECT_LIMIT as u64);
    let error = client
        .retire_tickets(
            Txn {
                failure: Vec::new(),
                conditions: vec![Compare::revision(CONFIG, 2)],
                ops: vec![Op::delete(key)],
            },
            true,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Internal);
    assert_eq!(error.message(), "invalid metadata transaction shape");
}

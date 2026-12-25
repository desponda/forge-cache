use super::*;
use std::cell::RefCell;

const LARGE: u64 = 128 * 1024 * 1024;

fn digest(byte: u8, size: u64) -> api::Digest {
    api::Digest {
        hash: format!("{byte:02x}").repeat(32),
        size_bytes: size as i64,
    }
}

#[tokio::test]
async fn requires_exact_debt_and_preserves_missing_duplicates() {
    let acknowledged = digest(1, LARGE);
    let wrong_size = digest(1, LARGE - 1);
    let no_ticket = digest(2, LARGE);
    let explicit_missing = digest(3, LARGE);
    let ticket = parse(&acknowledged).unwrap();
    let absent = parse(&explicit_missing).unwrap();
    let input = vec![
        wrong_size.clone(),
        acknowledged.clone(),
        no_ticket.clone(),
        wrong_size.clone(),
        explicit_missing.clone(),
        acknowledged,
        no_ticket,
    ];
    let keys = input.iter().map(|d| parse(d).unwrap()).collect::<Vec<_>>();
    let requested = keys.iter().copied().collect();
    let expected = [0, 2, 3, 4, 6].map(|i| input[i].clone());

    for omitted in 0..3 {
        let mut replies = [
            Some(HashSet::new()),
            Some(HashSet::new()),
            Some(HashSet::new()),
        ];
        replies[omitted] = None;
        replies[(omitted + 1) % 3] = Some(HashSet::from([absent]));
        let checked = RefCell::new(Vec::new());
        let missing = missing_with_repair(&requested, replies, true, |mut items| {
            assert!(checked.borrow().is_empty());
            checked.replace(items.clone());
            items.retain(|key| ![ticket, absent].contains(key));
            std::future::ready(Ok(items))
        })
        .await
        .unwrap();
        let mut checked = checked.into_inner();
        checked.sort_unstable();
        assert_eq!(checked, [keys[0], keys[1], keys[2]]);
        assert_eq!(
            ordered_missing(input.clone(), keys.clone(), &missing),
            expected
        );
    }
}

#[tokio::test]
async fn full_coverage_and_standard_profile_keep_the_existing_union() {
    let a = ([1; 32], 17);
    let b = ([2; 32], 43);
    let c = ([3; 32], 23);
    for (require_repair, last) in [(true, Some(HashSet::new())), (false, None)] {
        let missing = missing_with_repair(
            &HashSet::from([a, b, c]),
            [Some(HashSet::from([a])), Some(HashSet::from([b])), last],
            require_repair,
            |_| async { panic!("ordinary presence must not read repair debt") },
        )
        .await
        .unwrap();
        assert_eq!(missing, HashSet::from([a, b]));
    }
}

#[tokio::test]
async fn insufficient_replies_and_ledger_errors_fail_closed() {
    let requested = HashSet::from([([9; 32], LARGE)]);
    let error = missing_with_repair(
        &requested,
        [Some(HashSet::new()), None, None],
        true,
        |_| async { panic!("a ticket cannot substitute for a second owner reply") },
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);

    let error = missing_with_repair(
        &requested,
        [Some(HashSet::new()), None, Some(HashSet::new())],
        true,
        |_| async { Err(Status::data_loss("damaged repair row")) },
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), Code::DataLoss);
    assert_eq!(error.message(), "damaged repair row");
}

#[test]
fn malformed_missing_reply_cannot_use_the_omission_allowance() {
    let requested = HashSet::from([parse(&digest(9, LARGE)).unwrap()]);
    for bad in [
        digest(9, LARGE - 1),
        digest(8, LARGE),
        api::Digest::default(),
    ] {
        let error = verified_missing(
            &requested,
            api::FindMissingBlobsResponse {
                missing_blob_digests: vec![bad],
            },
        )
        .unwrap_err();
        assert_eq!(error.code(), Code::DataLoss);
        assert!(!super::super::availability::transient(&error));
    }
}

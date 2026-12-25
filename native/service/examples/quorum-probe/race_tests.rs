use super::*;
use crate::{
    Command,
    corpus::{MAX_COUNT, REFUSAL_BASE},
};
use std::collections::BTreeSet;

#[test]
fn race_ports_counts_and_record_ranges_are_independent() {
    assert!(matches!(
        Command::parse(["race", "9092", "9093", "8"]),
        Ok(Command::Race(_))
    ));
    for (left, right, count) in [
        ("9092", "9092", "8"),
        ("0", "9093", "8"),
        ("9092", "65536", "8"),
        ("9092", "9093", "33"),
    ] {
        assert!(Options::parse(left, right, count).is_err());
    }
    let mut ids = BTreeSet::new();
    for round in 0..MAX_COUNT {
        for first in FIRSTS {
            let id = first + round;
            assert!((1000..REFUSAL_BASE).contains(&id));
            assert!(ids.insert(id));
        }
    }
}

#[test]
fn either_whole_candidate_can_win_but_stale_split_and_hybrid_results_fail() {
    let [left, right, shared] = records(0);
    let a = left.result(false);
    let b = right.result(false);
    let candidates = [&a, &b];
    assert_eq!(agreed_winners(&a, &a, candidates).unwrap(), [1, 1]);
    assert_eq!(agreed_winners(&b, &b, candidates).unwrap(), [2, 2]);
    assert!(agreed_winners(&a, &b, candidates).is_err());
    let stale = shared.result(true);
    assert!(agreed_winners(&stale, &stale, candidates).is_err());
    let mut hybrid = a.clone();
    hybrid.stdout_digest.clone_from(&b.stdout_digest);
    assert!(agreed_winners(&hybrid, &hybrid, candidates).is_err());
}

#[tokio::test]
async fn retries_only_explicit_contention_with_a_fixed_attempt_budget() {
    let mut calls = 0;
    let result = retry("mutation", async || {
        calls += 1;
        if calls < 3 {
            Ok(Err(Status::aborted("concurrent metadata publication")))
        } else {
            Ok(Ok(42))
        }
    })
    .await
    .unwrap();
    assert_eq!(result, (42, 2));
    assert_eq!(calls, 3);

    let mut calls = 0;
    assert!(
        retry::<()>("mutation", async || {
            calls += 1;
            Ok(Err(Status::aborted("catalog contention")))
        })
        .await
        .is_err()
    );
    assert_eq!(calls, 3);

    for (code, reason) in [
        (Code::Aborted, "request cancelled before end of stream"),
        (Code::Aborted, ""),
        (Code::Aborted, "contention with unknown outcome"),
        (Code::Aborted, "unknown outcome after catalog contention"),
        (Code::Unavailable, "catalog contention"),
        (Code::DeadlineExceeded, "catalog contention"),
    ] {
        let mut calls = 0;
        assert!(
            retry::<()>("mutation", async || {
                calls += 1;
                Ok(Err(Status::new(code, reason)))
            })
            .await
            .is_err()
        );
        assert_eq!(calls, 1);
    }

    let mut calls = 0;
    assert!(
        retry::<()>("mutation", async || {
            calls += 1;
            Err(failure("local timeout").into())
        })
        .await
        .is_err()
    );
    assert_eq!(calls, 1);
}

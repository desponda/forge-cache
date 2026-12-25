use super::*;
use tonic::Code;

#[derive(Clone, Copy, Debug)]
enum Outcome {
    Success,
    Transient,
    Fatal,
    Omitted,
}

fn status(outcome: Outcome, member: usize) -> Status {
    match outcome {
        Outcome::Transient if member.is_multiple_of(2) => {
            Status::unavailable(format!("transient-{member}"))
        }
        Outcome::Transient => Status::deadline_exceeded(format!("transient-{member}")),
        Outcome::Fatal if member.is_multiple_of(2) => {
            Status::invalid_argument(format!("fatal-{member}"))
        }
        Outcome::Fatal => Status::data_loss(format!("fatal-{member}")),
        Outcome::Success | Outcome::Omitted => unreachable!(),
    }
}

fn outcomes(mut ordinal: usize) -> [Outcome; 3] {
    std::array::from_fn(|_| {
        let outcome = match ordinal % 4 {
            0 => Outcome::Success,
            1 => Outcome::Transient,
            2 => Outcome::Fatal,
            _ => Outcome::Omitted,
        };
        ordinal /= 4;
        outcome
    })
}

fn expected(
    tolerate_one: bool,
    outcomes: [Outcome; 3],
) -> Result<[Option<usize>; 3], (Code, String)> {
    if let Some(member) = outcomes
        .iter()
        .position(|outcome| matches!(outcome, Outcome::Fatal))
    {
        let error = status(Outcome::Fatal, member);
        return Err((error.code(), error.message().to_owned()));
    }

    let successful = outcomes
        .iter()
        .filter(|outcome| matches!(outcome, Outcome::Success))
        .count();
    let missing = 3 - successful;
    if missing == 0 || (tolerate_one && missing == 1 && successful == 2) {
        return Ok(std::array::from_fn(|member| {
            matches!(outcomes[member], Outcome::Success).then_some(member)
        }));
    }

    if let Some(member) = outcomes
        .iter()
        .position(|outcome| matches!(outcome, Outcome::Transient))
    {
        let error = status(Outcome::Transient, member);
        Err((error.code(), error.message().to_owned()))
    } else {
        Err((Code::Unavailable, "mirror reply omitted".to_owned()))
    }
}

#[test]
fn exhaustive_three_member_decision_matches_independent_oracle() {
    for tolerate_one in [false, true] {
        for ordinal in 0..64 {
            let states = outcomes(ordinal);
            let replies = std::array::from_fn(|member| match states[member] {
                Outcome::Success => Some(Ok(member)),
                Outcome::Transient | Outcome::Fatal => Some(Err(status(states[member], member))),
                Outcome::Omitted => None,
            });
            let actual = decide(tolerate_one, replies);
            let expected = expected(tolerate_one, states);
            match (actual, expected) {
                (Ok(actual), Ok(expected)) => {
                    assert_eq!(actual, expected, "mode={tolerate_one}, states={states:?}");
                    let successes = states
                        .iter()
                        .filter(|state| matches!(state, Outcome::Success))
                        .count();
                    let omissions = actual.iter().filter(|value| value.is_none()).count();
                    assert!(successes == 3 || (tolerate_one && successes == 2 && omissions == 1));
                    assert!(omissions <= 1);
                }
                (Err(actual), Err((code, message))) => {
                    assert_eq!((actual.code(), actual.message()), (code, message.as_str()));
                }
                (actual, expected) => panic!(
                    "decision mismatch: mode={tolerate_one}, states={states:?}, actual={actual:?}, expected={expected:?}"
                ),
            }
        }
    }
}

#[test]
fn fatal_statuses_win_in_member_order_even_with_two_successes() {
    let replies: [Option<Result<usize, Status>>; 3] = [
        Some(Err(Status::unavailable("transient first"))),
        Some(Err(Status::data_loss("fatal second"))),
        Some(Err(Status::invalid_argument("fatal third"))),
    ];
    let error = decide(true, replies).unwrap_err();
    assert_eq!(error.code(), Code::DataLoss);
    assert_eq!(error.message(), "fatal second");

    let replies = [
        Some(Ok(1)),
        Some(Err(Status::internal("fatal middle"))),
        Some(Ok(3)),
    ];
    let error = decide(true, replies).unwrap_err();
    assert_eq!(error.code(), Code::Internal);
    assert_eq!(error.message(), "fatal middle");
}

#[test]
fn transient_errors_and_omissions_share_one_tolerance() {
    let replies = [
        Some(Ok(1)),
        None,
        Some(Err(Status::unavailable("peer down"))),
    ];
    let error = decide(true, replies).unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "peer down");
}

#[test]
fn strict_mode_requires_all_three_replies() {
    let replies = [Some(Ok(1)), Some(Ok(2)), None];
    let error = decide(false, replies).unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "mirror reply omitted");
}

#[test]
fn pair_releases_partial_reservations_and_retained_bodies_block_reuse() {
    let waves = Waves::default();
    let common = Arc::new(Semaphore::new(4));
    let occupied = common.clone().try_acquire_many_owned(4).unwrap();
    assert!(waves.pair(&common).is_none());
    assert_eq!(waves.lookup.extra.available_permits(), 2);
    assert_eq!(waves.sibling.available_permits(), 3);
    drop(occupied);
    let pair = waves.pair(&common).unwrap();
    assert_eq!(common.available_permits(), 3);
    assert_eq!(waves.sibling.available_permits(), 0);
    assert_eq!(waves.lookup.extra.available_permits(), 0);
    assert!(waves.pair(&common).is_none());
    let [body, other, last] = pair.second;
    drop((other, last, pair.first, pair._wave));
    assert_eq!(common.available_permits(), 4);
    assert_eq!(waves.sibling.available_permits(), 2);
    assert!(waves.pair(&common).is_none());
    assert_eq!(waves.lookup.extra.available_permits(), 2);
    drop(body);
    assert!(waves.pair(&common).is_some());
}

#[tokio::test]
async fn presence_wait_is_bounded_and_cancellation_leaves_no_slot_reserved() {
    use tokio::time::{Duration, Instant};
    let pool = Arc::new(Semaphore::new(1));
    let held = pool.clone().try_acquire_owned().unwrap();
    let kind = WaveKind::AdmittedUnary(Instant::now() + Duration::from_secs(5));
    {
        let pending = kind.reserve(&pool, "busy");
        tokio::pin!(pending);
        tokio::select! {
            biased;
            _ = &mut pending => panic!("wait bypassed a held body"),
            () = tokio::task::yield_now() => {}
        }
    }
    let expired = WaveKind::AdmittedUnary(Instant::now());
    let error = expired.reserve(&pool, "busy").await.unwrap_err();
    assert_eq!(error.code(), Code::ResourceExhausted);
    drop(held);
    let free = pool.clone().try_acquire_owned().unwrap();
    drop(free);
    assert_eq!(pool.available_permits(), 1);
}

#[test]
fn a_capacity_error_cannot_hide_a_member_or_integrity_failure() {
    for tolerate_one in [true, false] {
        for hard in [
            Status::unavailable("wrong storage member"),
            Status::data_loss("unexpected replica acknowledgement"),
        ] {
            let expected = (hard.code(), hard.message().to_owned());
            let replies = [
                Some(Err(Status::resource_exhausted("overload"))),
                Some(Err(hard)),
                Some(Ok(())),
            ];
            let error = decide(tolerate_one, replies).unwrap_err();
            assert_eq!((error.code(), error.message().to_owned()), expected);
        }
        // Capacity alone still cannot be silently omitted on the committed layout.
        let replies = [
            Some(Err(Status::resource_exhausted("overload"))),
            Some(Ok(())),
            Some(Ok(())),
        ];
        assert_eq!(
            decide(tolerate_one, replies).unwrap_err().code(),
            Code::ResourceExhausted
        );
    }
}

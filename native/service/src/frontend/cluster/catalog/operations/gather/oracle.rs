//! Poll callers in a specified order while a flight stands in for a
//! publication whose outcome has yet to arrive.
use super::{
    Admission, Gather,
    tests::{WakeFlag, blob, completed, error, idle, leader, poll, queued, ready},
};
use std::{
    sync::Arc,
    task::{Context, Waker},
    time::Duration,
};
use tonic::{Code, Status};

#[tokio::test]
async fn idle_leads_immediately_and_overlap_preserves_distinct_outcomes() {
    let gather = Gather::default();
    let hold = idle(&gather, 7, &[blob(1)]);
    assert_eq!(hold.batches(), &[vec![blob(1)]]);
    let first = [blob(2), blob(3)];
    let second = [blob(3)];
    let third = [blob(4)];
    let fourth = [blob(5)];
    let fifth = [blob(6)];
    let mut first_call = queued(gather.enter(7, &first));
    let mut second_call = queued(gather.enter(7, &second));
    let mut third_call = queued(gather.enter(7, &third));
    let mut fourth_call = queued(gather.enter(7, &fourth));
    let mut fifth_call = queued(gather.enter(7, &fifth));
    assert!(hold.finish(vec![Ok(true)]).unwrap());

    let flight = leader(ready(first_call.as_mut()));
    assert_eq!(
        flight.batches(),
        &[
            first.to_vec(),
            second.to_vec(),
            third.to_vec(),
            fourth.to_vec(),
            fifth.to_vec(),
        ]
    );
    assert!(poll(second_call.as_mut()).is_pending());
    let wake = Arc::new(WakeFlag::default());
    let waker = Waker::from(wake.clone());
    assert!(
        std::future::Future::poll(third_call.as_mut(), &mut Context::from_waker(&waker))
            .is_pending()
    );
    assert!(
        flight
            .finish(vec![
                Ok(true),
                Err(Status::data_loss("independent second outcome")),
                Ok(true),
                Ok(false),
                Err(Status::resource_exhausted("specific caller refused")),
            ])
            .unwrap()
    );
    assert!(wake.observed(), "completion lost a wakeup");
    let failed = error(ready(second_call.as_mut()));
    assert_eq!(failed.code(), Code::DataLoss);
    assert_eq!(failed.message(), "independent second outcome");
    assert!(completed(ready(third_call.as_mut())));
    assert!(!completed(ready(fourth_call.as_mut())));
    let refused = error(ready(fifth_call.as_mut()));
    assert_eq!(refused.code(), Code::ResourceExhausted);
    assert_eq!(refused.message(), "specific caller refused");
}

#[tokio::test]
async fn later_matching_revision_cannot_cross_the_fifo_barrier() {
    let gather = Gather::default();
    let hold = idle(&gather, 10, &[blob(1)]);
    let first = [blob(2)];
    let barrier = [blob(3)];
    let last = [blob(4)];
    let mut first_call = queued(gather.enter(10, &first));
    let mut barrier_call = queued(gather.enter(11, &barrier));
    let mut last_call = queued(gather.enter(10, &last));
    hold.finish(vec![Ok(true)]).unwrap();

    assert!(poll(last_call.as_mut()).is_pending());
    let flight = leader(ready(first_call.as_mut()));
    assert_eq!(flight.batches(), &[first.to_vec()]);
    flight.finish(vec![Ok(true)]).unwrap();

    assert!(poll(last_call.as_mut()).is_pending());
    let flight = leader(ready(barrier_call.as_mut()));
    assert_eq!(flight.batches(), &[barrier.to_vec()]);
    assert!(!flight.finish(vec![Ok(false)]).unwrap());

    let flight = leader(ready(last_call.as_mut()));
    assert_eq!(flight.batches(), &[last.to_vec()]);
    flight.finish(vec![Ok(true)]).unwrap();
}

#[tokio::test]
async fn sixty_input_items_fit_but_repeated_keys_still_consume_input_slots() {
    let gather = Gather::default();
    let hold = idle(&gather, 7, &[blob(1)]);
    let common = std::array::from_fn::<_, 16, _>(|index| blob(index as u8 + 2));
    let tail = [blob(2)];
    let mut first = queued(gather.enter(7, &common));
    let mut second = queued(gather.enter(7, &common));
    let mut third = queued(gather.enter(7, &common));
    let mut fourth = queued(gather.enter(7, &common[..12]));
    let mut overflow = queued(gather.enter(7, &tail));
    let mut remaining = [
        queued(gather.enter(7, &common)),
        queued(gather.enter(7, &common)),
        queued(gather.enter(7, &common)),
    ];
    hold.finish(vec![Ok(true)]).unwrap();

    let flight = leader(ready(first.as_mut()));
    assert_eq!(
        flight.batches(),
        &[
            common.to_vec(),
            common.to_vec(),
            common.to_vec(),
            common[..12].to_vec(),
        ]
    );
    assert!(poll(overflow.as_mut()).is_pending());
    flight.finish(vec![Ok(true); 4]).unwrap();
    for mut peer in [second.as_mut(), third.as_mut(), fourth.as_mut()] {
        assert!(completed(ready(peer.as_mut())));
    }

    let flight = leader(ready(overflow.as_mut()));
    assert_eq!(
        flight.batches(),
        &[
            tail.to_vec(),
            common.to_vec(),
            common.to_vec(),
            common.to_vec()
        ]
    );
    flight.finish(vec![Ok(true); 4]).unwrap();
    for peer in &mut remaining {
        assert!(completed(ready(peer.as_mut())));
    }
}

#[tokio::test]
async fn queue_overflow_goes_direct_and_dropping_unpicked_waiter_recovers_capacity() {
    let gather = Gather::default();
    let hold = idle(&gather, 7, &[blob(1)]);
    let items = std::array::from_fn::<_, 17, _>(|index| [blob(index as u8 + 2)]);
    let mut queue = items[..16]
        .iter()
        .map(|item| queued(gather.enter(7, item)))
        .collect::<Vec<_>>();
    assert!(matches!(
        ready(Box::pin(gather.enter(7, &items[16])).as_mut()),
        Ok(Admission::Direct)
    ));

    drop(queue.remove(6));
    queue.push(queued(gather.enter(7, &items[16])));
    hold.finish(vec![Ok(true)]).unwrap();
    let flight = leader(ready(queue[0].as_mut()));
    let expected: Vec<_> = items
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != 6)
        .map(|(_, item)| item.to_vec())
        .collect();
    assert_eq!(flight.batches(), expected.as_slice());
    flight.finish(vec![Ok(true); 16]).unwrap();
    for mut peer in queue.into_iter().skip(1) {
        assert!(completed(ready(peer.as_mut())));
    }
}

#[tokio::test]
async fn leader_drop_and_invalid_outcome_count_release_dispatched_members() {
    for invalid_outcomes in [false, true] {
        let gather = Gather::default();
        let hold = idle(&gather, 7, &[blob(1)]);
        let first = [blob(2)];
        let cancelled = [blob(3)];
        let member = [blob(4)];
        let next = [blob(5)];
        let mut first_call = queued(gather.enter(7, &first));
        let cancelled_call = queued(gather.enter(7, &cancelled));
        let mut member_call = queued(gather.enter(7, &member));
        let mut next_call = queued(gather.enter(8, &next));
        hold.finish(vec![Ok(true)]).unwrap();

        let flight = leader(ready(first_call.as_mut()));
        assert_eq!(
            flight.batches(),
            &[first.to_vec(), cancelled.to_vec(), member.to_vec()]
        );
        drop(cancelled_call);
        assert!(poll(member_call.as_mut()).is_pending());
        if invalid_outcomes {
            assert_eq!(
                flight.finish(vec![Ok(true), Ok(false)]).unwrap_err().code(),
                Code::Internal,
            );
        } else {
            drop(flight);
        }
        let status = error(ready(member_call.as_mut()));
        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(status.message(), "catalog publication leader dropped");

        let next_flight = leader(ready(next_call.as_mut()));
        assert_eq!(next_flight.batches(), &[next.to_vec()]);
        next_flight.finish(vec![Ok(true)]).unwrap();
    }
}

#[tokio::test]
async fn pickup_deadline_expires_only_unpicked_calls() {
    let gather = Gather::default();
    let hold = idle(&gather, 7, &[blob(1)]);
    let first = [blob(2)];
    let picked = [blob(3)];
    let expired = [blob(4)];
    let mut first_call = queued(gather.enter(7, &first));
    let mut picked_call = queued(gather.enter(7, &picked));
    let mut timed_out_call = queued(gather.enter(8, &expired));
    hold.finish(vec![Ok(true)]).unwrap();

    let flight = leader(ready(first_call.as_mut()));
    assert_eq!(flight.batches(), &[first.to_vec(), picked.to_vec()]);
    assert!(poll(picked_call.as_mut()).is_pending());
    // The later, unpicked call's expiry witnesses that the earlier
    // participant's pickup budget elapsed while its transaction is held.
    let status = error(
        tokio::time::timeout(Duration::from_secs(2), timed_out_call.as_mut())
            .await
            .expect("expiry while the publication is still outstanding"),
    );
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert_eq!(status.message(), "catalog publication wait expired");
    assert!(
        poll(picked_call.as_mut()).is_pending(),
        "the pickup deadline released an ambiguously dispatched caller"
    );

    let next = [blob(5)];
    let mut next_call = queued(gather.enter(8, &next));
    flight.finish(vec![Ok(true), Ok(false)]).unwrap();
    assert!(!completed(ready(picked_call.as_mut())));
    let flight = leader(ready(next_call.as_mut()));
    assert_eq!(flight.batches(), &[next.to_vec()]);
    flight.finish(vec![Ok(true)]).unwrap();
}

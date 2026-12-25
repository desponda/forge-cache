use super::*;
use crate::frontend::owner_unavailable;
use std::{future::pending, io};
use tokio::sync::oneshot;

fn committed() -> Option<Result<replay_upload::PeerAck, Status>> {
    Some(Ok(replay_upload::PeerAck::Committed))
}

fn disconnected() -> Option<Result<replay_upload::PeerAck, Status>> {
    let mut status = Status::unavailable("test connection");
    status.set_source(Arc::new(io::Error::from(io::ErrorKind::ConnectionRefused)));
    Some(Ok(replay_upload::PeerAck::Disconnected(owner_unavailable(
        &status,
    ))))
}

#[tokio::test]
async fn degraded_sealed_reply_waits_for_the_exact_ticket_and_propagates_its_failure() {
    let key = [0xa3; 32];
    let ticket = (key, LARGE_OBJECT_LIMIT as u64);
    for missing in 0..3 {
        let until = Instant::now() + Duration::from_secs(2);
        let mut replies = std::array::from_fn(|_| committed());
        replies[missing] = disconnected();
        let (entered, observed) = oneshot::channel();
        let (allow, release) = oneshot::channel();
        let record = async move |actual| {
            entered.send(actual).unwrap();
            release.await.unwrap()
        };
        let mut finish = Box::pin(finish_sealed_wave(replies, ticket, until, record));
        let seen = tokio::select! {
            value = observed => value.unwrap(),
            result = &mut finish => panic!("acknowledged before durable ticket: {result:?}"),
        };
        assert_eq!(seen, ticket);
        if missing == 1 {
            allow
                .send(Err(Status::resource_exhausted("repair cap")))
                .unwrap();
            assert_eq!(finish.await.unwrap_err().code(), Code::ResourceExhausted);
        } else {
            allow.send(Ok(())).unwrap();
            assert!(finish.await.unwrap());
        }
    }
}

#[tokio::test]
async fn degraded_sealed_reply_never_records_unproven_omissions() {
    let ticket = ([0xb1; 32], OBJECT_LIMIT as u64 + 37);
    let until = Instant::now() + Duration::from_secs(2);
    let no_ticket = async |_| -> Result<(), Status> { panic!("unexpected ticket") };
    assert!(
        !finish_sealed_wave(
            [committed(), committed(), committed()],
            ticket,
            until,
            no_ticket
        )
        .await
        .unwrap()
    );
    for failure in [
        Status::data_loss("unexpected acknowledgement"),
        Status::unavailable(crate::incoming::WRONG_MEMBER),
        Status::unavailable("owner is draining"),
        Status::resource_exhausted("quota or admission"),
        Status::deadline_exceeded("local replay or owner deadline"),
    ] {
        for order in [false, true] {
            let mut replies = [disconnected(), committed(), Some(Err(failure.clone()))];
            if order {
                replies.swap(0, 2);
            }
            let rejected = finish_sealed_wave(replies, ticket, until, no_ticket)
                .await
                .unwrap_err();
            assert_eq!(rejected.code(), failure.code());
            assert_eq!(rejected.message(), failure.message());
        }
    }
    assert!(
        finish_sealed_wave(
            [disconnected(), committed(), disconnected()],
            ticket,
            until,
            no_ticket
        )
        .await
        .is_err()
    );
    assert!(
        finish_sealed_wave([committed(), committed(), None], ticket, until, no_ticket)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn sealed_replay_never_extends_its_peer_or_publication_deadline() {
    let now = Instant::now();
    let outer = now + Duration::from_secs(20);
    assert_eq!(sealed_replay_deadline(now, Some(outer)), outer);
    assert_eq!(sealed_replay_deadline(now, None), now + OWNER_TIMEOUT);
    let wave = outer - SEALED_REPAIR_BUDGET;
    let size = LARGE_OBJECT_LIMIT as u64;
    assert_eq!(
        sealed_peer_deadline(now, wave, size),
        now + Duration::from_secs(8)
    );
    let late = now + Duration::from_secs(16);
    assert_eq!(sealed_peer_deadline(late, wave, size), wave);
    let result = finish_sealed_wave(
        [committed(), disconnected(), committed()],
        ([0xb2; 32], size),
        now + Duration::from_millis(20),
        async |_| pending::<Result<(), Status>>().await,
    )
    .await;
    assert_eq!(result.unwrap_err().code(), Code::DeadlineExceeded);
}

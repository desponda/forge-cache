use super::*;
use crate::frontend::owner_unavailable;
use std::{cell::Cell, io};
use tokio::sync::oneshot;

const RECEIPT: UploadReceipt = ([0x2d; 32], LARGE_OBJECT_LIMIT as u64);

#[test]
fn sealed_deadlines_count_only_members_that_timed_out() {
    let replies = [
        Some(Ok(replay_upload::PeerAck::Silent)),
        owner_ack(),
        Some(Err(Status::deadline_exceeded("owner timed out"))),
    ];
    assert!(sealed_deadlines(&replies).eq([0, 2]));
    let replies = [
        refused_connection(),
        Some(Err(Status::data_loss("bad ack"))),
        None,
    ];
    assert_eq!(sealed_deadlines(&replies).count(), 0);
}

fn owner_ack() -> Option<Result<replay_upload::PeerAck, Status>> {
    Some(Ok(replay_upload::PeerAck::Committed))
}

fn refused_connection() -> Option<Result<replay_upload::PeerAck, Status>> {
    let mut status = Status::unavailable("fixture connection refused");
    status.set_source(Arc::new(io::Error::from(io::ErrorKind::ConnectionRefused)));
    Some(Ok(replay_upload::PeerAck::Disconnected(owner_unavailable(
        &status,
    ))))
}

async fn publish_active(
    replies: SealedReplies,
    publication: impl AsyncFnOnce(UploadReceipt, bool) -> Result<(), Status>,
) -> Result<(), Status> {
    let replies = Cell::new(Some(replies));
    publish_shared_sealed_waves(
        RECEIPT,
        SharedSealedRoute::Active,
        |wave| {
            assert!(matches!(wave, SealedWave::Current));
            std::future::ready(Ok(replies.take().expect("one owner wave")))
        },
        publication,
    )
    .await
}

#[tokio::test]
async fn shared_sealed_reply_waits_for_its_single_catalog_publication() {
    for absent in [None, Some(0), Some(1), Some(2)] {
        let mut replies = std::array::from_fn(|_| owner_ack());
        if let Some(member) = absent {
            replies[member] = refused_connection();
        }
        let (send, observe) = oneshot::channel();
        let (allow, commit) = oneshot::channel();
        let publication = async move |receipt, debt| {
            send.send((receipt, debt)).unwrap();
            commit.await.unwrap()
        };
        let mut result = Box::pin(publish_active(replies, publication));
        let plan = tokio::select! {
            plan = observe => plan.unwrap(),
            outcome = &mut result => panic!("reply preceded durable catalog publication: {outcome:?}"),
        };
        assert_eq!(plan, (RECEIPT, absent.is_some()));
        // Even after the publication starts, the wire success is pending.
        use std::future::Future;
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(result.as_mut().poll(&mut cx).is_pending());
        allow.send(Ok(())).unwrap();
        result.await.unwrap();
    }
}

#[tokio::test]
async fn shared_sealed_silence_requires_two_commits_and_the_active_route() {
    let silent = || Some(Ok(replay_upload::PeerAck::Silent));
    let never = async |_, _| -> Result<(), Status> { panic!("unexpected metadata mutation") };
    publish_active(
        [owner_ack(), silent(), owner_ack()],
        async |receipt, debt| {
            assert_eq!(receipt, RECEIPT);
            assert!(debt);
            Ok(())
        },
    )
    .await
    .unwrap();

    assert_eq!(
        publish_active([owner_ack(), silent(), silent()], never)
            .await
            .unwrap_err()
            .code(),
        Code::DeadlineExceeded
    );
    assert_eq!(
        publish_active(
            [
                owner_ack(),
                silent(),
                Some(Err(Status::data_loss("bad owner receipt")))
            ],
            never,
        )
        .await
        .unwrap_err()
        .code(),
        Code::DataLoss
    );

    for route in [
        SharedSealedRoute::PendingStationary,
        SharedSealedRoute::PendingMoving,
    ] {
        let calls = Cell::new(0);
        let failure = publish_shared_sealed_waves(
            RECEIPT,
            route,
            |_| {
                calls.set(calls.get() + 1);
                std::future::ready(Ok([owner_ack(), silent(), owner_ack()]))
            },
            never,
        )
        .await
        .unwrap_err();
        assert_eq!(failure.code(), Code::DeadlineExceeded);
        assert_eq!(calls.get(), 1, "no current wave after destination refusal");
    }
}

#[tokio::test]
async fn shared_sealed_reply_propagates_definite_and_ambiguous_catalog_failures() {
    for degraded in [false, true] {
        for error in [
            Status::aborted("CONFIG changed"),
            Status::unavailable("lost catalog mutation reply"),
            Status::deadline_exceeded("catalog deadline"),
        ] {
            let mut replies = std::array::from_fn(|_| owner_ack());
            if degraded {
                replies[1] = refused_connection();
            }
            let called = Cell::new(0);
            let failure = publish_active(replies, async |receipt, debt| {
                assert_eq!((receipt, debt), (RECEIPT, degraded));
                called.set(called.get() + 1);
                Err(error.clone())
            })
            .await
            .unwrap_err();
            assert_eq!(called.get(), 1);
            assert_eq!(failure.code(), error.code());
            assert_eq!(failure.message(), error.message());
        }
    }
}

#[tokio::test]
async fn shared_sealed_never_publishes_for_a_nonqualifying_owner_wave() {
    let never = async |_, _| -> Result<(), Status> { panic!("unexpected metadata mutation") };
    for (replies, code) in [
        (
            [refused_connection(), owner_ack(), refused_connection()],
            Code::Unavailable,
        ),
        ([owner_ack(), None, owner_ack()], Code::Internal),
        (
            [
                refused_connection(),
                Some(Err(Status::unavailable(crate::incoming::WRONG_MEMBER))),
                owner_ack(),
            ],
            Code::Unavailable,
        ),
        (
            [
                owner_ack(),
                Some(Err(Status::data_loss("wrong committed size"))),
                refused_connection(),
            ],
            Code::DataLoss,
        ),
        (
            [
                owner_ack(),
                Some(Err(Status::deadline_exceeded("replica replay timed out"))),
                owner_ack(),
            ],
            Code::DeadlineExceeded,
        ),
    ] {
        let error = publish_active(replies, never).await.unwrap_err();
        assert_eq!(error.code(), code);
    }
}

#[tokio::test]
async fn pending_moving_waits_for_destination_current_and_publication_in_order() {
    use std::future::Future;
    use tokio::sync::Notify;

    // Hold the same kind of owning reference as the verified spool.
    // A copied reference to a test field would not exercise that lifetime.
    let lease = Arc::new(());
    let held = Arc::downgrade(&lease);
    let calls = Cell::new(0);
    let destination = Notify::new();
    let current = Notify::new();
    let publish = Notify::new();
    let destination_gate = &destination;
    let current_gate = &current;
    let result = publish_shared_sealed_waves(
        RECEIPT,
        SharedSealedRoute::PendingMoving,
        move |wave| {
            let spool = lease.clone();
            calls.set(calls.get() + 1);
            let gate = match wave {
                SealedWave::Destination => {
                    assert_eq!(calls.get(), 1);
                    destination_gate
                }
                SealedWave::Current => {
                    assert_eq!(calls.get(), 2, "current wave preceded destination proof");
                    current_gate
                }
            };
            async move {
                gate.notified().await;
                assert_eq!(Arc::strong_count(&spool), 2);
                Ok(std::array::from_fn(|_| owner_ack()))
            }
        },
        async |item, debt| {
            assert_eq!(item, RECEIPT);
            assert!(!debt, "pending writes cannot admit debt");
            assert!(
                held.upgrade().is_none(),
                "publication retains ingress scratch"
            );
            publish.notified().await;
            Ok(())
        },
    );
    let mut result = Box::pin(result);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(result.as_mut().poll(&mut cx).is_pending());
    assert!(
        held.upgrade().is_some(),
        "destination guard released while the wave is pending"
    );
    destination.notify_one();
    assert!(result.as_mut().poll(&mut cx).is_pending());
    assert!(
        held.upgrade().is_some(),
        "current guard released while the wave is pending"
    );
    current.notify_one();
    assert!(result.as_mut().poll(&mut cx).is_pending());
    assert!(
        held.upgrade().is_none(),
        "receipt mutation started before the guard was released"
    );
    publish.notify_one();
    tokio::time::timeout(Duration::from_secs(2), result)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn pending_owner_omissions_can_neither_publish_nor_create_debt() {
    for (route, failed_wave) in [
        (SharedSealedRoute::PendingMoving, SealedWave::Destination),
        (SharedSealedRoute::PendingMoving, SealedWave::Current),
        (SharedSealedRoute::PendingStationary, SealedWave::Current),
    ] {
        let started = Cell::new(0);
        let status = publish_shared_sealed_waves(
            RECEIPT,
            route,
            |wave| {
                started.set(started.get() + 1);
                let omitted = matches!(
                    (wave, failed_wave),
                    (SealedWave::Destination, SealedWave::Destination)
                        | (SealedWave::Current, SealedWave::Current)
                );
                let mut replies = std::array::from_fn(|_| owner_ack());
                if omitted {
                    replies[1] = refused_connection();
                }
                std::future::ready(Ok(replies))
            },
            async |_, _| panic!("pending omission attempted catalog publication"),
        )
        .await
        .unwrap_err();
        assert!(crate::frontend::disconnected(&status));
        assert_eq!(
            started.get(),
            if matches!(route, SharedSealedRoute::PendingMoving)
                && matches!(failed_wave, SealedWave::Current)
            {
                2
            } else {
                1
            }
        );
    }
}

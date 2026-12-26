use super::*;
use crate::frontend::owner_unavailable;
use std::{cell::Cell, io};
use tokio::sync::oneshot;

const RECEIPT: UploadReceipt = ([0x2d; 32], LARGE_OBJECT_LIMIT as u64);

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
        let mut result = Box::pin(publish_shared_sealed_wave(replies, RECEIPT, publication));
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
            let failure = publish_shared_sealed_wave(replies, RECEIPT, async |receipt, debt| {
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
        let error = publish_shared_sealed_wave(replies, RECEIPT, never)
            .await
            .unwrap_err();
        assert_eq!(error.code(), code);
    }
}

use super::{WaveKind, decide};
use crate::frontend::{cluster::cas::live_write, disconnected, forward_until, owner_unavailable};
use std::{future::pending, io, sync::Arc};
use tokio::{sync::Semaphore, time::Instant};
use tonic::{Code, Response, Status};

fn peer_disconnect(kind: io::ErrorKind) -> Status {
    let mut error = Status::unavailable("synthetic connector failure");
    error.set_source(Arc::new(io::Error::from(kind)));
    owner_unavailable(&error)
}

fn assert_refusal_wins(refusal: &Status) {
    let lost = peer_disconnect(io::ErrorKind::ConnectionRefused);
    assert!(disconnected(&lost));
    assert!(!disconnected(refusal));
    for tolerate_one in [false, true] {
        for disconnect_first in [false, true] {
            let mut replies = [
                Some(Err(lost.clone())),
                Some(Ok(())),
                Some(Err(refusal.clone())),
            ];
            if !disconnect_first {
                replies.swap(0, 2);
            }
            let actual = decide(tolerate_one, replies).expect_err("wave must refuse");
            assert_eq!(
                (actual.code(), actual.message()),
                (refusal.code(), refusal.message()),
                "tolerate_one={tolerate_one}, disconnect_first={disconnect_first}"
            );
            // The catalog checks this predicate before attempting an abort.
            assert!(
                !disconnected(&actual),
                "refusal became eligible for abort: {actual:?}"
            );
        }
    }
}

#[test]
fn destination_refusals_take_precedence_over_disconnect_in_either_order() {
    for refusal in [
        Status::resource_exhausted("owner unary queue full"),
        Status::deadline_exceeded("peer deadline exceeded"),
        Status::unavailable("owner is draining"),
        Status::unavailable(crate::incoming::WRONG_MEMBER),
        Status::data_loss("unexpected replica acknowledgement"),
        Status::data_loss("inconsistent replica response"),
    ] {
        assert_refusal_wins(&refusal);
    }
}

#[test]
fn the_disconnect_marker_survives_a_strict_wave_but_not_grpc_headers() {
    for kind in [
        io::ErrorKind::ConnectionRefused,
        io::ErrorKind::ConnectionReset,
    ] {
        let lost = peer_disconnect(kind);
        assert_eq!(lost.code(), Code::Unavailable);
        assert!(disconnected(&lost));
        let replies = [Some(Ok(11)), Some(Err(lost.clone())), Some(Ok(29))];
        let strict = decide(false, replies.clone()).expect_err("strict wave needs all owners");
        assert!(disconnected(&strict));
        assert_eq!(decide(true, replies).unwrap(), [Some(11), None, Some(29)]);

        // Reconstruct what the remote caller can see over gRPC. HTTP
        // response extensions never cross the peer connection.
        let response = lost.clone().into_http::<()>();
        let wire = Status::from_header_map(response.headers()).expect("gRPC status headers");
        assert_eq!((wire.code(), wire.message()), (lost.code(), lost.message()));
        let strict = decide(false, [Some(Ok(11)), Some(Err(wire.clone())), Some(Ok(29))])
            .expect_err("a wire refusal still fails a strict wave");
        assert!(!disconnected(&strict));
        assert_refusal_wins(&wire);
    }
}

#[tokio::test]
async fn local_admission_and_write_timeouts_are_ineligible_for_abort() {
    let pool = Arc::new(Semaphore::new(0));
    let capacity = WaveKind::AdmittedUnary(Instant::now())
        .reserve(&pool, "owner unary queue full")
        .await
        .expect_err("admission deadline expires without a slot");
    assert_eq!(capacity.code(), Code::ResourceExhausted);

    let peer_wait = forward_until(pending::<Result<Response<()>, Status>>(), Instant::now())
        .await
        .expect_err("local owner RPC timer expires");
    let whole_write = live_write(Instant::now(), pending::<Result<(), Status>>())
        .await
        .expect_err("local growth deadline expires");
    assert_eq!(peer_wait.code(), Code::DeadlineExceeded);
    assert_eq!(whole_write.code(), Code::DeadlineExceeded);

    for timeout in [capacity, peer_wait, whole_write] {
        assert_refusal_wins(&timeout);
    }
}

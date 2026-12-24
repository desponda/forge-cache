use super::Flights;
use prost::bytes::Bytes;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};
use tonic::{Code, Status};

// Keep every origin in flight until all four callers have entered. The
// receiver has its own deadline in case a waiter never wakes up.
fn wave(
    flights: &Arc<Flights>,
    requests: [([u8; 32], u64); 4],
    failure: bool,
) -> Vec<Result<Bytes, Status>> {
    let (tx, rx) = mpsc::channel();
    let deadline = Instant::now() + Duration::from_secs(5);
    for (index, (key, size)) in requests.into_iter().enumerate() {
        let flights = Arc::clone(flights);
        let tx = tx.clone();
        thread::spawn(move || {
            let result = flights.read(key, size, || {
                loop {
                    let (origins, joined) = flights.counts();
                    if origins + joined == 4 {
                        break;
                    }
                    assert!(Instant::now() < deadline, "calls failed to overlap");
                    thread::yield_now();
                }
                if failure {
                    Err(Status::data_loss("corrupt chunk"))
                } else if size != 3 {
                    Err(Status::not_found("size mismatch"))
                } else {
                    Ok(Bytes::from(vec![key[0]; 3]))
                }
            });
            tx.send((index, result)).unwrap();
        });
    }
    drop(tx);
    let mut replies: Vec<_> = (0..4)
        .map(|_| {
            rx.recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap()
        })
        .collect();
    replies.sort_by_key(|(index, _)| *index);
    replies.into_iter().map(|(_, result)| result).collect()
}

#[test]
fn overlapping_reads_share_one_buffer_only_until_completion() {
    let flights = Arc::new(Flights::default());
    let replies = wave(&flights, [([7; 32], 3); 4], false);
    assert_eq!(flights.counts(), (1, 3));
    let first = replies[0].as_ref().unwrap();
    for reply in &replies {
        let bytes = reply.as_ref().unwrap();
        assert_eq!(bytes.as_ref(), &[7; 3]);
        assert_eq!(bytes.as_ptr(), first.as_ptr());
    }
    // A completed response can still be streaming when the object is evicted.
    let missing = flights.read([7; 32], 3, || Err(Status::not_found("evicted")));
    assert_eq!(missing.unwrap_err().code(), Code::NotFound);
    assert_eq!(flights.counts(), (2, 3));
}

#[test]
fn corrupt_origin_wakes_every_waiter_and_allows_retry() {
    let flights = Arc::new(Flights::default());
    for reply in wave(&flights, [([7; 32], 3); 4], true) {
        assert_eq!(reply.unwrap_err().code(), Code::DataLoss);
    }
    assert_eq!(flights.counts(), (1, 3));
    let retry = flights.read([7; 32], 3, || Ok(Bytes::from(vec![7; 3])));
    assert_eq!(retry.unwrap().as_ref(), &[7; 3]);
    assert_eq!(flights.counts(), (2, 3));
}

#[test]
fn different_digests_and_sizes_make_independent_progress() {
    let flights = Arc::new(Flights::default());
    let requests = [([7; 32], 3), ([7; 32], 4), ([8; 32], 3), ([9; 32], 3)];
    let replies = wave(&flights, requests, false);
    assert_eq!(flights.counts(), (4, 0));
    for ((key, size), reply) in requests.into_iter().zip(replies) {
        if size == 3 {
            assert_eq!(reply.unwrap().as_ref(), &[key[0]; 3]);
        } else {
            assert_eq!(reply.unwrap_err().code(), Code::NotFound);
        }
    }
}

#[tokio::test]
async fn cancelling_first_caller_keeps_the_joined_read_alive() {
    use tokio::task::{spawn_blocking, yield_now};

    let limit = Duration::from_secs(5);
    let flights = Arc::new(Flights::default());
    let (release, wait) = mpsc::channel();
    let (started, ready) = tokio::sync::oneshot::channel();
    let first = flights.clone();
    let caller = tokio::spawn(async move {
        spawn_blocking(move || {
            first.read([7; 32], 3, || {
                started.send(()).unwrap();
                wait.recv_timeout(limit).unwrap();
                Ok(Bytes::from_static(b"abc"))
            })
        })
        .await
    });
    tokio::time::timeout(limit, async {
        ready.await.unwrap();
        let second = flights.clone();
        let follower = spawn_blocking(move || second.read([7; 32], 3, || panic!("duplicate load")));
        while flights.counts() != (1, 1) {
            yield_now().await;
        }
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        release.send(()).unwrap();
        assert_eq!(follower.await.unwrap().unwrap().as_ref(), b"abc");
        let retry = flights.read([7; 32], 3, || Ok(Bytes::from_static(b"abc")));
        assert_eq!(retry.unwrap().as_ref(), b"abc");
        assert_eq!(flights.counts(), (2, 1));
    })
    .await
    .unwrap();
}

#[test]
fn unwinding_loader_releases_registration() {
    let flights = Flights::default();
    let panic = std::panic::catch_unwind(|| {
        let _ = flights.read([1; 32], 3, || panic!("interrupted load"));
    });
    assert!(panic.is_err());
    assert_eq!(
        flights
            .read([1; 32], 3, || Ok(Bytes::from_static(b"abc")))
            .unwrap(),
        &b"abc"[..]
    );
    assert_eq!(flights.counts(), (2, 0));
}

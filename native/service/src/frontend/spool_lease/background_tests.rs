use super::*;
use crate::cas_dir::Dir;
use std::{future::poll_fn, pin::pin, task::Poll};

const MAX: u64 = LARGE_OBJECT_LIMIT as u64;

#[test]
fn background_grace_protects_the_foreground_and_expiry_refuses_available_space() {
    let dir = Dir::new();
    let lease = SpoolLease::open(&dir.0, 2, 2 * MAX).unwrap();
    let foreground = lease.reserve(MAX).unwrap();
    let just_before = BACKGROUND_GRACE - Duration::from_nanos(1);
    assert!(lease.try_background(MAX, just_before).unwrap().is_none());

    let second = lease.reserve(MAX).unwrap();
    assert!(
        lease
            .try_background(MAX, BACKGROUND_GRACE)
            .unwrap()
            .is_none()
    );
    drop(second);
    assert_eq!(
        lease
            .try_background(MAX, BACKGROUND_WAIT)
            .err()
            .unwrap()
            .kind(),
        ErrorKind::WouldBlock
    );

    let background = lease
        .try_background(MAX, BACKGROUND_GRACE)
        .unwrap()
        .unwrap();
    assert_eq!(
        lease.reserve(1).err().unwrap().kind(),
        ErrorKind::WouldBlock
    );
    drop((background, foreground));
    assert!(lease.try_background(MAX, Duration::ZERO).unwrap().is_some());
}

#[test]
fn background_grace_also_keeps_bytes_for_a_foreground_object() {
    let dir = Dir::new();
    let lease = SpoolLease::open(&dir.0, 3, MAX + 16).unwrap();
    let _foreground = lease.reserve(16).unwrap();
    assert!(lease.try_background(1, Duration::ZERO).unwrap().is_none());
    let _background = lease.try_background(1, BACKGROUND_GRACE).unwrap().unwrap();
    // This third allocation has a file slot but cannot exceed the byte limit.
    assert_eq!(
        lease.reserve(MAX).err().unwrap().kind(),
        ErrorKind::WouldBlock
    );
    assert!(lease.reserve(MAX - 1).is_ok());
}

#[tokio::test]
async fn background_class_lasts_through_the_final_spool_reference() {
    let dir = Dir::new();
    let lease = SpoolLease::open(&dir.0, 2, 2 * MAX).unwrap();
    let reservation = lease.reserve_background(5).await.unwrap();
    let spool = reservation
        .create()
        .unwrap()
        .append(0, b"bytes")
        .unwrap()
        .seal(Sha256::digest(b"bytes").into())
        .unwrap();
    let retained = Arc::clone(&spool);
    drop(spool);

    assert!(lease.try_background(1, BACKGROUND_GRACE).unwrap().is_none());
    let foreground = lease.reserve(MAX).unwrap();
    drop((retained, foreground));
    assert!(lease.try_background(MAX, Duration::ZERO).unwrap().is_some());
}

#[tokio::test]
async fn cancelling_a_background_wait_leaves_no_reservation() {
    let dir = Dir::new();
    let lease = SpoolLease::open(&dir.0, 2, 2 * MAX).unwrap();
    let first = lease.reserve(MAX).unwrap();
    let second = lease.reserve(MAX).unwrap();
    {
        let mut waiting = pin!(lease.reserve_background(MAX));
        poll_fn(|cx| {
            assert!(waiting.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }
    drop((first, second));
    let background = lease.reserve_background(MAX).await.unwrap();
    assert!(lease.reserve(MAX).is_ok());
    drop(background);
    assert_eq!(
        lease
            .reserve_background(2 * MAX + 1)
            .await
            .err()
            .unwrap()
            .kind(),
        ErrorKind::InvalidInput
    );
}

//! Observe file-aligned proof reads at the scratch I/O boundary. The
//! per-spool counter measures logical work independent of page cache.

use super::*;
use crate::{cas_dir::Dir, frontend::spool_lease::SpoolLease};
use sha2::{Digest, Sha256};
use std::time::Duration;
use tokio::{sync::Semaphore, time::timeout};
use tokio_stream::StreamExt;

const BLOCK: usize = 64 << 10;
const LENGTH: usize = 5 * BLOCK;
const WAIT: Duration = Duration::from_secs(5);

fn payload() -> Vec<u8> {
    (0..LENGTH)
        .map(|at| ((at % 251) ^ ((at / BLOCK) * 19)) as u8)
        .collect()
}

fn spool(lease: &SpoolLease, bytes: &[u8]) -> Arc<SpoolFile> {
    lease
        .create(bytes.len() as u64)
        .unwrap()
        .append(0, bytes)
        .unwrap()
        .seal(Sha256::digest(bytes).into())
        .unwrap()
}

fn response(
    source: Arc<SpoolFile>,
    slots: &Arc<Semaphore>,
    range: Range<usize>,
) -> BoxStream<ReadResponse> {
    stream(
        source,
        range.start as u64..range.end as u64,
        Arc::new(slots.clone().try_acquire_owned().unwrap()),
        Instant::now() + WAIT,
    )
}

#[tokio::test]
async fn scratch_read_cost_matches_exact_head_tail_and_whole_windows() {
    let dir = Dir::new();
    let data = payload();
    let lease = SpoolLease::open(&dir.0, 1, LENGTH as u64).unwrap();
    let spool = spool(&lease, &data);
    let slots = Arc::new(Semaphore::new(1));
    let mut expected_reads = 0;
    for (range, frames) in [
        (0..2 * BLOCK, &[BLOCK, BLOCK][..]),
        (LENGTH - 2 * BLOCK..LENGTH, &[BLOCK, BLOCK][..]),
        (17..2 * BLOCK + 17, &[BLOCK - 17, BLOCK, 17][..]),
        (
            LENGTH - 2 * BLOCK - 17..LENGTH - 17,
            &[17, BLOCK, BLOCK - 17][..],
        ),
        (0..LENGTH, &[BLOCK; 5][..]),
        (LENGTH..LENGTH, &[][..]),
    ] {
        let mut body = response(spool.clone(), &slots, range.clone());
        let mut at = range.start;
        for &length in frames {
            let frame = timeout(WAIT, body.next()).await.unwrap().unwrap().unwrap();
            assert_eq!(&frame.data[..], &data[at..at + length]);
            at += length;
            expected_reads += 1;
            assert_eq!(
                spool.replay_reads(),
                (expected_reads, expected_reads * BLOCK)
            );
        }
        assert_eq!(at, range.end);
        assert!(timeout(WAIT, body.next()).await.unwrap().is_none());
        assert_eq!(
            spool.replay_reads(),
            (expected_reads, expected_reads * BLOCK)
        );
        assert_eq!(slots.available_permits(), 1);
    }
}

#[tokio::test]
async fn scratch_read_cost_cancellation_leaves_unrequested_windows_unread() {
    let dir = Dir::new();
    let lease = SpoolLease::open(&dir.0, 1, LENGTH as u64).unwrap();
    let data = payload();
    let spool = spool(&lease, &data);
    let slots = Arc::new(Semaphore::new(1));
    let mut body = response(spool.clone(), &slots, 17..2 * BLOCK + 17);
    let frame = timeout(WAIT, body.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(&frame.data[..], &data[17..BLOCK]);
    drop(body);
    assert_eq!(spool.replay_reads(), (1, BLOCK));
    assert_eq!(slots.available_permits(), 0);
    drop(frame);
    assert_eq!(slots.available_permits(), 1);

    // A new response reads only its own final block. Holding an observer
    // Arc above lets us check actual work even after both bodies finish.
    let mut retry = response(spool.clone(), &slots, LENGTH - 1..LENGTH);
    let last = timeout(WAIT, retry.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(&last.data[..], &data[LENGTH - 1..]);
    drop(last);
    assert!(timeout(WAIT, retry.next()).await.unwrap().is_none());
    assert_eq!(spool.replay_reads(), (2, 2 * BLOCK));
    assert_eq!(slots.available_permits(), 1);
    drop(spool);
    assert!(lease.create(LENGTH as u64).is_ok());
}

#[test]
fn scratch_read_cost_cannot_open_a_head_range_after_bad_tail_authentication() {
    let dir = Dir::new();
    let lease = SpoolLease::open(&dir.0, 1, LENGTH as u64).unwrap();
    let data = payload();
    let expected = Sha256::digest(&data).into();
    let tail = data[LENGTH - 1] ^ 1;
    let error = lease
        .create(LENGTH as u64)
        .unwrap()
        .append(0, &data[..LENGTH - 1])
        .unwrap()
        .append((LENGTH - 1) as u64, &[tail])
        .unwrap()
        .seal(expected)
        .err()
        .expect("a correct head must not open replay before full-digest verification");
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    let recovered = spool(&lease, &data);
    assert_eq!(recovered.replay_reads(), (0, 0));
}

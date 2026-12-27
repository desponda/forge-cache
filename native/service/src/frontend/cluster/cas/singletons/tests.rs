use super::*;
use std::time::Duration;
use tonic::Code;

fn join<'a>(
    queue: &'a Queue,
    peers: &Arc<Vec<[Frontend; 3]>>,
    tag: u8,
) -> (Registration<'a>, oneshot::Receiver<Outcome>) {
    let mut data = Vec::with_capacity(1 << 20);
    data.resize(2048, tag);
    let mut hash = String::with_capacity(1 << 20);
    hash.push_str(&"a".repeat(64));
    let (answer, result) = oneshot::channel();
    let slot = Waiting {
        id: Arc::new(()),
        peers: peers.clone(),
        revision: 5,
        group: 0,
        until: Instant::now() + Duration::from_secs(1),
        blob: ([tag; 32], 2048),
        item: Item {
            data,
            digest: Some(api::Digest {
                hash,
                size_bytes: 2048,
            }),
            ..Default::default()
        },
        answer,
        boundary: false,
    };
    (queue.register(slot).unwrap(), result)
}

#[test]
fn claimed_and_cancelled_boundaries_survive_out_of_order_grants() {
    for cancel in [false, true] {
        let queue = Queue::default();
        let peers = Arc::new(Vec::new());
        let (first, _a) = join(&queue, &peers, 1);
        let (second, _b) = join(&queue, &peers, 2);
        queue.boundary().unwrap();
        let (third, _c) = join(&queue, &peers, 3);
        if cancel {
            drop(second);
        } else {
            assert_eq!(second.claim(true).unwrap().unwrap().len(), 1);
        }
        assert_eq!(first.claim(true).unwrap().unwrap().len(), 1);
        assert_eq!(third.claim(true).unwrap().unwrap().len(), 1);
    }
}

#[test]
fn queued_storage_is_bounded_by_the_final_item_length() {
    let queue = Queue::default();
    let peers = Arc::new(Vec::new());
    let (first, _a) = join(&queue, &peers, 1);
    let items = first.claim(true).unwrap().unwrap();
    let item = &items[0].item;
    assert_eq!(item.data.capacity(), 2048);
    assert_eq!(item.digest.as_ref().unwrap().hash.capacity(), 64);
}

#[test]
fn epoch_lookup_expiry_only_refuses_items_out_of_time() {
    let queue = Queue::default();
    let peers = Arc::new(Vec::new());
    let (first, mut a) = join(&queue, &peers, 1);
    let (_second, mut b) = join(&queue, &peers, 2);
    let (_third, mut c) = join(&queue, &peers, 3);
    let (_fourth, mut d) = join(&queue, &peers, 4);
    let mut group = first.claim(true).unwrap().unwrap();
    assert_eq!(group.len(), 4);
    // Simulate an epoch read that straddles two different arrival cutoffs.
    let now = Instant::now();
    let next = now + Duration::from_millis(2);
    group[0].until = now;
    group[1].until = next + Duration::from_millis(1);
    group[2].until = now - Duration::from_millis(1);
    group[3].until = next;
    assert_eq!(dispatch_cutoff(&mut group, now), Some(next));
    let entries: Vec<_> = group.iter().map(|w| w.blob.0[0]).collect();
    assert_eq!(entries, [2, 4]);
    for rx in [&mut a, &mut c] {
        assert_eq!(
            rx.try_recv().unwrap().unwrap_err().code(),
            Code::ResourceExhausted
        );
    }
    for rx in [&mut b, &mut d] {
        assert_eq!(
            rx.try_recv().unwrap_err(),
            oneshot::error::TryRecvError::Empty
        );
    }
    assert_eq!(
        dispatch_cutoff(&mut group, next + Duration::from_secs(1)),
        None
    );
    assert!(group.is_empty());
    for rx in [&mut b, &mut d] {
        assert_eq!(
            rx.try_recv().unwrap().unwrap_err().code(),
            Code::ResourceExhausted
        );
    }
}

#[tokio::test]
async fn a_stalled_epoch_read_releases_every_expired_request() {
    let queue = Queue::default();
    let peers = Arc::new(Vec::new());
    let (first, mut a) = join(&queue, &peers, 1);
    let (_second, mut b) = join(&queue, &peers, 2);
    let mut group = first.claim(true).unwrap().unwrap();
    let deadline = Instant::now() + Duration::from_millis(50);
    for w in &mut group {
        w.until = deadline;
    }
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        confirm_before_dispatch(&mut group, std::future::pending()),
    )
    .await
    .expect("a stalled epoch lookup kept the writer seat")
    .unwrap();
    assert_eq!(result, None);
    assert!(group.is_empty());
    for receiver in [&mut a, &mut b] {
        assert_eq!(
            receiver.try_recv().unwrap().unwrap_err().code(),
            Code::ResourceExhausted
        );
    }
}

#[tokio::test]
async fn a_stalled_epoch_read_expires_one_item_and_keeps_the_other() {
    let queue = Queue::default();
    let peers = Arc::new(Vec::new());
    let (first, a) = join(&queue, &peers, 1);
    let (_second, mut b) = join(&queue, &peers, 2);
    let mut group = first.claim(true).unwrap().unwrap();
    let now = Instant::now();
    let later = now + Duration::from_secs(30);
    group[0].until = now + Duration::from_millis(50);
    group[1].until = later;
    // The same confirmation stays pending until caller one gets its refusal.
    let check = async {
        let error = a.await.unwrap().unwrap_err();
        assert_eq!(error.code(), Code::ResourceExhausted);
        assert_eq!(error.message(), BUSY);
        Ok(())
    };
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        confirm_before_dispatch(&mut group, check),
    )
    .await
    .expect("the first caller must not wait for the second deadline")
    .unwrap();
    assert_eq!(result, Some(later));
    assert_eq!(group.len(), 1);
    assert_eq!(group[0].blob.0, [2; 32]);
    assert_eq!(
        b.try_recv().unwrap_err(),
        oneshot::error::TryRecvError::Empty
    );
}

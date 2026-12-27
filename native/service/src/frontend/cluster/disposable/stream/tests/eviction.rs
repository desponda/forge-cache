use super::*;
use crate::frontend::ram;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio_stream::StreamExt as _;

const WAIT: Duration = Duration::from_secs(6);
const REPLACEMENT: &[u8] = b"abcdefghij";

#[tokio::test]
async fn hot_first_hit_capacity_eviction_keeps_a_held_range_charged() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let peer = peer(listener.local_addr().unwrap().port());
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let task = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let handler = hyper::service::service_fn(move |request| {
            let wire = match count.fetch_add(1, Ordering::Relaxed) {
                0 => Reply::Exact,
                1 => Reply::Missing,
                _ => panic!("unexpected owner call"),
            };
            reply(request, wire)
        });
        hyper::server::conn::http2::Builder::new(TokioExecutor::new())
            .serve_connection(TokioIo::new(socket), handler)
            .await
            .unwrap();
    });

    let dir = Dir::new();
    let mut router = router(peer, &dir);
    // Room for either object, so the second verified admission must evict
    // the first regardless of its position or reference bit in the clock.
    assert_eq!(PAYLOAD.len(), REPLACEMENT.len());
    let cache =
        ram::Cache::with_policy(PAYLOAD.len() as u64, ram::Admission::FirstHit, true, false)
            .unwrap()
            .unwrap();
    router.ram = Some(cache.clone());
    let transfers = &router.transport().transfers;
    let free = transfers.available_permits();
    assert!(free >= 2);

    let read = async |bytes: &'static [u8], offset, limit| {
        let mut response = router
            .read(read_request(bytes, offset, limit))
            .await?
            .into_inner();
        let frame = response.next().await.expect("expected bytes")?;
        assert!(response.next().await.is_none());
        Ok::<Bytes, Status>(frame.data)
    };
    let seeded = timeout(WAIT, read(PAYLOAD, 0, 0)).await.unwrap().unwrap();
    assert_eq!(&seeded[..], PAYLOAD);
    drop(seeded);
    assert_eq!(transfers.available_permits(), free);

    let warm = timeout(WAIT, read(PAYLOAD, 1, 5)).await.unwrap().unwrap();
    assert_eq!(&warm[..], &PAYLOAD[1..6]);
    let slice = warm.slice(1..4);
    drop(warm);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(transfers.available_permits(), free - 1);

    // Supply exact bytes at the existing validated batch admission boundary.
    cache.admit_batch(
        (Sha256::digest(REPLACEMENT).into(), REPLACEMENT.len() as u64),
        &Bytes::from_static(REPLACEMENT),
    );
    let usage = cache.snapshot().unwrap();
    assert_eq!(usage.counts.evictions, 1);
    assert_eq!(
        (usage.resident_keys, usage.resident_bytes),
        (1, REPLACEMENT.len())
    );
    assert_eq!(&slice[..], &PAYLOAD[2..5]);
    assert_eq!(transfers.available_permits(), free - 1);

    let error = timeout(WAIT, router.read(read_request(PAYLOAD, 1, 5)))
        .await
        .unwrap()
        .err()
        .expect("an evicted key must consult its owner");
    assert_eq!(error.code(), Code::NotFound);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(transfers.available_permits(), free - 1);
    assert_eq!(&slice[..], &PAYLOAD[2..5]);

    let replacement = timeout(WAIT, read(REPLACEMENT, 0, 0))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&replacement[..], REPLACEMENT);
    drop(replacement);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(transfers.available_permits(), free - 1);
    drop(slice);
    assert_eq!(transfers.available_permits(), free);

    task.abort();
    assert!(
        timeout(WAIT, task)
            .await
            .unwrap()
            .unwrap_err()
            .is_cancelled()
    );
}

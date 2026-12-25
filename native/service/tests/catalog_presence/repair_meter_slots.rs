//! Additional catalog repair meter cases for transport failure before the
//! first or second source read. The parent fixture covers the last slot.

use super::*;

async fn unavailable_in_slot(order: [usize; 3]) {
    let root = TestRoot::new().unwrap();
    let mut tasks = JoinSet::new();
    let blob = Arc::new(Blob::new());
    let (ports, pins, calls) = owners(&blob, &mut tasks).await;
    // Keep endpoint and pin paired. Only change the ordering stored in
    // the bootstrap. Owner index 2 is the fixture's unavailable endpoint.
    let (path, ledger, mut gates) = metadata(
        &root,
        &blob,
        order.map(|owner| ports[owner]),
        order.map(|owner| pins[owner]),
        &mut tasks,
    )
    .await;
    let mut first = start_router_with_policy(&root, &path, 2);
    let mut second = start_router_with_policy(&root, &path, 2);
    assert_ne!(first.ready.address, second.ready.address);
    let refused_before = calls[2].refusals.load(Relaxed);
    ledger.active.store(true, Relaxed);
    for _ in 0..SWEEPS {
        for gate in pair(&mut gates).await {
            gate.send(()).expect("live repair worker");
        }
    }
    // A new scan from each router is a completion witness for its prior
    // attempt, including any unexpected write or retirement.
    let next = pair(&mut gates).await;
    let reads = calls.each_ref().map(|owner| owner.reads.load(Relaxed));
    let bytes = calls.each_ref().map(|owner| owner.bytes.load(Relaxed));
    let writes = calls.each_ref().map(|owner| owner.writes.load(Relaxed));
    assert!(
        calls[2].refusals.load(Relaxed) > refused_before,
        "no destination refusal for placement order {order:?}"
    );
    assert_eq!(bytes[2], 0, "unavailable slot emitted payload");
    assert_eq!(writes, [0; 3], "transport refusal was treated as absence");
    assert_eq!(
        ledger.unexpected.load(Relaxed),
        0,
        "repair attempted retirement or unexpected metadata I/O"
    );
    assert!(
        reads[0] + reads[1] <= MAX_READS && bytes[0] + bytes[1] <= MAX_READS * SIZE,
        "placement order {order:?} exceeded healthy read budget: {reads:?}, {bytes:?}"
    );
    drop(next);
    stop(&mut first);
    stop(&mut second);
    tasks.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unavailable_first_preserves_the_ticket_without_wasted_reads() {
    unavailable_in_slot([2, 0, 1]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unavailable_middle_preserves_the_ticket_without_wasted_reads() {
    unavailable_in_slot([0, 2, 1]).await;
}

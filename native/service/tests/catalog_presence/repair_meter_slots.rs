//! Owner order, retry accounting and exact ticket retirement on rejoin.

use super::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

pub(super) async fn persistent_outage(order: [usize; 3]) {
    let root = TestRoot::new().unwrap();
    let mut tasks = JoinSet::new();
    let blob = Arc::new(Blob::new());
    let (ports, pins, calls) = owners(&blob, &mut tasks).await;
    for owner in 0..2 {
        verify_source(ports[owner], pins[owner], &blob).await;
        assert_eq!(calls[owner].reads.load(Relaxed), 1);
        assert_eq!(calls[owner].completed_reads.load(Relaxed), 1);
        assert_eq!(calls[owner].bytes.load(Relaxed), SIZE);
    }
    // Move the pinned endpoint and its identity together.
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
    ledger.revision.store(2, Relaxed);
    let mut held = pair(&mut gates).await;
    let mut first_pass = None;
    for sweep in 1..=SWEEPS {
        for gate in held {
            gate.send(()).expect("live repair worker");
        }
        // Neither router can start the next pass until both counters have
        // been sampled. A late healthy read cannot hide under the total cap.
        held = pair(&mut gates).await;
        assert_eq!(calls[2].refusals.load(Relaxed) - refused_before, 2 * sweep);
        let healthy = [0, 1].map(|i| {
            let owner = &calls[i];
            [
                owner.reads.load(Relaxed),
                owner.completed_reads.load(Relaxed),
                owner.bytes.load(Relaxed),
                owner.probes.load(Relaxed),
            ]
        });
        assert_eq!(
            *first_pass.get_or_insert(healthy),
            healthy,
            "order {order:?}, sweep {sweep} repeated healthy owner work"
        );
        assert!(held.iter().all(|gate| !gate.is_closed()));
    }
    let cutoff = order.iter().position(|&owner| owner == 2).unwrap();
    for (slot, owner) in order.into_iter().enumerate() {
        let call = &calls[owner];
        assert_eq!(
            call.writes.load(Relaxed),
            0,
            "unexpected upload to slot {slot}"
        );
        assert_eq!(call.write_bytes.load(Relaxed), 0);
        if owner == 2 {
            assert_eq!(call.refusals.load(Relaxed) - refused_before, 2 * SWEEPS);
            assert_eq!(call.completed_reads.load(Relaxed), 0);
            assert_eq!(call.bytes.load(Relaxed), 0);
            continue;
        }
        let completed = call.completed_reads.load(Relaxed) - 1;
        // Only the first pass from each router can reach an earlier
        // healthy member. Later passes must go to the failed member first.
        let cap = if slot < cutoff { 2 } else { 0 };
        assert!(
            completed <= cap,
            "order {order:?}, slot {slot}: {completed} complete reads, expected at most {cap}"
        );
        assert_eq!(call.bytes.load(Relaxed) - SIZE, completed * SIZE);
    }
    assert_eq!(ledger.revision.load(Relaxed), 2);
    assert_eq!(
        ledger.unexpected.load(Relaxed),
        0,
        "unexpected retirement or metadata I/O"
    );
    drop(held);
    stop(&mut first);
    stop(&mut second);
    tasks.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unavailable_first_preserves_the_ticket_without_wasted_reads() {
    persistent_outage([2, 0, 1]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unavailable_middle_preserves_the_ticket_without_wasted_reads() {
    persistent_outage([0, 2, 1]).await;
}

async fn next(gates: &mut mpsc::Receiver<oneshot::Sender<()>>) -> oneshot::Sender<()> {
    let gate = timeout(CALL, gates.recv())
        .await
        .expect("next repair scan deadline")
        .expect("next repair scan");
    assert!(!gate.is_closed(), "repair scan already timed out");
    gate
}

async fn verify_credits(router: &Service, failures: usize, completions: usize) {
    let address = router.ready.inventory.expect("repair metrics endpoint");
    let response = timeout(CALL, async {
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream
            .write_all(
                format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = String::new();
        stream
            .take(16 << 10)
            .read_to_string(&mut response)
            .await
            .unwrap();
        response
    })
    .await
    .expect("bounded repair metrics scrape");
    assert!(response.len() < (16 << 10) && response.starts_with("HTTP/1.1 200 "));
    for (metric, expected) in [
        ("repair_failures", failures),
        ("repair_completions", completions),
    ] {
        let prefix = format!("forge_mirror_{metric}_total{{group=\"0\"}} ");
        let actual: Vec<_> = response
            .lines()
            .filter_map(|line| line.strip_prefix(&prefix))
            .collect();
        assert_eq!(actual, [expected.to_string().as_str()], "{metric}");
    }
}

async fn returns_in_slot(order: [usize; 3], check_followup: bool) {
    let root = TestRoot::new().unwrap();
    let mut tasks = JoinSet::new();
    let blob = Arc::new(Blob::new());
    let (ports, pins, calls) = owners(&blob, &mut tasks).await;
    let (path, ledger, mut gates) = metadata(
        &root,
        &blob,
        order.map(|owner| ports[owner]),
        order.map(|owner| pins[owner]),
        &mut tasks,
    )
    .await;
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_INVENTORY_PORT", "0")
        .arg("quorum-router")
        .arg(&path)
        .arg("0");
    let mut router = root
        .start(command, START)
        .expect("metrics-enabled repair router");
    let refused_before = calls[2].refusals.load(Relaxed);
    ledger.revision.store(2, Relaxed);
    for _ in 0..SWEEPS {
        next(&mut gates).await.send(()).expect("live repair worker");
    }
    let resume = next(&mut gates).await;
    assert_eq!(calls[2].refusals.load(Relaxed) - refused_before, SWEEPS);
    assert_eq!(ledger.revision.load(Relaxed), 2);
    assert_eq!(ledger.unexpected.load(Relaxed), 0);
    assert_eq!(
        calls.each_ref().map(|owner| owner.writes.load(Relaxed)),
        [0; 3]
    );

    let completed_before = calls
        .each_ref()
        .map(|owner| owner.completed_reads.load(Relaxed));
    let bytes_before = calls.each_ref().map(|owner| owner.bytes.load(Relaxed));
    assert!(
        ledger
            .recovery
            .set(RecoveryWitness {
                owners: calls.clone(),
                completed_before
            })
            .is_ok()
    );
    calls[2].returned.store(true, Relaxed);
    resume
        .send(())
        .expect("worker still waiting when owner returns");
    timeout(CALL, ledger.polled_empty.notified())
        .await
        .expect("empty repair scan after exact retirement");
    assert_eq!(ledger.revision.load(Relaxed), 3);
    assert_eq!(ledger.unexpected.load(Relaxed), 0);
    assert_eq!(
        calls.each_ref().map(|owner| owner.writes.load(Relaxed)),
        [0, 0, 1]
    );
    verify_credits(&router, SWEEPS, 1).await;
    for (((call, before), port), pin) in calls.iter().zip(bytes_before).zip(ports).zip(pins) {
        assert_eq!(call.bytes.load(Relaxed) - before, SIZE);
        verify_source(port, pin, &blob).await;
    }
    if check_followup {
        followup(&router, &ledger, &calls, &mut gates, order[0], &blob).await;
    }
    stop(&mut router);
    assert_eq!(ledger.unexpected.load(Relaxed), 0);
    tasks.shutdown().await;
}

async fn followup(
    router: &Service,
    ledger: &Ledger,
    calls: &[Arc<Calls>; 3],
    gates: &mut mpsc::Receiver<oneshot::Sender<()>>,
    failed: usize,
    first: &Blob,
) {
    assert_ne!(
        failed, 2,
        "the subsequent outage must affect a different owner"
    );
    let successor = Arc::new(Blob::with_last_byte(1));
    assert_ne!(first.digest.hash, successor.digest.hash);
    let reads = calls.each_ref().map(|owner| owner.reads.load(Relaxed));
    let bytes = calls.each_ref().map(|owner| owner.bytes.load(Relaxed));
    let refusals = calls[failed].refusals.load(Relaxed);
    for (member, owner) in calls.iter().enumerate() {
        assert!(
            owner
                .followup
                .set(FollowupOwner {
                    blob: successor.clone(),
                    unavailable: member == failed,
                })
                .is_ok()
        );
    }
    assert!(ledger.followup.set(BlobKeys::new(&successor)).is_ok());
    ledger.revision.store(4, Relaxed);
    next(gates)
        .await
        .send(())
        .expect("live scan for the new digest");
    let held = next(gates).await;
    assert_eq!(calls[failed].refusals.load(Relaxed), refusals + 1);
    // A stale hint would read the returned owner before wrapping to slot zero.
    for (member, owner) in calls.iter().enumerate() {
        assert_eq!(
            owner.reads.load(Relaxed),
            reads[member] + usize::from(member == failed),
            "only the default first slot should be attempted on the new ticket"
        );
        assert_eq!(
            owner.bytes.load(Relaxed),
            bytes[member],
            "unexpected source download for the new ticket"
        );
    }
    assert_eq!(
        calls.each_ref().map(|owner| owner.writes.load(Relaxed)),
        [0, 0, 1]
    );
    assert_eq!(
        ledger.revision.load(Relaxed),
        4,
        "unverified follow-up ticket retired"
    );
    assert_eq!(ledger.unexpected.load(Relaxed), 0);
    // Reaching the next scan means the worker has accounted for the refusal.
    // Hold that scan before it returns another repair ticket.
    verify_credits(router, SWEEPS + 1, 1).await;
    assert!(!held.is_closed(), "repair scan expired during the scrape");
    drop(held);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn returning_last_owner_is_revalidated_before_exact_retirement() {
    returns_in_slot([0, 1, 2], false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn returning_middle_owner_is_revalidated_before_exact_retirement() {
    returns_in_slot([0, 2, 1], false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn successful_repair_resets_first_owner_for_a_distinct_ticket() {
    returns_in_slot([0, 1, 2], true).await;
}

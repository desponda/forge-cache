//! Small CAS acknowledgement and repair fencing on a real large-owner triple.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "telemetry/http.rs"]
mod http;
#[path = "large_two_ack/ledger.rs"]
mod ledger;
#[path = "large_rejoin/wire.rs"]
mod protocol;
#[allow(dead_code)]
mod support;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use protocol::{Blob, Peer, wrong_member};
use std::{os::unix::process::ExitStatusExt, path::Path, time::Duration};
use support::{Service, TestRoot};
use tokio::time::{MissedTickBehavior, interval, timeout};
use tonic::Code;

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(20);

fn owner(root: &TestRoot, path: &Path, port: u16, existing: bool) -> Service {
    let mut command = root.owner(path, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1");
    if existing {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START).expect("dedicated large owner")
}

fn authority(root: &TestRoot, path: &Path, scratch: &Path, ports: [u16; 3], port: u16) -> Service {
    let mut command = root.router(path, port, &[ports]);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_CLUSTER_SPOOL_DIR", scratch)
        .env("FORGE_INVENTORY_PORT", "0");
    if port != 0 {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START).expect("large two-ack authority")
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).expect("reap service");
    assert!(exit.status.success(), "{exit:?}");
}

async fn wait_for_wrong_member(routed: &Peer, acknowledged: &Blob) {
    // A previous disconnect can temporarily suppress a foreground attempt.
    // Only a real rejection from the now-running replacement opens the
    // write test. Read-only status probes never publish or retire debt.
    timeout(Duration::from_secs(35), async {
        let mut polls = interval(Duration::from_millis(200));
        polls.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            polls.tick().await;
            match routed.query(acknowledged).await {
                Err(error) if wrong_member(&error) => break,
                Ok(status) => assert_eq!(status, (true, acknowledged.size as i64)),
                Err(error) => assert!(
                    matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded),
                    "unexpected rejoin status: {error}"
                ),
            }
        }
    })
    .await
    .expect("router never observed the wrong owner pin");
}

async fn repair_failures(router: &Service) -> u64 {
    let metrics = http::scrape_while_busy(router.ready.inventory.unwrap()).await;
    let counter = |name| {
        let prefix = format!("forge_mirror_{name}_total{{group=\"0\"}} ");
        let mut rows = metrics
            .lines()
            .filter_map(|line| line.strip_prefix(&prefix));
        let value = rows
            .next()
            .unwrap_or_else(|| panic!("missing {name}"))
            .parse::<u64>()
            .unwrap();
        assert!(rows.next().is_none(), "duplicate {name}");
        value
    };
    assert_eq!(
        counter("repair_completions"),
        0,
        "repair reported success on the wrong owner"
    );
    counter("repair_failures")
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("actions").unwrap();
    let scratch = root.store("scratch").unwrap().canonicalize().unwrap();
    let dirs = ["owner-0", "owner-1", "owner-2"].map(|name| root.store(name).unwrap());
    let [first, second, mut third] = dirs.each_ref().map(|dir| owner(&root, dir, 0, false));
    let ports = [&first, &second, &third].map(|service| service.ready.address.port());
    let survivors = [Peer::owner(&first).await, Peer::owner(&second).await];
    let original = Peer::owner(&third).await;
    assert_ne!(survivors[0].pin(), survivors[1].pin());
    assert!(survivors.iter().all(|peer| peer.pin() != original.pin()));

    let router = authority(&root, &actions, &scratch, ports, 0);
    let router_port = router.ready.address.port();
    let routed = Peer::connect(&router).await;
    let healthy_batch = Blob::new(b"healthy batch");
    let healthy_stream = Blob::new(b"healthy two-frame stream");
    let healthy = [&healthy_batch, &healthy_stream];
    routed.put_batch(&[&healthy_batch]).await;
    assert_eq!(
        routed.write(&healthy_stream).await.unwrap(),
        healthy_stream.size as i64
    );
    routed.committed(&healthy).await;
    for peer in [&survivors[0], &survivors[1], &original] {
        peer.read(&healthy, true).await;
        peer.committed(&healthy).await;
    }
    ledger::wait_for(&root, &actions, 0, &[], 0).await;

    let original_pin = original.pin().clone();
    drop(original);
    let lost = third.crash(START).expect("kill and reap original owner");
    assert_eq!(lost.status.signal(), Some(9), "{lost:?}");
    let batch_a = Blob::new(b"degraded batch A");
    let batch_b = Blob::new(b"degraded batch B with distinct length");
    let streamed = Blob::new(b"degraded two-frame stream");
    let debt = [&batch_a, &batch_b, &streamed];
    let bytes = debt.iter().map(|blob| blob.size as u64).sum();
    // A duplicate input retains its response position but charges one
    // durable repair obligation for the digest.
    routed.put_batch(&[&batch_b, &batch_a, &batch_b]).await;
    assert_eq!(routed.write(&streamed).await.unwrap(), streamed.size as i64);
    routed.committed(&debt).await;
    for peer in &survivors {
        peer.read(&debt, true).await;
        peer.committed(&debt).await;
    }
    ledger::wait_for(&root, &actions, 3, &[], bytes).await;

    let foreign_dir = root.store("foreign-on-owner-2-port").unwrap();
    let foreign = owner(&root, &foreign_dir, ports[2], false);
    assert_eq!(foreign.ready.address.port(), ports[2]);
    let replacement = Peer::owner(&foreign).await;
    assert_ne!(replacement.pin(), &original_pin);
    // The same endpoint accepts both APIs with the correct new pin.
    let foreign_batch = Blob::new(b"foreign direct batch control");
    let foreign_stream = Blob::new(b"foreign direct stream control");
    replacement.put_batch(&[&foreign_batch]).await;
    assert_eq!(
        replacement.write(&foreign_stream).await.unwrap(),
        foreign_stream.size as i64
    );
    let controls = [&foreign_batch, &foreign_stream];
    replacement.read(&controls, true).await;
    replacement.committed(&controls).await;

    wait_for_wrong_member(&routed, &streamed).await;
    // The single group can have one older repair already in progress.
    // A second failed attempt witnesses repair with the replacement live.
    let failure_count = repair_failures(&router).await;
    timeout(Duration::from_secs(20), async {
        let mut ticks = interval(Duration::from_millis(200));
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            ticks.tick().await;
            if repair_failures(&router).await >= failure_count + 2 {
                break;
            }
        }
    })
    .await
    .expect("repair did not revisit the reachable wrong owner");
    let denied_batch = Blob::new(b"refused batch with the wrong member reachable");
    let denied_stream = Blob::new(b"refused stream with the wrong member reachable");
    let denied = [&denied_batch, &denied_stream];
    let error = routed
        .batch(&[&denied_batch])
        .await
        .expect_err("wrong pin acknowledged batch");
    assert!(wrong_member(&error), "{error}");
    let error = routed
        .write(&denied_stream)
        .await
        .expect_err("wrong pin acknowledged stream");
    assert!(wrong_member(&error), "{error}");
    for blob in debt.iter().chain(&denied) {
        let error = routed
            .query(blob)
            .await
            .expect_err("wrong pin reported completion");
        assert!(wrong_member(&error), "{error}");
    }
    for peer in &survivors {
        // Their append can precede the fatal third reply. Those copies
        // alone cannot create a routed acknowledgement or a new ticket.
        peer.read(&denied, true).await;
        peer.committed(&denied).await;
    }
    replacement.read(&debt, false).await;
    replacement.read(&denied, false).await;
    ledger::wait_for(&root, &actions, 3, &[], bytes).await;

    drop(routed);
    stop(router);
    ledger::check_disk(&root, &actions, &debt);
    drop(replacement);
    stop(foreign);

    let third = owner(&root, &dirs[2], ports[2], true);
    let restored = Peer::owner(&third).await;
    assert_eq!(restored.pin(), &original_pin);
    restored.read(&debt, false).await;
    let router = authority(&root, &actions, &scratch, ports, router_port);
    let routed = Peer::connect(&router).await;
    ledger::wait_for(
        &root,
        &actions,
        0,
        &[
            (3, bytes),
            (2, bytes - batch_a.size as u64),
            (2, bytes - batch_b.size as u64),
            (2, bytes - streamed.size as u64),
            (1, batch_a.size as u64),
            (1, batch_b.size as u64),
            (1, streamed.size as u64),
        ],
        0,
    )
    .await;
    for peer in [&survivors[0], &survivors[1], &restored] {
        peer.read(&healthy, true).await;
        peer.read(&debt, true).await;
        peer.committed(&debt).await;
    }
    restored.read(&denied, false).await;
    routed.committed(&debt).await;
    for blob in denied {
        assert_eq!(routed.query(blob).await.unwrap_err().code(), Code::NotFound);
    }
    drop(routed);
    stop(router);
    ledger::check_disk(&root, &actions, &[]);
    drop((survivors, restored));
    [first, second, third].into_iter().for_each(stop);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_batch_and_stream_debt_survives_wrong_large_owner_and_repairs_on_original() {
    timeout(Duration::from_secs(150), exercise())
        .await
        .expect("large owner rejoin fixture deadline");
}

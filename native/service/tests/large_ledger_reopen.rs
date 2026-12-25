//! A full large repair ledger survives CLI mistakes, refusal and cold reopen.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "large_two_ack/ledger.rs"]
mod ledger;
#[allow(dead_code)]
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

use forge_service::store::Store;
use protocol::{Blob, Peer};
use std::{
    fs,
    io::{self, Read},
    path::Path,
    process::Command,
    time::{Duration, Instant},
};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::Code;

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(20);
const CAPACITY: u32 = 65_536;
const FILLER_SIZE: u64 = 128 << 20;

fn filler(id: u32) -> ([u8; 32], u64) {
    let mut key = [0x5d; 32];
    key[..4].copy_from_slice(&id.to_be_bytes());
    (key, FILLER_SIZE)
}

fn open_ledger(dir: &Path) -> Store {
    Store::open_large_authority(dir, 16 << 20, 1024, 4096, true)
        .expect("strict reopen of stopped large action store")
}

fn verify_stopped(dir: &Path, retained: &Blob, refused: &Blob) {
    let store = open_ledger(dir);
    for start in (0..CAPACITY - 1).step_by(4096) {
        let batch = (start..(start + 4096).min(CAPACITY - 1))
            .map(filler)
            .collect();
        assert!(store.unrecorded_repairs(batch).unwrap().is_empty());
    }
    assert!(
        store
            .repair_pending(retained.key, retained.size as u64)
            .unwrap()
    );
    assert!(
        !store
            .repair_pending(refused.key, refused.size as u64)
            .unwrap()
    );
    let counts = store
        .repair_reader()
        .unwrap()
        .snapshot()
        .unwrap()
        .counts(1, Instant::now() + START, |_| 0)
        .unwrap();
    assert_eq!(counts[0].entries, u64::from(CAPACITY));
    assert_eq!(counts[0].logical_bytes, total(retained));
    assert_eq!(fs::metadata(dir.join("payload.v1.seg")).unwrap().len(), 0);
}

fn total(retained: &Blob) -> u64 {
    FILLER_SIZE * u64::from(CAPACITY - 1) + retained.size as u64
}

fn owner(root: &TestRoot, dir: &Path, port: u16) -> Service {
    let mut command = root.owner(dir, port);
    command.env("FORGE_LARGE_BLOBS", "1");
    if port != 0 {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START).expect("dedicated large owner")
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).expect("reap service");
    assert!(exit.status.success(), "{exit:?}");
}

fn refuse_cli(root: &TestRoot, command: Command, reason: &str) {
    let (reader, writer) = io::pipe().unwrap();
    let exit = root
        .start_report(command, writer)
        .unwrap()
        .wait(START)
        .expect("maintenance exit deadline");
    let mut stdout = Vec::new();
    reader.take(4097).read_to_end(&mut stdout).unwrap();
    assert!(stdout.is_empty(), "{exit:?}");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stderr.contains(reason), "{exit:?}");
}

fn layout(dir: &Path) -> [Vec<u8>; 2] {
    ["placement.v1", "members.v1"].map(|name| fs::read(dir.join(name)).unwrap())
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("actions").unwrap();
    let scratch = root.store("scratch").unwrap().canonicalize().unwrap();
    let dirs = ["one", "two", "three"].map(|name| root.store(name).unwrap());
    let [first, second, third] = dirs.each_ref().map(|dir| owner(&root, dir, 0));
    let ports = [&first, &second, &third].map(|service| service.ready.address.port());
    let original_pin = Peer::owner(&third).await.pin().clone();
    let retained = Blob::new(b"real acknowledged obligation before ledger pressure");
    let refused = Blob::new(b"two owner copies cannot bypass a full ledger");
    let command = |port, acks| {
        let mut command = root.router(&actions, port, &[ports]);
        command
            .env("FORGE_CLUSTER_SPOOL_DIR", &scratch)
            .env("FORGE_MIRROR_ACKS", acks);
        if port != 0 {
            command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        }
        command
    };

    let router = root.start(command(0, "2"), START).unwrap();
    let port = router.ready.address.port();
    let committed_layout = layout(&actions);
    stop(third);
    let routed = Peer::connect(&router).await;
    routed.put_batch(&[&retained]).await;
    routed.committed(&[&retained]).await;
    drop(routed);
    stop(router);
    {
        let mut store = open_ledger(&actions);
        assert_eq!(
            store.pending_repairs(None).unwrap(),
            [(retained.key, retained.size as u64)]
        );
        // Occupancy-only tickets: the real wire acknowledgement above is
        // distinct from the synthetic rows used to reach capacity cheaply.
        for start in (0..CAPACITY - 1).step_by(4096) {
            let batch: Vec<_> = (start..(start + 4096).min(CAPACITY - 1))
                .map(filler)
                .collect();
            store.queue_repairs(&batch).unwrap();
        }
    }
    verify_stopped(&actions, &retained, &refused);

    let router = root.start(command(port, "2"), START).unwrap();
    let routed = Peer::connect(&router).await;
    ledger::wait_for(&root, &actions, u64::from(CAPACITY), &[], total(&retained)).await;
    routed.committed(&[&retained]).await;
    routed.put_batch(&[&retained]).await;
    assert_eq!(
        routed
            .write(&refused)
            .await
            .expect_err("full ledger acknowledged new degraded upload")
            .code(),
        Code::ResourceExhausted,
    );
    assert_eq!(
        routed.query(&refused).await.unwrap_err().code(),
        Code::NotFound
    );
    for source in [&first, &second] {
        let direct = Peer::owner(source).await;
        direct.read(&[&retained, &refused], true).await;
        direct.committed(&[&retained, &refused]).await;
    }
    ledger::wait_for(&root, &actions, u64::from(CAPACITY), &[], total(&retained)).await;
    drop(routed);
    stop(router);

    // The original owner is genuinely available during the strict-policy
    // attempt, so missing connectivity cannot explain the refusal.
    let third = owner(&root, &dirs[2], ports[2]);
    let direct = Peer::owner(&third).await;
    assert_eq!(direct.pin(), &original_pin);
    direct.read(&[&retained, &refused], false).await;
    drop(direct);

    let mut legacy = root.router(&actions, port, &[ports]);
    legacy.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    refuse_cli(&root, legacy, "invalid placement revision or checksum");
    refuse_cli(
        &root,
        command(port, "3"),
        "large cluster cannot admit pending repairs",
    );
    for (args, reason) in [
        (
            vec!["repair-status", actions.to_str().unwrap()],
            "cannot contact the live action authority",
        ),
        (
            vec!["maintenance", "trim", actions.to_str().unwrap()],
            "use cluster mode for an action directory",
        ),
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command.env_clear().args(args);
        refuse_cli(&root, command, reason);
    }
    assert_eq!(layout(&actions), committed_layout);
    verify_stopped(&actions, &retained, &refused);

    // Reopen under the correct policy with the original outage still in
    // effect. Neither status checks nor the refused startup may add a ticket.
    stop(third);
    let router = root.start(command(port, "2"), START).unwrap();
    let routed = Peer::connect(&router).await;
    ledger::wait_for(&root, &actions, u64::from(CAPACITY), &[], total(&retained)).await;
    routed.committed(&[&retained]).await;
    assert_eq!(
        routed.query(&refused).await.unwrap_err().code(),
        Code::NotFound
    );
    drop(routed);
    stop(router);
    stop(first);
    stop(second);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_large_ledger_preserves_acknowledged_work_across_refused_restart() {
    timeout(Duration::from_secs(150), exercise())
        .await
        .expect("large ledger capacity fixture deadline");
}

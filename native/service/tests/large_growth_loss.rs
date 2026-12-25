//! A failed append must leave the large two-ack authority on its original
//! pins. Old and new repair obligations follow their own committed maps.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "live_growth/gate.rs"]
mod gate;
#[path = "large_growth_loss/observations.rs"]
mod observations;
#[allow(dead_code)]
#[path = "../examples/prefill-load/oracle.rs"]
mod oracle;
#[allow(dead_code)]
mod support;
#[allow(dead_code)]
#[path = "large_ack_fences/wire_io.rs"]
mod wire_io;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use forge_service::store::Store;
use observations::{ack, grow, ledger, refused, verify};
use sha2::{Digest as _, Sha256};
use std::{fs, os::unix::process::ExitStatusExt, path::Path, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use wire_io::{Artifact, connect, pin};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(35);
const FIXTURE: Duration = Duration::from_secs(240);
const WEIGHT: u16 = 2;
const LARGE: usize = (16 << 20) + 37;

fn owner(root: &TestRoot, path: &Path, port: u16, existing: bool) -> Service {
    let mut command = root.owner(path, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", (96 << 20).to_string());
    if existing {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    let child = root
        .start(command, START)
        .expect("start dedicated large owner");
    if port != 0 {
        assert_eq!(child.ready.address.port(), port);
    }
    child
}

fn stop(mut child: Service) {
    let exit = child.terminate(START).expect("reap fixture service");
    assert!(exit.status.success(), "{exit:?}");
}

fn lose(mut child: Service) {
    let exit = child
        .crash(Duration::from_secs(2))
        .expect("kill and reap owned fixture service");
    assert_eq!(
        exit.status.signal(),
        Some(rustix::process::Signal::KILL.as_raw()),
        "{exit:?}"
    );
}

fn artifact(placement: &oracle::Placement, group: usize, first_tag: u64, size: usize) -> Artifact {
    (first_tag..first_tag + 16)
        .map(|tag| Artifact::new(tag, size))
        .find(|item| placement.route(&item.key) == group)
        .expect("bounded deterministic corpus has a key on the required side of cutover")
}

fn membership(path: &Path) -> Vec<u8> {
    fs::read(path.join("members.v1")).unwrap()
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("authority").unwrap();
    let spool = root.store("spool").unwrap().canonicalize().unwrap();
    let source_paths = ["source-0", "source-1", "source-2"].map(|name| root.store(name).unwrap());
    let target_paths = ["target-0", "target-1", "target-2"].map(|name| root.store(name).unwrap());
    let [left, right, old_third] = source_paths
        .each_ref()
        .map(|path| owner(&root, path, 0, false));
    let [target_first, target_second, lost] = target_paths
        .each_ref()
        .map(|path| owner(&root, path, 0, false));
    let lost_addr = lost.ready.address;
    let lost_pin = pin(connect(&lost).await).await;
    let old_addr = old_third.ready.address;
    let old_pin = pin(connect(&old_third).await).await;
    let next_first_port = target_first.ready.address.port();
    let new_pin = pin(connect(&target_first).await).await;

    let relay = gate::Gate::start(lost_addr).await;
    let initial_ports = [&left, &right, &old_third].map(|owner| owner.ready.address.port());
    let proposed = [
        next_first_port,
        target_second.ready.address.port(),
        relay.port,
    ];
    let mut command = root.router(&actions, 0, &[initial_ports]);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_CLUSTER_SPOOL_DIR", &spool);
    let router = root
        .start(command, START)
        .expect("live large two-ack authority");
    let client = connect(&router).await;
    let before = membership(&actions);
    let base = fs::read(actions.join("placement.v1")).unwrap();
    let expanded = oracle::Placement::initial(1)
        .unwrap()
        .append(WEIGHT)
        .unwrap();
    let moving = artifact(&expanded, 1, 1, LARGE);
    let staying = artifact(&expanded, 0, 20, 4093);
    let old_debt = artifact(&expanded, 1, 40, LARGE);
    let new_debt = artifact(&expanded, 1, 60, LARGE);
    ack(&moving, client.clone()).await;
    ledger(&root, &actions, 1, None, None).await;

    let (arrived, release) = relay.arm();
    let mut failed = grow(&root, &actions, proposed, WEIGHT);
    tokio::select! {
        result = &mut failed => panic!("append returned before reaching the last destination: {result:?}"),
        event = timeout(RPC, arrived) => {
            assert_eq!(event.expect("real copy dispatch deadline").expect("armed copy"), gate::WriteKind::Stream);
        }
    }
    timeout(Duration::from_secs(2), async {
        // The scanner already committed the first two physical copies.
        for target in [&target_first, &target_second] {
            let direct = connect(target).await;
            let identity = pin(direct.clone()).await;
            assert_eq!(
                moving.query(direct, Some(&identity)).await.unwrap(),
                (true, moving.size() as i64)
            );
        }
        // An acknowledged write while copying must remain on the old map
        // when the target is lost. It is deliberately stationary.
        ack(&staying, client.clone()).await;
    })
    .await
    .expect("copy witness and stationary ACK while the target is held");
    assert_eq!(membership(&actions), before);
    lose(lost);
    release
        .send(())
        .expect("forward the held replay to the stopped target");

    refused(failed.await.unwrap(), |stderr| {
        stderr.contains("target owner offline")
    });
    assert_eq!(membership(&actions), before);
    assert_eq!(fs::read(actions.join("placement.v1")).unwrap(), base);
    assert!(!actions.join("members.serving.pending").exists());
    ledger(&root, &actions, 1, None, None).await;
    for blob in [&moving, &staying] {
        verify(blob, client.clone(), None).await;
    }
    for source in [&left, &right, &old_third] {
        let direct = connect(source).await;
        let identity = pin(direct.clone()).await;
        verify(&moving, direct.clone(), Some(&identity)).await;
        verify(&staying, direct, Some(&identity)).await;
    }

    let restored = owner(&root, &target_paths[2], lost_addr.port(), true);
    let direct = connect(&restored).await;
    assert_eq!(pin(direct.clone()).await, lost_pin);
    moving.absent(direct, Some(&lost_pin)).await;

    // A new, genuinely degraded admission after abort creates old-route
    // debt. A retry must not consume that debt using the candidate map.
    stop(old_third);
    ack(&old_debt, client.clone()).await;
    ledger(&root, &actions, 1, Some((0, old_debt.size())), None).await;
    assert_eq!(
        old_debt.query(client.clone(), None).await.unwrap(),
        (true, old_debt.size() as i64)
    );
    refused(
        grow(&root, &actions, proposed, WEIGHT).await.unwrap(),
        |stderr| {
            let stderr = stderr.to_ascii_lowercase();
            stderr.contains("repair")
                && (stderr.contains("debt")
                    || stderr.contains("pending")
                    || stderr.contains("empty")
                    || stderr.contains("drain"))
        },
    );
    assert_eq!(membership(&actions), before);
    assert!(!actions.join("members.serving.pending").exists());
    ledger(&root, &actions, 1, Some((0, old_debt.size())), None).await;
    for target in [&target_first, &target_second, &restored] {
        let direct = connect(target).await;
        let identity = pin(direct.clone()).await;
        old_debt.absent(direct, Some(&identity)).await;
    }

    let old_third = owner(&root, &source_paths[2], old_addr.port(), true);
    ledger(&root, &actions, 1, None, Some((0, old_debt.size()))).await;
    assert_eq!(pin(connect(&old_third).await).await, old_pin);
    for source in [&left, &right, &old_third] {
        let direct = connect(source).await;
        let identity = pin(direct.clone()).await;
        verify(&old_debt, direct, Some(&identity)).await;
    }

    // The same running authority now retries the same predecessor and
    // ordered candidate triple. No process restart can reset its state.
    let (exit, output) = grow(&root, &actions, proposed, WEIGHT).await.unwrap();
    assert!(exit.status.success(), "{exit:?} {output}");
    assert_eq!(output.split_ascii_whitespace().next(), Some("generation=2"));
    let committed = membership(&actions);
    assert_ne!(committed, before);
    assert_eq!(fs::read(actions.join("placement.v1")).unwrap(), base);
    ledger(&root, &actions, 2, None, None).await;
    for target in [&target_first, &target_second, &restored] {
        let direct = connect(target).await;
        let identity = pin(direct.clone()).await;
        verify(&moving, direct.clone(), Some(&identity)).await;
        verify(&old_debt, direct.clone(), Some(&identity)).await;
        staying.absent(direct, Some(&identity)).await;
    }

    // Use a directly bound port for this disconnect so the real owner
    // transport classification, rather than a proxy error, enables two ACKs.
    stop(target_first);
    ack(&new_debt, client.clone()).await;
    ledger(&root, &actions, 2, Some((1, new_debt.size())), None).await;
    assert_eq!(
        new_debt.query(client.clone(), None).await.unwrap(),
        (true, new_debt.size() as i64)
    );
    refused(
        grow(&root, &actions, proposed, WEIGHT).await.unwrap(),
        |stderr| stderr.contains("expected generation differs from serving generation"),
    );
    assert_eq!(membership(&actions), committed);
    ledger(&root, &actions, 2, Some((1, new_debt.size())), None).await;
    for source in [&left, &right, &old_third] {
        let direct = connect(source).await;
        let identity = pin(direct.clone()).await;
        new_debt.absent(direct, Some(&identity)).await;
    }

    let target_first = owner(&root, &target_paths[0], next_first_port, true);
    assert_eq!(pin(connect(&target_first).await).await, new_pin);
    ledger(&root, &actions, 2, None, Some((1, new_debt.size()))).await;
    for target in [&target_first, &target_second, &restored] {
        let direct = connect(target).await;
        let identity = pin(direct.clone()).await;
        verify(&new_debt, direct, Some(&identity)).await;
    }
    for acknowledged in [&moving, &staying, &old_debt, &new_debt] {
        verify(acknowledged, client.clone(), None).await;
    }
    drop(client);
    stop(router);
    assert_eq!(membership(&actions), committed);
    assert!(!actions.join("members.serving.pending").exists());
    let db = Store::open_existing(&actions, 16 << 20, 1024, 4096).unwrap();
    assert!(db.pending_repairs(None).unwrap().is_empty());
    assert_eq!(
        db.placement_receipt().unwrap(),
        Some((2, Sha256::digest(&committed).into()))
    );
    assert!(fs::read_dir(&spool).unwrap().next().is_none());
    [
        left,
        right,
        old_third,
        target_first,
        target_second,
        restored,
    ]
    .into_iter()
    .for_each(stop);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual Linux loopback drill with six dedicated large volumes"]
async fn large_two_ack_aborted_append_keeps_old_debt_and_retries_on_the_same_authority() {
    timeout(FIXTURE, exercise())
        .await
        .expect("large growth loss fixture deadline");
}

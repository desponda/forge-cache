//! Restore the last committed owner after an interrupted same-port copy.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "replace_live/fixture.rs"]
mod fixture;
#[path = "replace_recovery/gate.rs"]
mod gate;
#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use fixture::{Inspect, Operation, authority, hash, open, owner, reserve, stop};
use forge_service::store::{ReplacementIntent, ReplacementPhase, ReplacementPlan};
use std::{fs, io, os::unix::process::ExitStatusExt, path::Path, process::Command, time::Duration};
use support::{Service, TestRoot};
use tokio::time::{MissedTickBehavior, interval, timeout};
use tonic::Code;
use wire_client::{Blob, Client, action_result, digest};

const RPC: Duration = Duration::from_secs(8);
const RETIRED: usize = 1;
const START: Duration = Duration::from_secs(10);
const FIXTURE: Duration = Duration::from_secs(150);

fn provision(root: &TestRoot, path: &Path) -> [u8; 32] {
    stop(owner(root, path, 0, false));
    open(path).member_id().unwrap().unwrap()
}

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear();
    command
}

fn refuse(operation: Operation<'_>, phase: &str) {
    let output = operation.run(phase);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert!(!output.stderr.is_empty(), "{output:?}");
}

fn intent(change: Operation<'_>, from: &Inspect, to: &Inspect) -> ReplacementIntent {
    ReplacementIntent {
        id: change.attempt,
        plan: ReplacementPlan {
            current: from.receipt(),
            next: to.receipt(),
            group: 0,
            slot: RETIRED as u8,
            port: change.port,
            members: from.pins,
            candidate: change.candidate,
        },
    }
}

async fn verify_retirement(actions: &Path, generation: u64, owed: &Blob) {
    let mut polls = interval(Duration::from_millis(1100));
    polls.set_missed_tick_behavior(MissedTickBehavior::Skip);
    timeout(Duration::from_secs(20), async {
        loop {
            polls.tick().await;
            let mut probe = command();
            probe.arg("repair-status").arg(actions);
            let outcome = tokio::task::spawn_blocking(move || {
                process::output(&mut probe, Duration::from_secs(4), 4096)
            })
            .await
            .unwrap()
            .unwrap();
            if !outcome.status.success() {
                assert_eq!(outcome.status.code(), Some(1), "{outcome:?}");
                assert!(outcome.stdout.is_empty(), "{outcome:?}");
                let error = String::from_utf8_lossy(&outcome.stderr);
                assert!(
                    error.contains("repair status busy") || error.contains("action store busy"),
                    "{outcome:?}"
                );
                continue;
            }
            assert!(outcome.stderr.is_empty(), "{outcome:?}");
            let report: serde_json::Value = serde_json::from_slice(&outcome.stdout).unwrap();
            assert_eq!(report["version"], 1);
            assert_eq!(report["generation"], generation.to_string());
            match report["entries"].as_u64() {
                Some(0) => {
                    assert_eq!(report["logical_bytes"], 0);
                    return;
                }
                Some(1) => assert_eq!(report["logical_bytes"], owed.data.len()),
                _ => panic!("unexpected obligations: {report}"),
            }
        }
    })
    .await
    .expect("the restored generation did not retire its exact repair ticket");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("actions").unwrap();
    let paths = ["left", "original", "right"].map(|name| root.store(name).unwrap());
    let candidates = ["first", "abandoned", "last"].map(|name| root.store(name).unwrap());
    let [first_pin, abandoned_pin, last_pin] =
        candidates.each_ref().map(|path| provision(&root, path));
    let [left, original, right] = paths.each_ref().map(|path| owner(&root, path, 0, false));
    let ports = [&left, &original, &right].map(|node| node.ready.address.port());
    let port = ports[RETIRED];
    let router = authority(&root, &actions, 0, ports, false);
    let router_port = router.ready.address.port();
    let mut blobs = [
        Blob::new(b"first record"),
        Blob::new(b"second record"),
        Blob::new(b"third record"),
    ];
    blobs.sort_unstable_by_key(|blob| hash(&blob.data));
    let [seed, second, owed] = &blobs;
    let seeds = [seed, second];
    let ledger = [seed, second, owed];
    Client::new(&router).put(&seeds).await;
    let initial = Inspect::load(&actions);
    assert_eq!(initial.generation, 1);

    let op = |generation, attempt, candidate| Operation {
        generation,
        attempt,
        candidate,
        port,
        path: &actions,
    };
    let first = op(initial.generation, 1, first_pin);
    stop(router);
    let router = authority(&root, &actions, router_port, ports, true);
    stop(original);
    let vacant = reserve(port);
    first.succeed("begin");
    drop(vacant);
    let first_owner = owner(&root, &candidates[0], port, true);
    first.succeed("resume");
    let predecessor = Inspect::load(&actions);
    predecessor.assert_successor(&initial, first_pin);
    Client::new(&first_owner).read(&seeds, &[Code::Ok; 2]).await;
    stop(router);
    let first_intent = intent(first, &initial, &predecessor);
    fixture::assert_committed(&actions, &predecessor, first_intent);
    let canonical = fs::read(actions.join("members.v1")).unwrap();

    let router = authority(&root, &actions, router_port, ports, true);
    stop(first_owner);
    let vacant = reserve(port);
    let abandoned = op(predecessor.generation, 2, abandoned_pin);
    abandoned.succeed("begin");
    let masked = fs::read(actions.join("members.v1")).unwrap();
    assert!(masked.starts_with(b"forge-members-replacement-v1\0"));
    let client = Client::new(&router);
    assert_eq!(client.upload(owed).await.unwrap(), owed.data.len() as i64);
    client.complete(owed).await;
    let action_key = digest(b"output on the restored generation");
    let action = action_result(&[owed], None);
    assert_eq!(client.update(&action_key, &action).await.unwrap(), action);

    let backing = owner(&root, &candidates[1], 0, true);
    vacant.set_reuseaddr(true).unwrap();
    let mut gate = gate::hold_second_write(vacant.listen(16).unwrap(), backing.ready.address);
    let mut resume = command();
    resume
        .arg("replace-live")
        .arg(&actions)
        .arg("resume")
        .args([
            abandoned.generation.to_string(),
            abandoned.attempt.to_string(),
            port.to_string(),
            format!(
                "{:x}",
                sha2::digest::Output::<sha2::Sha256>::from(abandoned_pin)
            ),
        ]);
    let (_read, write) = io::pipe().unwrap();
    let mut report = root.start_report(resume, write).unwrap();
    let held = timeout(START, &mut gate.arrived).await.unwrap().unwrap();
    assert!(report.try_wait().unwrap().is_none());
    Client::new(&backing)
        .read(&ledger, &[Code::Ok, Code::NotFound, Code::NotFound])
        .await;
    // Close the real CLI connection while the second copy is held. Abort
    // must drain the retained candidate transport before acknowledgement.
    drop(report);
    abandoned.succeed("abort");
    drop(held);
    refuse(abandoned, "restore");
    assert_eq!(fs::read(actions.join("members.v1")).unwrap(), masked);
    assert_eq!(client.action(&action_key).await.unwrap(), action);
    drop(client);
    let mut router = router;
    assert_eq!(
        router
            .crash(Duration::from_secs(5))
            .unwrap()
            .status
            .signal(),
        Some(9)
    );
    gate.close().await;
    Client::new(&backing)
        .read(&ledger, &[Code::Ok, Code::NotFound, Code::NotFound])
        .await;
    stop(backing);
    let abandoned_bytes = fs::read(candidates[1].join("payload.v1.seg")).unwrap();
    let abandoned_intent = {
        let store = open(&actions);
        assert_eq!(
            store.placement_receipt().unwrap(),
            Some(predecessor.receipt())
        );
        let state = store.replacement_state().unwrap();
        let active = state.active.unwrap();
        abandoned.check_plan(active.intent.plan, &predecessor);
        assert_eq!(active.intent.id, abandoned.attempt);
        assert_eq!(active.phase, ReplacementPhase::Abandoned);
        assert_eq!(state.last.unwrap().intent, first_intent);
        assert_eq!(
            store.pending_repairs(None).unwrap(),
            [(hash(&owed.data), owed.data.len() as u64)]
        );
        active.intent
    };

    let stale = owner(&root, &paths[RETIRED], port, true);
    let router = authority(&root, &actions, router_port, ports, true);
    refuse(abandoned, "restore");
    assert_eq!(fs::read(actions.join("members.v1")).unwrap(), masked);
    let client = Client::new(&router);
    client.complete(owed).await;
    assert_eq!(client.action(&action_key).await.unwrap(), action);
    Client::new(&stale)
        .read(&ledger, &[Code::Ok, Code::Ok, Code::NotFound])
        .await;
    stop(stale);
    let restored = owner(&root, &candidates[0], port, true);
    let restored_client = Client::new(&restored);
    restored_client
        .read(&ledger, &[Code::Ok, Code::Ok, Code::NotFound])
        .await;
    abandoned.succeed("restore");
    assert_eq!(fs::read(actions.join("members.v1")).unwrap(), canonical);
    verify_retirement(&actions, predecessor.generation, owed).await;
    restored_client.read(&ledger, &[Code::Ok; 3]).await;
    assert_eq!(client.action(&action_key).await.unwrap(), action);
    stop(router);
    {
        let store = open(&actions);
        let state = store.replacement_state().unwrap();
        assert!(state.active.is_none());
        assert_eq!(state.last.unwrap().intent, abandoned_intent);
        assert_eq!(state.last.unwrap().phase, ReplacementPhase::Aborted);
        assert_eq!(
            store.placement_receipt().unwrap(),
            Some(predecessor.receipt())
        );
        assert!(store.pending_repairs(None).unwrap().is_empty());
    }

    let router = authority(&root, &actions, router_port, ports, true);
    stop(restored);
    let vacant = reserve(port);
    refuse(op(predecessor.generation, 3, abandoned_pin), "begin");
    assert_eq!(Inspect::load(&actions), predecessor);
    let last = op(predecessor.generation, 3, last_pin);
    last.succeed("begin");
    drop(vacant);
    let last_owner = owner(&root, &candidates[2], port, true);
    last.succeed("resume");
    let published = Inspect::load(&actions);
    published.assert_successor(&predecessor, last_pin);
    stop(router);
    let last_intent = intent(last, &predecessor, &published);
    fixture::assert_committed(&actions, &published, last_intent);

    [left, last_owner, right].into_iter().for_each(stop);
    let current_paths = [&paths[0], &candidates[2], &paths[2]];
    let current =
        std::array::from_fn::<_, 3, _>(|slot| owner(&root, current_paths[slot], ports[slot], true));
    let router = authority(&root, &actions, router_port, ports, true);
    refuse(abandoned, "restore");
    assert_eq!(Inspect::load(&actions), published);
    let cold = Client::new(&router);
    cold.read(&ledger, &[Code::Ok; 3]).await;
    assert_eq!(cold.action(&action_key).await.unwrap(), action);
    for peer in &current {
        Client::new(peer).read(&ledger, &[Code::Ok; 3]).await;
    }
    stop(router);
    current.into_iter().for_each(stop);
    fixture::assert_committed(&actions, &published, last_intent);
    assert!(open(&actions).pending_repairs(None).unwrap().is_empty());
    assert_eq!(
        fs::read(candidates[1].join("payload.v1.seg")).unwrap(),
        abandoned_bytes
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual Linux same-port replacement and restore drill"]
async fn restore_reenters_the_committed_predecessor_before_another_replacement() {
    timeout(FIXTURE, exercise())
        .await
        .expect("same-port restore fixture deadline");
}

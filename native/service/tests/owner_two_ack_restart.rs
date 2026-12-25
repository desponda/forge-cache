//! Two consecutive outages of the same owner with one live two-ack router.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod cli_process;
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

use forge_service::store::Store;
use serde_json::{Value, json};
use std::{os::unix::process::ExitStatusExt, path::Path, process::Command, time::Duration};
use support::{Service, TestRoot};
use tokio::time::{MissedTickBehavior, interval, timeout};
use tonic::Code;
use wire_client::{Blob, Client, action_result, digest};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(8);
const STATUS: Duration = Duration::from_secs(4);
const RECOVERY: Duration = Duration::from_secs(20);
const RESTARTING: usize = 2;

fn start_owner(root: &TestRoot, path: &Path, port: u16, strict: bool) -> Service {
    let mut command = root.owner(path, port);
    command.env("TOKIO_WORKER_THREADS", "2");
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START).expect("owner ready")
}

fn report(entries: usize, bytes: usize) -> Value {
    json!({
        "version": 1, "generation": "1", "capacity": 65536,
        "entries": entries, "logical_bytes": bytes,
        "groups": [{"group": 0, "entries": entries, "logical_bytes": bytes}]
    })
}

async fn sample(actions: &Path) -> Option<Value> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().arg("repair-status").arg(actions);
    let output =
        tokio::task::spawn_blocking(move || cli_process::output(&mut command, STATUS, 4096))
            .await
            .unwrap()
            .expect("bounded repair-status command");
    if output.status.success() {
        assert!(output.stderr.is_empty(), "{output:?}");
        return Some(serde_json::from_slice(&output.stdout).expect("repair-status JSON"));
    }
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(
        error.contains("repair status busy") || error.contains("action store busy"),
        "{error}"
    );
    None
}

// The CLI samples a database read transaction and permits one scan per
// second. Poll a verdict within a fixed budget and accept only busy as a
// retryable command error.
async fn debt(actions: &Path, expected: Value, intermediate: &[Value]) {
    let mut polls = interval(Duration::from_millis(1100));
    polls.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut last: Option<Value> = None;
    timeout(RECOVERY, async {
        loop {
            polls.tick().await;
            if let Some(observed) = sample(actions).await {
                assert!(
                    observed == expected || intermediate.contains(&observed),
                    "expected {expected}, observed {observed}"
                );
                if let Some(previous) = &last {
                    let entries = observed["entries"].as_u64().unwrap();
                    let previous_entries = previous["entries"].as_u64().unwrap();
                    assert!(
                        entries <= previous_entries,
                        "queue grew without a client write"
                    );
                    if entries == previous_entries {
                        assert_eq!(&observed, previous, "queue totals changed without a write");
                    }
                }
                if observed == expected {
                    return;
                }
                last = Some(observed);
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("repair status did not converge to {expected}, last receipt {last:?}")
    });
}

#[tokio::test]
async fn two_ack_keeps_mutations_live_during_repeated_owner_reopen() {
    timeout(Duration::from_secs(100), exercise())
        .await
        .expect("repeated owner outage fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let paths = ["owner-0", "owner-1", "owner-2"].map(|name| root.store(name).unwrap());
    let mut owners = paths
        .each_ref()
        .map(|path| start_owner(&root, path, 0, false));
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let actions = root.store("actions").unwrap();
    let mut command = root.router(&actions, 0, &[ports]);
    command
        .env("FORGE_MIRROR_ACKS", "2")
        .env("TOKIO_WORKER_THREADS", "2");
    let mut router = root.start(command, START).expect("two-ack router ready");
    let client = Client::new(&router);
    let seed = Blob::new(b"known output before any outage");
    let mut acknowledged = vec![&seed];
    client.put(&acknowledged).await;
    let key = digest(b"two-ack action key reused in both outages");
    let original = action_result(&[&seed], None);
    assert_eq!(client.update(&key, &original).await.unwrap(), original);
    debt(&actions, report(0, 0), &[]).await;

    let rounds = [
        (
            Blob::new(b"first unary object"),
            Blob::new(b"first stream payload with distinct size"),
        ),
        (
            Blob::new(b"second unary payload"),
            Blob::new(b"another distinct streamed object"),
        ),
    ];
    let all_ok = [Code::Ok; 5];
    for (batch, stream) in &rounds {
        let exit = owners[RESTARTING]
            .crash(RPC)
            .expect("owner SIGKILL and reap");
        assert_eq!(
            exit.status.signal(),
            Some(rustix::process::Signal::KILL.as_raw())
        );
        let batch_items = [batch];
        let ((), wrote) = tokio::join!(client.put(&batch_items), client.upload(stream));
        assert_eq!(wrote.unwrap(), stream.data.len() as i64);
        client.put(&batch_items).await; // Immutable retry must not add a third obligation.
        client.complete(stream).await;
        acknowledged.extend([batch, stream]);
        let updated = action_result(&[batch], Some(stream));
        assert_eq!(client.update(&key, &updated).await.unwrap(), updated);
        assert_eq!(client.action(&key).await.unwrap(), updated);
        client
            .read(&acknowledged, &all_ok[..acknowledged.len()])
            .await;
        for owner in &owners[..RESTARTING] {
            Client::new(owner)
                .read(&acknowledged, &all_ok[..acknowledged.len()])
                .await;
        }

        let pending = report(2, batch.data.len() + stream.data.len());
        debt(&actions, pending.clone(), &[]).await;

        owners[RESTARTING] = start_owner(&root, &paths[RESTARTING], ports[RESTARTING], true);
        assert_eq!(owners[RESTARTING].ready.address.port(), ports[RESTARTING]);
        // No client replay after owner readiness. Only the automatic repair
        // worker can populate the returned store and retire these obligations.
        debt(
            &actions,
            report(0, 0),
            &[
                pending,
                report(1, batch.data.len()),
                report(1, stream.data.len()),
            ],
        )
        .await;
        Client::new(&owners[RESTARTING])
            .read(&acknowledged, &all_ok[..acknowledged.len()])
            .await;
        assert_eq!(client.action(&key).await.unwrap(), updated);
    }

    let exit = tokio::task::spawn_blocking(move || router.terminate(RPC))
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status.success(), "{exit:?}");
    let store = Store::open(&actions, 16 << 20, 1024, 4096).expect("reopen stopped action store");
    assert!(store.pending_repairs(None).unwrap().is_empty());
}

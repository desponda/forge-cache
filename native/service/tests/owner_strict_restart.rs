//! One live strict router retains client continuity through repeated owner loss.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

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

use std::{os::unix::process::ExitStatusExt, path::Path, time::Duration};
use support::{Service, TestRoot};
use tokio::time::{Instant, MissedTickBehavior, interval, timeout_at};
use tonic::{Code, Status};
use wire_client::{Blob, Client, action_result, digest};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(8);
const RECONNECT: Duration = Duration::from_secs(15);
const RESTARTING: usize = 2;

fn start_owner(root: &TestRoot, path: &Path, port: u16, strict: bool) -> Service {
    let mut command = root.owner(path, port);
    command.env("TOKIO_WORKER_THREADS", "2");
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START).expect("owner ready")
}

fn interrupted<T: std::fmt::Debug>(result: Result<T, Status>) {
    let error = result.expect_err("strict operation unexpectedly succeeded with one owner stopped");
    assert!(
        matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded),
        "{error}"
    );
}

async fn reachable_again(client: &Client, known: &Blob) -> usize {
    let until = Instant::now() + RECONNECT;
    let mut samples = interval(Duration::from_millis(100));
    samples.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut attempts = 0;
    timeout_at(until, async {
        loop {
            samples.tick().await;
            attempts += 1;
            match client.find(&[known]).await {
                Ok(missing) => {
                    assert!(missing.is_empty(), "{missing:?}");
                    break;
                }
                Err(error) => interrupted::<()>(Err(error)),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("strict presence did not recover in {attempts} probes"));
    attempts
}

#[tokio::test]
async fn strict_retry_reaches_reopened_owner_twice_without_restarting_router() {
    let root = TestRoot::new().unwrap();
    let paths = ["owner-0", "owner-1", "owner-2"].map(|name| root.store(name).unwrap());
    let mut owners = paths
        .each_ref()
        .map(|path| start_owner(&root, path, 0, false));
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let actions = root.store("actions").unwrap();
    let mut router_command = root.router(&actions, 0, &[ports]);
    router_command
        .env("FORGE_MIRROR_ACKS", "3")
        .env("TOKIO_WORKER_THREADS", "2");
    let router = root
        .start(router_command, START)
        .expect("strict router ready");
    let client = Client::new(&router);
    let stream = Blob::artifact();
    let old = Blob::new(b"original output before any owner restarts");
    let next = [
        Blob::new(b"replacement output for first attempt"),
        Blob::new(b"replacement output for second attempt"),
    ];
    let uploads = [
        Blob::new(b"first immutable upload retried after recovery"),
        Blob::new(b"second immutable upload retried after recovery"),
    ];
    let key = digest(b"unchanged action key across restarts");
    let mut acknowledged = vec![&old, &next[0], &next[1]];
    client.put(&acknowledged).await;
    assert_eq!(
        client.upload(&stream).await.unwrap(),
        stream.data.len() as i64
    );
    let mut visible = action_result(&[&old], Some(&stream));
    assert_eq!(client.update(&key, &visible).await.unwrap(), visible);

    let all_ok = [Code::Ok; 5];
    for round in 0..2 {
        let pending = &uploads[round];
        let proposed = action_result(&[&next[round]], Some(&stream));
        let before = Client::new(&owners[RESTARTING]);
        before.stream(&stream, 0, 0, Code::Ok).await;
        before
            .read(&acknowledged, &all_ok[..acknowledged.len()])
            .await;

        let exit = owners[RESTARTING]
            .crash(RPC)
            .expect("kill and reap owner before outage calls");
        assert_eq!(
            exit.status.signal(),
            Some(rustix::process::Signal::KILL.as_raw())
        );
        interrupted(client.find(&[&old]).await);
        let ((), (), get) = tokio::join!(
            client.read(&acknowledged, &all_ok[..acknowledged.len()]),
            client.stream(&stream, 0, 0, Code::Ok),
            client.action(&key),
        );
        assert_eq!(get.unwrap(), visible);

        // The action's dependencies already exist on all volumes. Strict
        // publication must still refuse with one pinned owner unavailable.
        interrupted(client.update(&key, &proposed).await);
        interrupted(client.upload(pending).await);
        assert_eq!(client.action(&key).await.unwrap(), visible);

        owners[RESTARTING] = start_owner(&root, &paths[RESTARTING], ports[RESTARTING], true);
        assert_eq!(owners[RESTARTING].ready.address.port(), ports[RESTARTING]);
        let returned = Client::new(&owners[RESTARTING]);
        returned.read(&[pending], &[Code::NotFound]).await;
        returned
            .read(&acknowledged, &all_ok[..acknowledged.len()])
            .await;

        // Poll only a read-only operation that needs all three owners. A
        // successful response witnesses actual reconnect, not just TCP bind.
        let probes = reachable_again(&client, &old).await;
        println!(
            "owner restart round {}: {probes} strict presence probes",
            round + 1
        );
        assert_eq!(client.action(&key).await.unwrap(), visible);
        assert_eq!(
            client.upload(pending).await.unwrap(),
            pending.data.len() as i64
        );
        acknowledged.push(pending);
        assert_eq!(client.update(&key, &proposed).await.unwrap(), proposed);
        visible = proposed;
        assert_eq!(client.action(&key).await.unwrap(), visible);
        for owner in &owners {
            Client::new(owner)
                .read(&acknowledged, &all_ok[..acknowledged.len()])
                .await;
        }
    }
}

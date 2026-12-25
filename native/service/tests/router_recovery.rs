#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
//! Two independent RAM frontends through an authority crash and strict reopen.

#[path = "router_recovery/boundary.rs"]
mod boundary;
#[path = "router_recovery/client.rs"]
mod client;
#[path = "router_recovery/combined.rs"]
mod combined;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use client::Client;
use forge_service::store::Store;
use prost::Message;
use sha2::{Digest as _, Sha256};
use std::{
    fmt::Debug, future::Future, os::unix::process::ExitStatusExt, path::Path, process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::{sleep, timeout};
use tonic::{Code, Status};
use wire::build::bazel::remote::execution::v2::{ActionResult, Digest};

const CONNECT: Duration = Duration::from_secs(3);
const CALL: Duration = Duration::from_secs(4);
const START: Duration = Duration::from_secs(8);
const RECONNECT: Duration = Duration::from_secs(10);
const OUTAGE: Duration = Duration::from_secs(3);
const BLOB_BYTES: usize = 4096;

struct Blob {
    label: &'static str,
    group: usize,
    data: Vec<u8>,
    digest: Digest,
}

impl Blob {
    fn new(label: &'static str, marker: u8, group: usize) -> Self {
        // Initial two-group placement is the low bit of the little-endian
        // digest prefix. Construct fixtures independently of service routing.
        for nonce in 0..256u16 {
            let mut data = vec![marker; BLOB_BYTES];
            data[..2].copy_from_slice(&nonce.to_le_bytes());
            let hash = Sha256::digest(&data);
            if usize::from(hash[0] & 1) == group {
                return Self {
                    label,
                    group,
                    digest: Digest {
                        hash: format!("{hash:x}"),
                        size_bytes: BLOB_BYTES as i64,
                    },
                    data,
                };
            }
        }
        panic!("could not build {label} for group {group}");
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes)
    }

    fn action(&self, exit_code: i32) -> ActionResult {
        ActionResult {
            stdout_digest: Some(self.digest.clone()),
            exit_code,
            ..Default::default()
        }
    }
}

fn key(name: &str) -> (Digest, [u8; 32]) {
    let hash = Sha256::digest(name.as_bytes());
    (
        Digest {
            hash: format!("{hash:x}"),
            size_bytes: name.len() as i64,
        },
        hash.into(),
    )
}

fn start(root: &TestRoot, command: Command) -> Service {
    root.start(command, START)
        .expect("fixture service readiness")
}

fn strict(command: &mut Command) -> &mut Command {
    command.env("FORGE_MIRROR_ACKS", "3")
}

fn frontend(root: &TestRoot, router_port: u16, budget: usize) -> Service {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("FORGE_FRONTEND_RAM_BYTES", budget.to_string())
        .arg("frontend")
        .arg(router_port.to_string())
        .arg("0");
    start(root, command)
}

async fn call<T>(name: &str, call: impl Future<Output = Result<T, Status>>) -> T {
    timeout(CALL, call)
        .await
        .unwrap_or_else(|_| panic!("{name} exceeded its deadline"))
        .unwrap_or_else(|error| panic!("{name} returned {error}"))
}

async fn unavailable<T: Debug>(name: &str, call: impl Future<Output = Result<T, Status>>) {
    // Keep the test-side timeout distinct from the service's reply.
    let result = timeout(OUTAGE, call)
        .await
        .unwrap_or_else(|_| panic!("{name} waited for the test deadline instead of refusing"));
    let error = result.expect_err(name);
    assert_eq!(error.code(), Code::Unavailable, "{name}: {error}");
}

async fn await_action(frontend: &Client, digest: &Digest, expected: &ActionResult) {
    timeout(RECONNECT, async {
        loop {
            match frontend.action(digest).await {
                Ok(actual) => {
                    assert_eq!(
                        &actual, expected,
                        "frontend returned stale or changed action"
                    );
                    break;
                }
                Err(error) if error.code() == Code::Unavailable => {
                    sleep(Duration::from_millis(40)).await
                }
                Err(error) => panic!("unexpected reconnect response: {error}"),
            }
        }
    })
    .await
    .expect("frontend did not reconnect upstream on its original client connection");
}

fn crash(service: &mut Service) {
    let exit = service.crash(CONNECT).expect("SIGKILL and reap service");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
}

fn stop(service: &mut Service) {
    let exit = service.terminate(CONNECT).expect("stop and reap service");
    assert!(exit.status.success(), "{exit:?}");
}

fn check_persisted_actions(path: &Path, expected: &[(&[u8; 32], &Digest, Option<&ActionResult>)]) {
    let store =
        Store::open_existing(path, 16 << 20, 1024, 4096).expect("reopen stopped action index");
    for &(key, digest, result) in expected {
        let stored = store
            .get_action(*key, digest.size_bytes as u64)
            .expect("read durable action");
        let action = stored
            .as_deref()
            .map(|bytes| ActionResult::decode(bytes).expect("decode exact stored action"));
        assert_eq!(action.as_ref(), result, "persisted action {}", digest.hash);
    }
    assert!(
        store.pending_repairs(None).unwrap().is_empty(),
        "strict writes left repair debt"
    );
}

async fn owners_agree(owners: &[(usize, Client)], present: &[&Blob], absent: &[&Blob]) {
    for (group, owner) in owners {
        let expected: Vec<_> = present
            .iter()
            .map(|&blob| (blob, blob.group == *group))
            .chain(absent.iter().map(|&blob| (blob, false)))
            .collect();
        owner.verify_batch(&expected).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ram_frontends_keep_local_hits_and_recover_authoritative_operations() {
    timeout(Duration::from_secs(70), exercise())
        .await
        .expect("router-recovery fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let action_dir = root.store("authority").unwrap();
    let mut owners: [[Service; 3]; 2] = std::array::from_fn(|group| {
        std::array::from_fn(|member| {
            let path = root.store(&format!("owner-{group}-{member}")).unwrap();
            start(&root, root.owner(&path, 0))
        })
    });
    let ports = owners
        .each_ref()
        .map(|triple| triple.each_ref().map(|owner| owner.ready.address.port()));
    let mut command = root.router(&action_dir, 0, &ports);
    strict(&mut command);
    let mut router = start(&root, command);
    let router_port = router.ready.address.port();
    let mut frontends = [
        frontend(&root, router_port, BLOB_BYTES),
        frontend(&root, router_port, BLOB_BYTES),
    ];
    let first = Client::connect_once(frontends[0].ready.address).await;
    let second = Client::connect_once(frontends[1].ready.address).await;
    let clients = [&first, &second];

    let mut direct = Vec::with_capacity(6);
    for (group, triple) in owners.iter().enumerate() {
        for owner in triple {
            direct.push((group, Client::connect(owner.ready.address).await));
        }
    }
    let hot = [
        Blob::new("first frontend resident", 1, 0),
        Blob::new("second frontend resident", 2, 1),
    ];
    let cold = Blob::new("acknowledged but never cached", 3, 1);
    let batch_write = Blob::new("outage batch write", 4, 0);
    let stream_write = Blob::new("outage stream write", 5, 1);
    let (action, action_key) = key("acknowledged original action");
    let (fresh_action, fresh_key) = key("fresh action attempted during outage");
    let original = hot[0].action(1);
    let replacement = hot[1].action(2);
    let new_result = cold.action(3);
    let present = [&hot[0], &hot[1], &cold];
    let failed = [&batch_write, &stream_write];

    call(
        "initial batch acknowledgement",
        first.put_batch(&[&hot[0], &cold]),
    )
    .await;
    call(
        "initial ByteStream acknowledgement",
        second.put_stream(&hot[1]),
    )
    .await;
    call("persist initial action", first.update(&action, &original)).await;
    for (index, client) in clients.into_iter().enumerate() {
        call(
            "warm process-local immutable data",
            client.stream(&hot[index], 0, 0),
        )
        .await;
        assert_eq!(
            call("original action through frontend", client.action(&action)).await,
            original
        );
    }
    owners_agree(&direct, &present, &failed).await;

    crash(&mut router);
    for (index, client) in clients.into_iter().enumerate() {
        call(
            "resident full hit while router is dead",
            client.stream(&hot[index], 0, 0),
        )
        .await;
        call(
            "resident range hit while router is dead",
            client.stream(&hot[index], 17, 113),
        )
        .await;
        unavailable(
            "other frontend's resident key",
            client.stream(&hot[1 - index], 0, 0),
        )
        .await;
        unavailable("cold ByteStream read", client.stream(&cold, 0, 0)).await;
        unavailable(
            "batch read of a resident ByteStream key",
            client.batch(&[(&hot[index], true)]),
        )
        .await;
        unavailable(
            "presence of a resident ByteStream key",
            client.missing(&hot[index]),
        )
        .await;
        unavailable(
            "mutable action lookup during outage",
            client.action(&action),
        )
        .await;
    }
    unavailable(
        "batch write during outage",
        first.put_batch(&[&batch_write]),
    )
    .await;
    unavailable(
        "ByteStream write during outage",
        second.put_stream(&stream_write),
    )
    .await;
    unavailable(
        "existing action overwrite during outage",
        first.update(&action, &replacement),
    )
    .await;
    unavailable(
        "fresh action write during outage",
        second.update(&fresh_action, &new_result),
    )
    .await;
    owners_agree(&direct, &present, &failed).await;
    // Let cluster-current perform the first action-index reopen after
    // SIGKILL. An offline read could recover the index ahead of the router.
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    strict(
        command
            .env_clear()
            .arg("cluster-current")
            .arg(&action_dir)
            .arg(router_port.to_string()),
    );
    let mut restarted = start(&root, command);
    assert_eq!(restarted.ready.address.port(), router_port);
    let authority = Client::connect(restarted.ready.address).await;
    assert_eq!(
        call(
            "original action through restarted router",
            authority.action(&action)
        )
        .await,
        original
    );
    let error = timeout(CALL, authority.action(&fresh_action))
        .await
        .expect("direct fresh action lookup deadline")
        .expect_err("failed action reached the restarted authority");
    assert_eq!(error.code(), Code::NotFound);
    for client in clients {
        // Retry only a read-only observation until the frontend's upstream
        // channel reconnects. The frontend's own client transport cannot.
        await_action(client, &action, &original).await;
        let error = timeout(CALL, client.action(&fresh_action))
            .await
            .expect("post-restart fresh action lookup deadline")
            .expect_err("failed action was published");
        assert_eq!(error.code(), Code::NotFound);
        client
            .verify_batch(&[(&cold, true), (&batch_write, false), (&stream_write, false)])
            .await;
        call(
            "cold ByteStream read after router restart",
            client.stream(&cold, 0, 0),
        )
        .await;
    }

    call(
        "post-restart batch acknowledgement",
        first.put_batch(&[&batch_write]),
    )
    .await;
    call(
        "post-restart ByteStream acknowledgement",
        second.put_stream(&stream_write),
    )
    .await;
    call(
        "post-restart action update",
        first.update(&action, &replacement),
    )
    .await;
    call(
        "post-restart fresh action",
        second.update(&fresh_action, &new_result),
    )
    .await;
    for client in [&first, &second, &authority] {
        assert_eq!(
            call("read replacement action", client.action(&action)).await,
            replacement
        );
        assert_eq!(
            call("read newly published action", client.action(&fresh_action)).await,
            new_result
        );
        client
            .verify_batch(&[(&batch_write, true), (&stream_write, true)])
            .await;
    }
    owners_agree(
        &direct,
        &[&hot[0], &hot[1], &cold, &batch_write, &stream_write],
        &[],
    )
    .await;

    drop((first, second, authority, direct));
    for service in &mut frontends {
        stop(service);
    }
    stop(&mut restarted);
    check_persisted_actions(
        &action_dir,
        &[
            (&action_key, &action, Some(&replacement)),
            (&fresh_key, &fresh_action, Some(&new_result)),
        ],
    );
    for owner in owners.iter_mut().flatten() {
        stop(owner);
    }
}

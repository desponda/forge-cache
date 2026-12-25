//! Verify that router RAM serves immutable bytes across public read protocols.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "router_recovery/client.rs"]
mod client;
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
use sha2::{Digest as _, Sha256};
use std::{fmt::Debug, future::Future, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{Code, Status};
use wire::build::bazel::remote::execution::v2::{ActionResult, Digest};

const START: Duration = Duration::from_secs(6);
const CONNECT: Duration = Duration::from_secs(3);
const CALL: Duration = Duration::from_secs(5);
const SIZE: usize = 4096;

struct Blob {
    label: &'static str,
    group: usize,
    data: Vec<u8>,
    digest: Digest,
}

impl Blob {
    fn new(label: &'static str, group: usize, marker: u8) -> Self {
        for nonce in 0..256u16 {
            let mut data = vec![marker; SIZE];
            data[..2].copy_from_slice(&nonce.to_le_bytes());
            let hash = Sha256::digest(&data);
            // Fresh equal-weight placement with two groups uses this bit.
            if usize::from(hash[0] & 1) == group {
                return Self {
                    label,
                    group,
                    data,
                    digest: Digest {
                        hash: format!("{hash:x}"),
                        size_bytes: SIZE as i64,
                    },
                };
            }
        }
        panic!("no fixture digest for {label}");
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes)
    }
}

async fn rpc<T>(call: impl Future<Output = Result<T, Status>>) -> Result<T, Status> {
    timeout(CALL, call).await.expect("router RAM RPC deadline")
}

async fn unavailable<T: Debug>(label: &str, call: impl Future<Output = Result<T, Status>>) {
    let err = rpc(call).await.expect_err(label);
    assert_eq!(err.code(), Code::Unavailable, "{label}: {err}");
}

async fn batch(client: &Client, expected: &[(&Blob, Code)]) {
    let requested: Vec<_> = expected
        .iter()
        .map(|&(blob, code)| (blob, code == Code::Ok))
        .collect();
    let replies = rpc(client.batch(&requested)).await.unwrap().responses;
    assert_eq!(replies.len(), expected.len());
    for (item, &(blob, code)) in replies.into_iter().zip(expected) {
        assert_eq!(item.digest.as_ref(), Some(&blob.digest), "{}", blob.label);
        assert_eq!(
            item.status
                .map_or(Code::Ok, |status| Code::from_i32(status.code)),
            code,
            "{}",
            blob.label
        );
        assert_eq!(item.compressor, 0);
        if code == Code::Ok {
            assert_eq!(item.data.as_ref(), blob.data.as_slice(), "{}", blob.label);
        } else {
            assert!(
                item.data.is_empty(),
                "error exposed bytes for {}",
                blob.label
            );
        }
    }
}

fn stop(service: &mut Service) {
    let exit = service.terminate(CONNECT).expect("reap stopped service");
    assert!(exit.status.success(), "{exit:?}");
}

fn router(root: &TestRoot, ports: &[[u16; 3]; 2], policy: &str) -> Service {
    let path = root.store(policy).unwrap();
    let mut command = root.router(&path, 0, ports);
    command
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_FRONTEND_RAM_BYTES", (8 * SIZE).to_string())
        .env("FORGE_FRONTEND_RAM_ADMISSION", policy);
    root.start(command, START)
        .expect("start RAM-enabled router")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_ram_shares_verified_public_reads_and_keeps_authoritative_checks_on_owners() {
    timeout(Duration::from_secs(65), exercise())
        .await
        .expect("router RAM topology deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let mut owners: [[Service; 3]; 2] = std::array::from_fn(|group| {
        std::array::from_fn(|member| {
            let path = root.store(&format!("owner-{group}-{member}")).unwrap();
            root.start(root.owner(&path, 0), START)
                .expect("start owner")
        })
    });
    let ports = owners
        .each_ref()
        .map(|group| group.each_ref().map(|owner| owner.ready.address.port()));
    let mut first = router(&root, &ports, "first-hit");
    let client = Client::connect_once(first.ready.address).await;
    let batch_hot = Blob::new("batch fill in group zero", 0, 10);
    let stream_hot = Blob::new("stream fill in group one", 1, 20);
    let partial = Blob::new("range-only read in group zero", 0, 30);
    let cold = Blob::new("cold healthy miss in group one", 1, 40);
    let absent = Blob::new("never published in group one", 1, 50);
    let action_output = Blob::new("action output in group zero", 0, 60);
    let seed = [&batch_hot, &stream_hot, &partial, &cold, &action_output];
    rpc(client.put_batch(&seed)).await.unwrap();
    for (group, triple) in owners.iter().enumerate() {
        let expected: Vec<_> = seed
            .iter()
            .map(|&blob| (blob, blob.group == group))
            .collect();
        for owner in triple {
            Client::connect(owner.ready.address)
                .await
                .verify_batch(&expected)
                .await;
        }
    }

    let action_key = b"router-ram-action";
    let action = Digest {
        hash: format!("{:x}", Sha256::digest(action_key)),
        size_bytes: action_key.len() as i64,
    };
    let action_result = ActionResult {
        stdout_digest: Some(action_output.digest.clone()),
        ..Default::default()
    };
    rpc(client.update(&action, &action_result)).await.unwrap();
    assert_eq!(rpc(client.action(&action)).await.unwrap(), action_result);
    assert!(rpc(client.missing(&batch_hot)).await.unwrap().is_empty());

    batch(
        &client,
        &[(&batch_hot, Code::Ok), (&action_output, Code::Ok)],
    )
    .await;
    rpc(client.stream(&stream_hot, 0, 0)).await.unwrap();
    rpc(client.stream(&partial, 17, 113)).await.unwrap();

    // The other router sees two verified public calls for one key, across
    // protocols, and only one for another key in the same owner group.
    let mut second = router(&root, &ports, "second-hit");
    let probation = Client::connect_once(second.ready.address).await;
    batch(&probation, &[(&batch_hot, Code::Ok), (&partial, Code::Ok)]).await;
    rpc(probation.stream(&batch_hot, 0, 0)).await.unwrap();

    for owner in &mut owners[0] {
        stop(owner);
    }
    rpc(client.stream(&batch_hot, 0, 0)).await.unwrap();
    rpc(client.stream(&batch_hot, 17, 113)).await.unwrap();
    rpc(client.stream(&action_output, 0, 0)).await.unwrap();
    unavailable(
        "range-only read must leave no resident",
        client.stream(&partial, 0, 0),
    )
    .await;
    batch(
        &client,
        &[
            (&cold, Code::Ok),
            (&partial, Code::Unavailable),
            (&batch_hot, Code::Ok),
            (&absent, Code::NotFound),
            (&batch_hot, Code::Ok),
        ],
    )
    .await;
    unavailable(
        "resident bytes cannot satisfy presence",
        client.missing(&batch_hot),
    )
    .await;
    unavailable(
        "resident bytes cannot satisfy action lookup",
        client.action(&action),
    )
    .await;
    unavailable(
        "resident bytes cannot authorize action publication",
        client.update(&action, &action_result),
    )
    .await;
    batch(
        &probation,
        &[(&batch_hot, Code::Ok), (&partial, Code::Unavailable)],
    )
    .await;

    for owner in &mut owners[1] {
        stop(owner);
    }
    batch(&client, &[(&stream_hot, Code::Ok), (&batch_hot, Code::Ok)]).await;
    unavailable(
        "stream-filled bytes cannot satisfy presence",
        client.missing(&stream_hot),
    )
    .await;
    stop(&mut second);
    stop(&mut first);
}

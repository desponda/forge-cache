#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

//! Two-ack online growth and repair on the newly published placement.

#[path = "live_quorum/edge.rs"]
mod edge;
#[allow(dead_code)]
#[path = "../examples/prefill-load/oracle.rs"]
mod oracle;
#[allow(dead_code)]
#[path = "../examples/growth-load/process.rs"]
mod process;
#[path = "live_quorum/rehandoff.rs"]
mod rehandoff;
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
use oracle::Placement;
use process::Process;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    fs, io,
    net::SocketAddrV4,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::{sleep, timeout};
use tonic::{
    Code,
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2::{
        BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest, batch_update_blobs_request,
        content_addressable_storage_client::ContentAddressableStorageClient,
    },
    google::bytestream::{WriteRequest, byte_stream_client::ByteStreamClient},
};

const START: Duration = Duration::from_secs(8);
const RPC: Duration = Duration::from_secs(12);
const STOP: Duration = Duration::from_secs(3);
const GROW: Duration = Duration::from_secs(25);
const REPAIR: Duration = Duration::from_secs(15);
const POLL: Duration = Duration::from_millis(250);
const WEIGHT: u16 = 2;
const BLOB_BYTES: usize = 4096;
const STRICT: &str = "FORGE_REQUIRE_EXISTING_STORE";

struct Blob {
    key: [u8; 32],
    digest: Digest,
    bytes: Vec<u8>,
}

fn corpus(model: &Placement) -> (Blob, Blob, Blob, Blob) {
    let mut moving = Vec::new();
    let mut staying = None;
    for nonce in 0..128_u32 {
        let mut bytes = vec![0x71; BLOB_BYTES];
        bytes[..4].copy_from_slice(&nonce.to_le_bytes());
        let hash = Sha256::digest(&bytes);
        let blob = Blob {
            key: hash.into(),
            digest: Digest {
                hash: format!("{hash:x}"),
                size_bytes: BLOB_BYTES as i64,
            },
            bytes,
        };
        match model.route(&blob.key) {
            0 if staying.is_none() => staying = Some(blob),
            1 if moving.len() < 3 => moving.push(blob),
            0 | 1 => {}
            _ => panic!("unexpected placement group"),
        }
        if staying.is_some() && moving.len() == 3 {
            break;
        }
    }
    let [seed, first, second]: [Blob; 3] = moving.try_into().ok().expect("three moving digests");
    (staying.expect("stationary digest"), seed, first, second)
}

fn channel(address: SocketAddrV4) -> Channel {
    Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(STOP)
        .timeout(RPC)
        .connect_lazy()
}

async fn batch(client: &Channel, blobs: &[&Blob]) {
    let reply = ContentAddressableStorageClient::new(client.clone())
        .batch_update_blobs(BatchUpdateBlobsRequest {
            requests: blobs
                .iter()
                .map(|blob| batch_update_blobs_request::Request {
                    digest: Some(blob.digest.clone()),
                    data: blob.bytes.clone(),
                    ..Default::default()
                })
                .collect(),
            digest_function: 1,
            ..Default::default()
        })
        .await
        .expect("two-ack batch write")
        .into_inner();
    assert_eq!(reply.responses.len(), blobs.len());
    for (item, blob) in reply.responses.iter().zip(blobs) {
        assert_eq!(item.digest.as_ref(), Some(&blob.digest));
        assert_eq!(item.status.as_ref().map_or(0, |s| s.code), 0, "{item:?}");
    }
}

async fn upload(client: &Channel, blob: &Blob) {
    let frame = WriteRequest {
        resource_name: format!(
            "uploads/live-quorum/blobs/{}/{}",
            blob.digest.hash, blob.digest.size_bytes
        ),
        finish_write: true,
        data: blob.bytes.clone(),
        ..Default::default()
    };
    let reply = ByteStreamClient::new(client.clone())
        .write(tokio_stream::iter([frame]))
        .await
        .expect("two-ack ByteStream write")
        .into_inner();
    assert_eq!(reply.committed_size, blob.digest.size_bytes);
}

async fn read(client: &Channel, blobs: &[(&Blob, bool)]) {
    let reply = ContentAddressableStorageClient::new(client.clone())
        .batch_read_blobs(BatchReadBlobsRequest {
            digests: blobs.iter().map(|(blob, _)| blob.digest.clone()).collect(),
            digest_function: 1,
            ..Default::default()
        })
        .await
        .expect("read exact fixture digests")
        .into_inner();
    assert_eq!(reply.responses.len(), blobs.len());
    for (item, (blob, present)) in reply.responses.iter().zip(blobs) {
        assert_eq!(item.digest.as_ref(), Some(&blob.digest));
        assert_eq!(item.compressor, 0);
        let code = item.status.as_ref().map_or(0, |s| s.code);
        if *present {
            assert_eq!(code, 0, "{item:?}");
            assert_eq!(item.data.as_ref(), blob.bytes);
        } else {
            assert_eq!(code, Code::NotFound as i32, "{item:?}");
            assert!(item.data.is_empty());
        }
    }
}

struct Group {
    paths: [PathBuf; 3],
    owners: [Service; 3],
}

impl Group {
    fn start(root: &TestRoot, group: usize) -> Self {
        let paths = std::array::from_fn(|i| root.store(&format!("group-{group}-{i}")).unwrap());
        let owners = paths
            .each_ref()
            .map(|path| start_owner(root, path, 0, false));
        Self { paths, owners }
    }

    fn ports(&self) -> [u16; 3] {
        self.owners
            .each_ref()
            .map(|owner| owner.ready.address.port())
    }

    fn lose_last(&mut self) {
        crash(&mut self.owners[2]);
    }

    fn restore_last(&mut self, root: &TestRoot) {
        let address = self.owners[2].ready.address;
        self.owners[2] = start_owner(root, &self.paths[2], address.port(), true);
        assert_eq!(self.owners[2].ready.address, address);
    }

    async fn verify(&self, live: usize, blobs: &[(&Blob, bool)]) {
        for owner in &self.owners[..live] {
            read(&channel(owner.ready.address), blobs).await;
        }
    }

    fn stop(mut self) {
        for owner in &mut self.owners {
            let exit = owner.terminate(STOP).expect("stop fixture owner");
            assert!(exit.status.success(), "{exit:?}");
        }
    }
}

fn start_owner(root: &TestRoot, path: &Path, port: u16, reopen: bool) -> Service {
    let mut command = root.owner(path, port);
    command.env("FORGE_PREFILL_SOURCE", "1");
    if reopen {
        command.env(STRICT, "1");
    }
    root.start(command, START)
        .expect("start inventory-capable standard owner")
}

fn start_authority(root: &TestRoot, path: &Path, port: u16, groups: &[[u16; 3]]) -> Service {
    let mut command = root.router(path, port, groups);
    command.env("FORGE_MIRROR_ACKS", "2");
    if port != 0 {
        command.env(STRICT, "1");
    }
    root.start(command, START).expect("start two-ack authority")
}

fn crash(service: &mut Service) {
    let exit = service.crash(STOP).expect("kill and reap fixture service");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
}

async fn cli(
    operation: &str,
    actions: &Path,
    args: &[String],
    bound: Duration,
) -> io::Result<String> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().arg(operation).arg(actions).args(args);
    let mut child = Process::start(&mut command, actions)?;
    timeout(bound, child.wait())
        .await
        .map_err(io::Error::other)?
}

async fn inspect(actions: &Path, generation: u64, groups: &[[u16; 3]], oracle: &Placement) {
    let report = cli("inspect-cluster", actions, &[], START).await.unwrap();
    let mut expected = format!("generation={generation}\n");
    for (group, (([a, b, c], weight), buckets)) in groups
        .iter()
        .zip(oracle.weights())
        .zip(oracle.bucket_counts())
        .enumerate()
    {
        expected.push_str(&format!(
            "group={group} ports={a},{b},{c} weight={weight} buckets={buckets}\n"
        ));
    }
    assert_eq!(report, expected);
}

async fn repair_entries(actions: &Path) -> u64 {
    loop {
        let output = match cli("repair-status", actions, &[], STOP).await {
            Ok(output) => output,
            Err(error)
                if error.to_string().contains("repair status busy")
                    || error
                        .to_string()
                        .contains("action store busy or unavailable") =>
            {
                sleep(POLL).await;
                continue;
            }
            Err(error) => panic!("read generation-fenced repair status: {error}"),
        };
        let report: Value = serde_json::from_str(&output).unwrap();
        assert_eq!(report["version"], 1, "{report}");
        assert_eq!(report["generation"], "2", "{report}");
        let entries = report["entries"].as_u64().expect("repair count");
        assert!(entries <= 1, "{report}");
        let bytes = entries * BLOB_BYTES as u64;
        assert_eq!(report["logical_bytes"], bytes, "{report}");
        assert_eq!(
            report["groups"],
            json!([
                { "group": 0, "entries": 0, "logical_bytes": 0 },
                { "group": 1, "entries": entries, "logical_bytes": bytes }
            ]),
            "repair debt belongs to the appended group"
        );
        return entries;
    }
}

async fn expect_owed(actions: &Path) {
    assert_eq!(
        timeout(REPAIR, repair_entries(actions))
            .await
            .expect("read queued debt"),
        1,
        "a two-copy acknowledgement must leave durable debt while the owner is down"
    );
}

async fn expect_drained(actions: &Path) {
    timeout(REPAIR, async {
        loop {
            if repair_entries(actions).await == 0 {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .expect("the current generation did not repair the newly added owner");
}

fn durable_debt(actions: &Path, owed: Option<&Blob>, members: &[u8]) {
    assert_eq!(fs::read(actions.join("members.v1")).unwrap(), members);
    let store = Store::open(actions, 16 << 20, 1024, 4096).expect("reopen stopped authority store");
    assert_eq!(
        store.placement_receipt().unwrap(),
        Some((2, Sha256::digest(members).into()))
    );
    let expected: Vec<_> = owed
        .into_iter()
        .map(|blob| (blob.key, blob.bytes.len() as u64))
        .collect();
    assert_eq!(store.pending_repairs(None).unwrap(), expected);
}

#[tokio::test]
async fn two_ack_live_growth_repairs_new_placement_before_and_after_authority_restart() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("two-ack live growth fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("actions").unwrap();
    let initial = Placement::initial(1).unwrap();
    let expanded = initial.append(WEIGHT).unwrap();
    let (stays, seed, before_restart, after_restart) = corpus(&expanded);
    let sources = Group::start(&root, 0);
    let mut targets = Group::start(&root, 1);
    let groups = [sources.ports(), targets.ports()];

    let mut authority = start_authority(&root, &actions, 0, &groups[..1]);
    let address = authority.ready.address;
    let routed = channel(address);
    batch(&routed, &[&stays, &seed]).await;
    inspect(&actions, 1, &groups[..1], &initial).await;
    let previous = fs::read(actions.join("members.v1")).unwrap();

    let [a, b, c] = groups[1];
    cli(
        "grow-live",
        &actions,
        &["1".to_owned(), WEIGHT.to_string(), format!("{a},{b},{c}")],
        GROW,
    )
    .await
    .expect("healthy append on the serving two-ack authority");

    targets.lose_last();
    inspect(&actions, 2, &groups, &expanded).await;
    let committed = fs::read(actions.join("members.v1")).unwrap();
    assert_ne!(committed, previous);
    // Keep the pre-growth channel and authority. Neither a restart nor any
    // manual repair may make this first new-placement repair pass.
    batch(&routed, &[&before_restart]).await;
    targets
        .verify(2, &[(&seed, true), (&before_restart, true)])
        .await;
    sources.verify(3, &[(&before_restart, false)]).await;
    expect_owed(&actions).await;

    targets.restore_last(&root);
    expect_drained(&actions).await;
    targets
        .verify(
            3,
            &[(&seed, true), (&before_restart, true), (&stays, false)],
        )
        .await;
    read(&routed, &[(&before_restart, true), (&stays, true)]).await;

    targets.lose_last();
    upload(&routed, &after_restart).await;
    targets.verify(2, &[(&after_restart, true)]).await;
    sources.verify(3, &[(&after_restart, false)]).await;
    expect_owed(&actions).await;
    crash(&mut authority);
    durable_debt(&actions, Some(&after_restart), &committed);

    authority = start_authority(&root, &actions, address.port(), &groups);
    assert_eq!(authority.ready.address, address);
    expect_owed(&actions).await;
    targets.restore_last(&root);
    expect_drained(&actions).await;
    targets
        .verify(
            3,
            &[
                (&seed, true),
                (&before_restart, true),
                (&after_restart, true),
                (&stays, false),
            ],
        )
        .await;
    sources
        .verify(
            3,
            &[
                (&stays, true),
                (&before_restart, false),
                (&after_restart, false),
            ],
        )
        .await;
    read(
        &channel(address),
        &[
            (&stays, true),
            (&seed, true),
            (&before_restart, true),
            (&after_restart, true),
        ],
    )
    .await;

    crash(&mut authority);
    durable_debt(&actions, None, &committed);
    sources.stop();
    targets.stop();
}

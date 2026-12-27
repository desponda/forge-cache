//! Wire coverage of the per-hit disposable handoff admission limits.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(dead_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use prost::Message;
use sha2::{Digest, Sha256};
use std::{path::Path, process::Command, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{Code, Request, transport::Endpoint};
use wire::{
    build::bazel::remote::execution::v2 as api,
    google::bytestream::{ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient},
};
use wire_client::{Blob, Client, action_result, digest};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(15);
const HANDOFF: &str = "FORGE_DISPOSABLE_HANDOFF";
const LIMIT: usize = 16 << 20;
const FRAME: usize = 64 << 10;
const VALUE: u8 = 0x9b;

fn cli(role: &str, dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(role)
        .arg(dir);
    command
}

fn run(command: &mut Command) {
    let output = process::output(command, START, 4096).expect("bounded setup command");
    assert!(output.status.success(), "{output:?}");
}

fn router(root: &TestRoot, dir: &Path, handoff: bool) -> Service {
    let mut command = cli("disposable-router", dir);
    command.arg("0").env("FORGE_DIRECTORY_OUTPUTS", "1");
    if handoff {
        command.env(HANDOFF, "1");
    }
    root.start(command, START).expect("ready disposable router")
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).unwrap();
    assert!(exit.status.success(), "{exit:?}");
}

fn assert_refused(command: &mut Command) {
    let output = process::output(command, START, 4096).expect("bounded setting refusal");
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(HANDOFF),
        "{output:?}"
    );
}

fn limit_digest() -> api::Digest {
    let frame = [VALUE; FRAME];
    let mut hash = Sha256::new();
    for _ in 0..LIMIT / FRAME {
        hash.update(frame.as_slice());
    }
    api::Digest {
        hash: format!("{:x}", hash.finalize()),
        size_bytes: LIMIT as i64,
    }
}

fn stream_client(node: &Service) -> ByteStreamClient<tonic::transport::Channel> {
    let channel = Endpoint::from_shared(format!("http://{}", node.ready.address))
        .unwrap()
        .connect_timeout(START)
        .connect_lazy();
    ByteStreamClient::new(channel)
}

async fn upload_limit(node: &Service, key: &api::Digest) {
    let name = format!(
        "uploads/handoff-limit/blobs/{}/{}",
        key.hash, key.size_bytes
    );
    // Produce one frame at a time. The client holds no complete payload.
    let frames = tokio_stream::iter((0..LIMIT).step_by(FRAME).map(move |offset| WriteRequest {
        resource_name: if offset == 0 {
            name.clone()
        } else {
            String::new()
        },
        write_offset: offset as i64,
        finish_write: offset + FRAME == LIMIT,
        data: vec![VALUE; FRAME],
    }));
    let mut request = Request::new(frames);
    request.set_timeout(RPC);
    let response = timeout(RPC, stream_client(node).write(request))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.into_inner().committed_size, LIMIT as i64);
}

async fn read_limit(node: &Service, key: &api::Digest, offset: usize, bytes: usize) {
    let mut request = Request::new(ReadRequest {
        resource_name: format!("blobs/{}/{}", key.hash, key.size_bytes),
        read_offset: offset as i64,
        read_limit: bytes as i64,
    });
    request.set_timeout(RPC);
    timeout(RPC, async {
        let mut response = stream_client(node)
            .read(request)
            .await
            .unwrap()
            .into_inner();
        let mut remaining = bytes;
        while let Some(frame) = response.message().await.unwrap() {
            assert!(!frame.data.is_empty());
            assert!(frame.data.iter().all(|&b| b == VALUE));
            remaining = remaining
                .checked_sub(frame.data.len())
                .expect("too many bytes");
        }
        assert_eq!(remaining, 0, "short read");
    })
    .await
    .expect("read and completion deadline");
}

fn add_tree(result: &mut api::ActionResult, tree: &Blob) {
    result.output_directories.push(api::OutputDirectory {
        path: "tree".into(),
        tree_digest: Some(digest(&tree.data)),
        ..Default::default()
    });
}

struct Case {
    label: &'static str,
    result: api::ActionResult,
    fits: bool,
}

impl Case {
    fn key(&self) -> api::Digest {
        digest(self.label.as_bytes())
    }

    async fn publish(&self, client: &Client) {
        assert_eq!(
            client
                .update(&self.key(), &self.result)
                .await
                .expect(self.label),
            self.result
        );
    }

    async fn read(&self, client: &Client, enabled: bool) {
        let lookup = client.action(&self.key()).await;
        if self.fits || !enabled {
            assert_eq!(lookup.expect(self.label), self.result);
        } else {
            let error = lookup.expect_err(self.label);
            assert_eq!(error.code(), Code::NotFound, "{}: {error}", self.label);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handoff_caps_apply_to_fresh_action_hits_and_count_unique_verified_bytes() {
    timeout(Duration::from_secs(100), exercise())
        .await
        .expect("handoff fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let owner_dir = root.store("owner").unwrap();
    let authority = root.store("authority").unwrap();
    run(&mut cli("prepare-member", &owner_dir));
    let mut command = root.owner(&owner_dir, 0);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1");
    let owner = root.start(command, START).expect("strict owner startup");
    run(cli("disposable-init", &authority).arg(owner.ready.address.port().to_string()));

    for invalid in ["", "true", "2"] {
        assert_refused(
            cli("disposable-router", &authority)
                .arg("0")
                .env(HANDOFF, invalid),
        );
    }
    assert_refused(cli("disposable-capacity", &authority).env(HANDOFF, "1"));

    let tiny: [_; 33] = std::array::from_fn(|i| Blob::new(&[i as u8]));
    let refs = tiny.each_ref();
    let mut repeated = action_result(&refs[..32], Some(&tiny[0]));
    let mut copy = repeated.output_files[0].clone();
    copy.path = "shared-copy.o".into();
    repeated.output_files.push(copy);
    repeated.stderr_digest = repeated.stdout_digest.clone();

    let tree = Blob::new(
        &api::Tree {
            root: Some(api::Directory {
                files: vec![api::FileNode {
                    name: "shared.bin".into(),
                    digest: Some(digest(&tiny[0].data)),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec(),
    );
    // The leaf is also a top-level dependency. Only the Tree descriptor
    // adds a distinct digest to each of these two closures.
    let mut tree_fits = action_result(&refs[..31], None);
    let mut tree_exceeds = action_result(&refs[..32], None);
    add_tree(&mut tree_fits, &tree);
    add_tree(&mut tree_exceeds, &tree);

    let full = limit_digest();
    let byte_limit = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "full.bin".into(),
            digest: Some(full.clone()),
            ..Default::default()
        }],
        stdout_digest: Some(full.clone()),
        ..Default::default()
    };
    let byte_over = api::ActionResult {
        stdout_digest: Some(digest(&tiny[1].data)),
        ..byte_limit.clone()
    };
    let cases = [
        Case {
            label: "32 distinct with file and log aliases",
            result: repeated,
            fits: true,
        },
        Case {
            label: "33 distinct tiny files",
            result: action_result(&refs, None),
            fits: false,
        },
        Case {
            label: "32 distinct with a Tree and shared leaf",
            result: tree_fits,
            fits: true,
        },
        Case {
            label: "33 distinct including Tree descriptor",
            result: tree_exceeds,
            fits: false,
        },
        Case {
            label: "16 MiB shared between file and stdout",
            result: byte_limit,
            fits: true,
        },
        Case {
            label: "16 MiB plus one byte across file and stdout",
            result: byte_over,
            fits: false,
        },
    ];

    let default = router(&root, &authority, false);
    let client = Client::new(&default);
    client.put(&refs).await;
    client.put(&[&tree]).await;
    upload_limit(&default, &full).await;
    for case in &cases {
        case.publish(&client).await;
        case.read(&client, false).await;
    }
    drop(client);
    stop(default);

    let enabled = router(&root, &authority, true);
    let client = Client::new(&enabled);
    // A cold opt-in router still accepts updates for oversized closures.
    // Their retrieval must miss even before any successful handoff.
    for case in cases.iter().filter(|case| !case.fits) {
        case.publish(&client).await;
        case.read(&client, true).await;
    }
    for case in &cases {
        // Retry the oversized lookups after warming the overlapping
        // in-budget closures. Reused digests still count towards the cap.
        case.read(&client, true).await;
    }
    client.read(&[&tiny[0], &tree], &[Code::Ok; 2]).await;
    read_limit(&enabled, &full, LIMIT - 17, 17).await;
    let direct = Client::new(&owner);
    direct.read(&refs, &[Code::Ok; 33]).await;
    direct.read(&[&tree], &[Code::Ok]).await;
    read_limit(&owner, &full, 0, LIMIT).await;
    drop(client);
    stop(enabled);

    // Refusal did not delete the durable action rows or owner contents.
    let default = router(&root, &authority, false);
    let client = Client::new(&default);
    for case in cases.iter().filter(|case| !case.fits) {
        case.read(&client, false).await;
    }
    drop(client);
    stop(default);
    stop(owner);
}

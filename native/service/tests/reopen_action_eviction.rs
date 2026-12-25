#![cfg(target_os = "linux")]
//! Verify offline action invalidation through the CLI and direct REAPI reads.

#[path = "../examples/forge-verify/process.rs"]
#[allow(dead_code)]
mod process;
#[path = "../examples/forge-verify/operator/rpc.rs"]
#[allow(dead_code)]
mod rpc;
#[allow(dead_code)]
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use prost::Message;
use rpc::{Blob, Client, digest};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::Path,
    process::{Command, Output},
    time::Duration,
};
use support::{Service, TestRoot};
use tonic::Code;
use wire::build::bazel::remote::execution::v2::{ActionResult, Digest, OutputFile};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const START: Duration = Duration::from_secs(10);
const EXIT: Duration = Duration::from_secs(3);
const CLI: Duration = Duration::from_secs(10);
const SHARED: usize = 256 << 10;
const EXCLUSIVE: &[u8] = b"exclusive suffix";
const ORPHAN: &[u8] = b"orphan";

struct CachedAction {
    name: &'static str,
    key: Digest,
    value: ActionResult,
}

impl CachedAction {
    fn new(name: &'static str, value: ActionResult) -> Self {
        Self {
            name,
            key: digest(name.as_bytes()),
            value,
        }
    }

    async fn seed(&self, client: &Client) {
        let result = client.update(&self.key, &self.value).await.unwrap();
        assert_eq!(result, self.value, "stored {}", self.name);
    }

    async fn present(&self, client: &Client) {
        assert_eq!(
            client.action(&self.key).await.unwrap(),
            self.value,
            "read {}",
            self.name
        );
    }

    async fn absent(&self, client: &Client) {
        let failure = client.action(&self.key).await.expect_err(self.name);
        assert_eq!(failure.code(), Code::NotFound, "{}: {failure}", self.name);
    }
}

fn output(path: &str, blob: &Blob) -> OutputFile {
    OutputFile {
        path: path.into(),
        digest: Some(blob.digest.clone()),
        ..Default::default()
    }
}

async fn live(root: &TestRoot, dir: &Path, existing: bool) -> (Service, Client) {
    let mut command = root.owner(dir, 0);
    if existing {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    let service = root.start(command, START).expect("owner startup");
    assert!(service.ready.inventory.is_none());
    let client = Client::connect(&service).await.unwrap();
    (service, client)
}

async fn stop(mut service: Service, client: Client) {
    drop(client);
    let exit = tokio::task::spawn_blocking(move || service.terminate(EXIT))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(exit.status.code(), Some(0), "{exit:?}");
}

async fn maintenance(root: &TestRoot, dir: &Path, operation: &str, blob: &Blob) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .current_dir(root.path())
        .args(["maintenance", operation])
        .arg(dir)
        .arg(&blob.digest.hash);
    let operation = operation.to_owned();
    tokio::task::spawn_blocking(move || process::output(&mut command, CLI, 4096))
        .await
        .unwrap()
        .unwrap_or_else(|error| panic!("{operation}: {error}"))
}

fn refused(output: Output) {
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("WouldBlock") || stderr.contains("Resource temporarily unavailable"),
        "live owner refusal must be caused by the store lock: {stderr}"
    );
}

fn report(output: Output, expected: &str) {
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(String::from_utf8(output.stdout).unwrap(), expected);
}

fn segment(path: &Path, expected: &[u8]) {
    let mut bytes = Vec::new();
    File::open(path)
        .unwrap()
        .take((SHARED + EXCLUSIVE.len() + ORPHAN.len() + 1) as u64)
        .read_to_end(&mut bytes)
        .unwrap();
    assert_eq!(
        bytes.len(),
        expected.len(),
        "unexpected payload segment length"
    );
    assert!(bytes == expected, "payload segment contents changed");
}

async fn invalidated(client: &Client, kept: &CachedAction, removed: &[CachedAction]) {
    kept.present(client).await;
    for action in removed {
        action.absent(client).await;
    }
}

#[tokio::test]
async fn eviction_removes_file_stdout_and_stderr_actions_across_refill_and_strict_reopen() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("eviction").unwrap();
    let payload = dir.join("payload.v1.seg");
    let retained = Blob::new(vec![7; SHARED]);
    let victim = Blob::new([retained.bytes.as_slice(), EXCLUSIVE].concat());
    let files = [&retained, &victim];
    let kept = CachedAction::new(
        "keep",
        ActionResult {
            output_files: vec![output("keep.o", &retained)],
            stdout_digest: Some(retained.digest.clone()),
            ..Default::default()
        },
    );
    let removed = [
        CachedAction::new(
            "outputs",
            ActionResult {
                output_files: vec![output("a.o", &victim), output("b.o", &victim)],
                ..Default::default()
            },
        ),
        CachedAction::new(
            "stdout",
            ActionResult {
                stdout_digest: Some(victim.digest.clone()),
                ..Default::default()
            },
        ),
        CachedAction::new(
            "stderr",
            ActionResult {
                stderr_digest: Some(victim.digest.clone()),
                ..Default::default()
            },
        ),
    ];
    // Each Digest has a 66-byte hash field and four bytes for the length
    // field. Nested digests add a two-byte prefix. The output paths add
    // 8 bytes for keep.o or 5 bytes for a.o/b.o, plus a two-byte prefix
    // per OutputFile. Fixed counts keep the CLI oracle independent.
    assert_eq!(kept.value.encoded_len(), 154);
    assert_eq!(
        removed.each_ref().map(|action| action.value.encoded_len()),
        [158, 72, 72]
    );

    let (owner, client) = live(&root, &dir, false).await;
    client.put(&files).await.unwrap();
    kept.seed(&client).await;
    for action in &removed {
        action.seed(&client).await;
    }
    refused(maintenance(&root, &dir, "preview", &victim).await);
    refused(maintenance(&root, &dir, "evict", &victim).await);
    client.verify(&files, &[]).await.unwrap();
    kept.present(&client).await;
    for action in &removed {
        action.present(&client).await;
    }
    segment(&payload, &victim.bytes);
    stop(owner, client).await;

    report(
        maintenance(&root, &dir, "preview", &retained).await,
        "found=1 parts=1 exclusive_chunks=0 exclusive_bytes=0 invalidations=1 action_bytes=154 reclaimable_bytes=0\n",
    );
    report(
        maintenance(&root, &dir, "preview", &victim).await,
        "found=1 parts=2 exclusive_chunks=1 exclusive_bytes=16 invalidations=3 action_bytes=302 reclaimable_bytes=16\n",
    );
    segment(&payload, &victim.bytes);
    let (owner, client) = live(&root, &dir, true).await;
    client.verify(&files, &[]).await.unwrap();
    kept.present(&client).await;
    for action in &removed {
        action.present(&client).await;
    }
    stop(owner, client).await;

    report(
        maintenance(&root, &dir, "evict", &victim).await,
        "evicted=1 invalidations=3 reclaimed_bytes=16\n",
    );
    report(
        maintenance(&root, &dir, "preview", &victim).await,
        "found=0\n",
    );
    report(
        maintenance(&root, &dir, "evict", &victim).await,
        "evicted=0 invalidations=0 reclaimed_bytes=0\n",
    );
    segment(&payload, &retained.bytes);

    let (owner, client) = live(&root, &dir, true).await;
    client.verify(&[&retained], &[&victim]).await.unwrap();
    invalidated(&client, &kept, &removed).await;
    client.put(&[&victim]).await.unwrap();
    // Once the victim bytes exist again, an action missing solely because
    // its dependencies were unavailable would appear as a hit.
    client.verify(&files, &[]).await.unwrap();
    invalidated(&client, &kept, &removed).await;
    segment(&payload, &victim.bytes);
    stop(owner, client).await;

    let (owner, client) = live(&root, &dir, true).await;
    client.verify(&files, &[]).await.unwrap();
    invalidated(&client, &kept, &removed).await;
    stop(owner, client).await;

    OpenOptions::new()
        .append(true)
        .open(&payload)
        .unwrap()
        .write_all(ORPHAN)
        .unwrap();
    report(
        maintenance(&root, &dir, "preview", &victim).await,
        "found=1 parts=2 exclusive_chunks=1 exclusive_bytes=16 invalidations=0 action_bytes=0 reclaimable_bytes=22\n",
    );
    segment(&payload, &[victim.bytes.as_slice(), ORPHAN].concat());
    report(
        maintenance(&root, &dir, "evict", &victim).await,
        "evicted=1 invalidations=0 reclaimed_bytes=22\n",
    );
    segment(&payload, &retained.bytes);

    let (owner, client) = live(&root, &dir, true).await;
    client.verify(&[&retained], &[&victim]).await.unwrap();
    invalidated(&client, &kept, &removed).await;
    stop(owner, client).await;
}

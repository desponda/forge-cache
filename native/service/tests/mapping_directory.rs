//! Keep directory action publication and standalone chunk mapping in their
//! own volume profiles until the combined format has recovery coverage.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[path = "../examples/forge-verify/process.rs"]
#[allow(dead_code, unsafe_code)]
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

use prost::Message as _;
use rpc::{Blob, Client, digest};
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs::{self, File},
    io::Read as _,
    os::unix::fs::MetadataExt as _,
    path::Path,
    process::{Command, Output},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::transport::Endpoint;
use wire::build::bazel::remote::execution::v2::{
    ActionResult, Directory, FileNode, GetCapabilitiesRequest, OutputDirectory, Tree,
    capabilities_client::CapabilitiesClient,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const START: Duration = Duration::from_secs(8);
const RPC: Duration = Duration::from_secs(5);
const MAPPING: &str = "FORGE_CHUNK_MAPPING";
const DIRECTORIES: &str = "FORGE_DIRECTORY_OUTPUTS";
const STRICT: &str = "FORGE_REQUIRE_EXISTING_STORE";
const PIN: &str = "x-forge-static-replica-v1";

fn owner(root: &TestRoot, path: &Path, mapping: &str, directories: &str, strict: &str) -> Command {
    let mut command = root.owner(path, 0);
    command
        .env(MAPPING, mapping)
        .env(DIRECTORIES, directories)
        .env(STRICT, strict)
        .env("TOKIO_WORKER_THREADS", "2");
    command
}

fn refuse_start(root: &TestRoot, command: Command, diagnostics: &[&str]) {
    let context = format!("{command:?}");
    let Err(error) = root.start(command, START) else {
        panic!("unexpected service readiness: {context}");
    };
    assert!(error.cleanup_error.is_none(), "{context}: {error}");
    let exit = error
        .exit
        .expect("reap refused service before inspecting its files");
    assert_eq!(exit.status.code(), Some(1), "{context}: {exit:?}");
    assert!(exit.stdout.is_empty(), "{context}: {exit:?}");
    for diagnostic in diagnostics {
        assert!(exit.stderr.contains(diagnostic), "{context}: {exit:?}");
    }
}

#[derive(Debug, PartialEq, Eq)]
struct FileState {
    inode: u64,
    modified: (i64, i64),
    bytes: [u8; 32],
}

#[derive(Debug, PartialEq, Eq)]
struct VolumeState {
    modified: (i64, i64),
    files: BTreeMap<OsString, FileState>,
}

fn snapshot(path: &Path) -> VolumeState {
    const MAX_FILE: u64 = 8 << 20;
    let dir = path.metadata().unwrap();
    let mut files = BTreeMap::new();
    for (index, entry) in fs::read_dir(path).unwrap().enumerate() {
        assert!(index < 8, "unexpected files in tiny fixture volume");
        let entry = entry.unwrap();
        let meta = entry.path().symlink_metadata().unwrap();
        assert!(meta.is_file() && meta.len() <= MAX_FILE);
        let mut bytes = Vec::new();
        File::open(entry.path())
            .unwrap()
            .take(MAX_FILE + 1)
            .read_to_end(&mut bytes)
            .unwrap();
        assert_eq!(bytes.len() as u64, meta.len());
        files.insert(
            entry.file_name(),
            FileState {
                inode: meta.ino(),
                modified: (meta.mtime(), meta.mtime_nsec()),
                bytes: Sha256::digest(bytes).into(),
            },
        );
    }
    VolumeState {
        modified: (dir.mtime(), dir.mtime_nsec()),
        files,
    }
}

fn reject_combined(root: &TestRoot, path: &Path, strict: &str) {
    let before = snapshot(path);
    refuse_start(
        root,
        owner(root, path, "1", "1", strict),
        &[MAPPING, DIRECTORIES],
    );
    assert_eq!(snapshot(path), before, "combined flags changed the volume");
}

#[test]
fn mapping_and_directory_publication_are_exclusive_before_first_open() {
    let root = TestRoot::new().unwrap();
    let path = root.store("fresh").unwrap();
    reject_combined(&root, &path, "0");
}

async fn capabilities(service: &Service, mapping: bool) -> Option<String> {
    let channel = Endpoint::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_timeout(RPC)
        .connect_lazy();
    let reply = timeout(
        RPC,
        CapabilitiesClient::new(channel).get_capabilities(GetCapabilitiesRequest::default()),
    )
    .await
    .unwrap()
    .unwrap();
    let cas = reply.get_ref().cache_capabilities.as_ref().unwrap();
    assert_eq!(cas.split_blob_support, mapping);
    assert_eq!(cas.splice_blob_support, mapping);
    let pin = reply
        .metadata()
        .get(PIN)
        .map(|value| value.to_str().unwrap().to_owned());
    assert_eq!(
        pin.is_none(),
        mapping,
        "only the standard owner should attest membership"
    );
    pin
}

async fn stop(mut service: Service) {
    let exit = tokio::task::spawn_blocking(move || service.terminate(Duration::from_secs(5)))
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status.success(), "{exit:?}");
}

async fn preview(path: &Path, leaf: &Blob) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .args(["maintenance", "preview"])
        .arg(path)
        .arg(&leaf.digest.hash);
    tokio::task::spawn_blocking(move || process::output(&mut command, START, 4096))
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn mapping_and_directory_volumes_keep_distinct_identities_and_committed_bytes() {
    timeout(Duration::from_secs(80), existing_profiles())
        .await
        .expect("fixture deadline");
}

async fn existing_profiles() {
    let root = TestRoot::new().unwrap();
    let directory_path = root.store("directory-owner").unwrap();
    let mapping_path = root.store("mapping-owner").unwrap();
    let directory = root
        .start(owner(&root, &directory_path, "0", "1", "0"), START)
        .unwrap();
    let mapping = root
        .start(owner(&root, &mapping_path, "1", "0", "0"), START)
        .unwrap();
    let standard_pin = capabilities(&directory, false).await.unwrap();
    capabilities(&mapping, true).await;

    let leaf = Blob::new(b"directory leaf content".to_vec());
    let tree = Blob::new(
        Tree {
            root: Some(Directory {
                files: vec![FileNode {
                    name: "leaf".into(),
                    digest: Some(leaf.digest.clone()),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            children: vec![],
        }
        .encode_to_vec(),
    );
    let action = digest(b"directory action remains readable without publication opt-in");
    let result = ActionResult {
        output_directories: vec![OutputDirectory {
            path: "out".into(),
            tree_digest: Some(tree.digest.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let client = Client::connect(&directory).await.unwrap();
    client.put(&[&leaf, &tree]).await.unwrap();
    assert_eq!(client.update(&action, &result).await.unwrap(), result);
    drop(client);

    let atom = Blob::new(b"mapping volume's acknowledged CAS object".to_vec());
    Client::connect(&mapping)
        .await
        .unwrap()
        .put(&[&atom])
        .await
        .unwrap();

    let third = root
        .start(root.owner(&root.store("third").unwrap(), 0), START)
        .unwrap();
    let authority = root.store("failed-tree-enrollment").unwrap();
    let ports = [&mapping, &directory, &third].map(|service| service.ready.address.port());
    let mut router = root.router(&authority, 0, &[ports]);
    router.env(DIRECTORIES, "1");
    refuse_start(&root, router, &["expected a standard storage member"]);
    // Ordinary bootstrap can save its base placement before discovering
    // owners. It must never record the mapping owner as a member.
    for forbidden in [
        "members.v1",
        "members.pending",
        "index.v1.redb",
        "payload.v1.seg",
    ] {
        assert!(
            !authority.join(forbidden).exists(),
            "enrollment created {forbidden}"
        );
    }
    stop(third).await;
    stop(directory).await;
    stop(mapping).await;

    reject_combined(&root, &directory_path, "1");
    reject_combined(&root, &mapping_path, "1");
    let before = snapshot(&mapping_path);
    let report = preview(&mapping_path, &atom).await;
    assert_eq!(report.status.code(), Some(1), "{report:?}");
    assert!(report.stdout.is_empty(), "{report:?}");
    assert!(
        String::from_utf8_lossy(&report.stderr).contains("store uses a different index format"),
        "{report:?}"
    );
    assert_eq!(
        snapshot(&mapping_path),
        before,
        "ordinary maintenance opened the mapping volume"
    );

    // Disable new directory publications. Old Tree actions still supply
    // their verified dependency set to the existing read and preview paths.
    let report = preview(&directory_path, &leaf).await;
    assert!(report.status.success(), "{report:?}");
    let line = String::from_utf8(report.stdout).unwrap();
    assert!(
        line.starts_with("found=1 ") && line.contains(" invalidations=1 "),
        "{line}"
    );
    let directory = root
        .start(owner(&root, &directory_path, "0", "0", "1"), START)
        .unwrap();
    assert_eq!(capabilities(&directory, false).await, Some(standard_pin));
    let client = Client::connect(&directory).await.unwrap();
    assert_eq!(client.action(&action).await.unwrap(), result);
    client.verify(&[&leaf, &tree], &[]).await.unwrap();
    drop(client);
    stop(directory).await;

    let mapping = root
        .start(owner(&root, &mapping_path, "1", "0", "1"), START)
        .unwrap();
    capabilities(&mapping, true).await;
    Client::connect(&mapping)
        .await
        .unwrap()
        .verify(&[&atom], &[])
        .await
        .unwrap();
    stop(mapping).await;
}

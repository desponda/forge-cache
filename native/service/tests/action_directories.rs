//! Direct-owner REAPI action closure checks over Tree blobs.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "action_directories/both.rs"]
mod both;
#[path = "action_directories/cluster.rs"]
mod cluster;
#[path = "action_directories/damage.rs"]
mod damage;
#[path = "action_directories/eviction.rs"]
mod eviction;
#[path = "action_directories/growth.rs"]
mod growth;
#[path = "action_directories/legacy.rs"]
mod legacy;
#[path = "action_directories/retention.rs"]
mod retention;
#[allow(dead_code)]
#[path = "../examples/forge-verify/operator/rpc.rs"]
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

use forge_service::store::Store;
use prost::Message;
use rpc::{Blob, Client, digest, expect_code};
use sha2::{Digest as _, Sha256};
use std::{path::Path, time::Duration};
use support::{Service, TestRoot};
use tonic::Code;
use wire::build::bazel::remote::execution::v2::{
    ActionResult, Digest, Directory, DirectoryNode, FileNode, OutputDirectory, OutputFile, Tree,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const OPEN: Duration = Duration::from_secs(10);
const CLOSE: Duration = Duration::from_secs(5);
const MAX_BYTES: u64 = 1 << 20;
const MAX_OBJECTS: u64 = 32;
const MAX_PARTS: u64 = 64;

struct Corpus {
    manifest: Blob,
    leaf: Blob,
    output: Blob,
    stdout: Blob,
    stderr: Blob,
}

impl Corpus {
    fn new() -> Self {
        Self {
            manifest: Blob::new(b"tree root manifest".to_vec()),
            leaf: Blob::new(b"nested object\0\xff".to_vec()),
            output: Blob::new(b"independent top-level object".to_vec()),
            stdout: Blob::new(b"build stdout\n".to_vec()),
            stderr: Blob::new(b"build stderr\n".to_vec()),
        }
    }

    fn blobs(&self) -> [&Blob; 5] {
        [
            &self.manifest,
            &self.leaf,
            &self.output,
            &self.stdout,
            &self.stderr,
        ]
    }

    fn tree(&self, file: &Blob, change_right: impl FnOnce(&mut Digest)) -> Blob {
        fn file_node(name: &str, blob: &Blob) -> FileNode {
            FileNode {
                name: name.into(),
                digest: Some(blob.digest.clone()),
                ..Default::default()
            }
        }
        fn directory_node(name: &str, digest: Digest) -> DirectoryNode {
            DirectoryNode {
                name: name.into(),
                digest: Some(digest),
            }
        }

        // The root's parent directory points to one embedded child at two
        // paths. Hash the actual vendored protobuf encoding for every edge.
        let leaf = Directory {
            files: vec![file_node("artifact.o", file)],
            ..Default::default()
        };
        let leaf_key = digest(&leaf.encode_to_vec());
        let mut right_key = leaf_key.clone();
        change_right(&mut right_key);
        let parent = Directory {
            directories: vec![
                directory_node("left", leaf_key),
                directory_node("right", right_key),
            ],
            ..Default::default()
        };
        let empty = Directory::default();
        let root = Directory {
            files: vec![file_node("manifest.txt", &self.manifest)],
            directories: vec![
                directory_node("empty", digest(&empty.encode_to_vec())),
                directory_node("parent", digest(&parent.encode_to_vec())),
            ],
            ..Default::default()
        };
        Blob::new(
            Tree {
                root: Some(root),
                children: vec![empty, parent, leaf],
            }
            .encode_to_vec(),
        )
    }

    fn result(&self, tree: &Blob) -> ActionResult {
        ActionResult {
            output_directories: vec![OutputDirectory {
                path: "output/tree".into(),
                tree_digest: Some(tree.digest.clone()),
                is_topologically_sorted: true,
                ..Default::default()
            }],
            output_files: vec![OutputFile {
                path: "output/sidecar.o".into(),
                digest: Some(self.output.digest.clone()),
                ..Default::default()
            }],
            stdout_digest: Some(self.stdout.digest.clone()),
            stderr_digest: Some(self.stderr.digest.clone()),
            ..Default::default()
        }
    }
}

async fn owner(root: &TestRoot, path: &Path, existing: bool) -> (Service, Client) {
    let mut command = root.owner(path, 0);
    command.env("FORGE_DIRECTORY_OUTPUTS", "1");
    command
        .env("FORGE_MAX_BYTES", MAX_BYTES.to_string())
        .env("FORGE_MAX_OBJECTS", MAX_OBJECTS.to_string())
        .env("FORGE_MAX_PARTS", MAX_PARTS.to_string());
    if existing {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    let service = root.start(command, OPEN).expect("direct owner startup");
    let client = Client::connect(&service)
        .await
        .expect("direct owner channel");
    (service, client)
}

async fn stop(mut service: Service, client: Client) {
    drop(client);
    let exit = tokio::task::spawn_blocking(move || service.terminate(CLOSE))
        .await
        .unwrap()
        .expect("direct owner shutdown");
    assert!(exit.status.success(), "{exit:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_publication_requires_opt_in_but_reads_survive_disable() {
    let root = TestRoot::new().unwrap();
    let path = root.store("rollout").unwrap();
    let corpus = Corpus::new();
    let tree = corpus.tree(&corpus.leaf, |_| {});
    let result = corpus.result(&tree);
    let key = digest(b"upgrade proof");
    let ordinary = digest(b"unaffected file action");
    let mut blobs = corpus.blobs().to_vec();
    blobs.push(&tree);
    let service = root.start(root.owner(&path, 0), OPEN).unwrap();
    let client = Client::connect(&service).await.unwrap();
    client.put(&blobs).await.unwrap();
    expect_code(client.update(&key, &result).await, Code::Unimplemented).unwrap();
    expect_code(client.action(&key).await, Code::NotFound).unwrap();
    let file = ActionResult {
        output_files: result.output_files.clone(),
        ..Default::default()
    };
    assert_eq!(client.update(&ordinary, &file).await.unwrap(), file);
    stop(service, client).await;

    let (service, client) = owner(&root, &path, true).await;
    assert_eq!(client.action(&ordinary).await.unwrap(), file);
    assert_eq!(client.update(&key, &result).await.unwrap(), result);
    stop(service, client).await;

    let mut command = root.owner(&path, 0);
    command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    let service = root.start(command, OPEN).unwrap();
    let client = Client::connect(&service).await.unwrap();
    assert_eq!(client.action(&key).await.unwrap(), result);
    expect_code(client.update(&key, &result).await, Code::Unimplemented).unwrap();
    assert_eq!(client.action(&key).await.unwrap(), result);
    assert_eq!(client.action(&ordinary).await.unwrap(), file);
    stop(service, client).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn complete_tree_action_survives_strict_reopen() {
    let root = TestRoot::new().unwrap();
    let path = root.store("owner").unwrap();
    let (service, client) = owner(&root, &path, false).await;
    let corpus = Corpus::new();
    let tree = corpus.tree(&corpus.leaf, |_| {});
    let result = corpus.result(&tree);
    let key = digest(b"complete directory action");
    let mut blobs = corpus.blobs().to_vec();
    blobs.push(&tree);
    // Directory nodes are embedded in Tree and need no standalone CAS rows.
    client.put(&blobs).await.unwrap();
    assert_eq!(client.update(&key, &result).await.unwrap(), result);
    assert_eq!(client.action(&key).await.unwrap(), result);
    stop(service, client).await;

    let (reopened, client) = owner(&root, &path, true).await;
    assert_eq!(client.action(&key).await.unwrap(), result);
    client.verify(&blobs, &[]).await.unwrap();
    stop(reopened, client).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_tree_or_nested_file_refuses_fresh_action_without_publication() {
    let root = TestRoot::new().unwrap();
    let path = root.store("owner").unwrap();
    let (service, client) = owner(&root, &path, false).await;
    let corpus = Corpus::new();
    let tree = corpus.tree(&corpus.leaf, |_| {});
    let missing_tree = digest(b"action with absent Tree");
    let result = corpus.result(&tree);
    let files = corpus.blobs();
    client.put(&files).await.unwrap();
    client.verify(&files, &[&tree]).await.unwrap();
    expect_code(
        client.update(&missing_tree, &result).await,
        Code::FailedPrecondition,
    )
    .expect("the Tree is the only missing dependency");
    client.put(&[&tree]).await.unwrap();
    expect_code(client.action(&missing_tree).await, Code::NotFound)
        .expect("restoring the Tree must not make a rejected update visible");
    assert_eq!(client.update(&missing_tree, &result).await.unwrap(), result);

    let nested = Blob::new(b"independent missing file in both nested paths".to_vec());
    let tree = corpus.tree(&nested, |_| {});
    let result = corpus.result(&tree);
    let missing_file = digest(b"action with absent nested file");
    client.put(&[&tree]).await.unwrap();
    client.verify(&[&tree], &[&nested]).await.unwrap();
    expect_code(
        client.update(&missing_file, &result).await,
        Code::FailedPrecondition,
    )
    .expect("the Tree exists and a nested file is missing");
    client.put(&[&nested]).await.unwrap();
    expect_code(client.action(&missing_file).await, Code::NotFound)
        .expect("restoring the leaf must not make a rejected update visible");
    assert_eq!(client.update(&missing_file, &result).await.unwrap(), result);
    stop(service, client).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_tree_encoding_and_inconsistent_directory_digest_cannot_publish() {
    let root = TestRoot::new().unwrap();
    let path = root.store("owner").unwrap();
    let (service, client) = owner(&root, &path, false).await;
    let corpus = Corpus::new();
    // The CAS digest matches these bytes, but the embedded root is truncated.
    let malformed = Blob::new(vec![0x0a, 0x03, 0x0a]);
    assert!(Tree::decode(malformed.bytes.as_slice()).is_err());
    // The parent and root still match their digests. The right edge has the
    // same hash as a valid left edge and a different size.
    let inconsistent = corpus.tree(&corpus.leaf, |right| right.size_bytes += 1);
    client.put(&corpus.blobs()).await.unwrap();
    client.put(&[&malformed, &inconsistent]).await.unwrap();
    client
        .verify(&[&malformed, &inconsistent], &[])
        .await
        .unwrap();
    let cases = [
        ("malformed Tree", &malformed),
        ("inconsistent directory digest", &inconsistent),
    ];
    for (name, tree) in cases {
        let key = digest(name.as_bytes());
        let error = client
            .update(&key, &corpus.result(tree))
            .await
            .expect_err(name);
        assert!(
            matches!(
                error.code(),
                Code::FailedPrecondition | Code::DataLoss | Code::InvalidArgument
            ),
            "{name}: {error}"
        );
    }
    stop(service, client).await;

    // Public lookups may hide rows with broken dependencies. Check the
    // committed ActionCache directly after the exclusive owner exits.
    let store = Store::open_existing(&path, MAX_BYTES, MAX_OBJECTS, MAX_PARTS).unwrap();
    for (name, _) in cases {
        let key = Sha256::digest(name.as_bytes()).into();
        assert!(
            store.get_action(key, name.len() as u64).unwrap().is_none(),
            "{name}"
        );
    }
}

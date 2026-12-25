//! Offline eviction must follow the resolved directory closure.

use super::*;
use std::{
    io::{Read as _, pipe},
    process::Command,
};

const MAINTENANCE: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug)]
enum Victim {
    NestedFile,
    TreeDescriptor,
}

struct Action {
    name: &'static str,
    key: Digest,
    result: ActionResult,
    invalidated: bool,
}

impl Action {
    fn new(name: &'static str, result: ActionResult, invalidated: bool) -> Self {
        Self {
            name,
            key: digest(name.as_bytes()),
            result,
            invalidated,
        }
    }

    async fn check(&self, client: &Client, eviction_done: bool) {
        let response = client.action(&self.key).await;
        if eviction_done && self.invalidated {
            expect_code(response, Code::NotFound).expect(self.name);
        } else {
            assert_eq!(response.expect(self.name), self.result, "{}", self.name);
        }
    }
}

async fn maintenance(
    root: &TestRoot,
    path: &Path,
    operation: &'static str,
    victim: &Blob,
    expected: &str,
) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .current_dir(root.path())
        .args(["maintenance", operation])
        .arg(path)
        .arg(&victim.digest.hash);
    let (reader, writer) = pipe().unwrap();
    let report = root.start_report(command, writer).unwrap();
    let output = tokio::task::spawn_blocking(move || report.wait(MAINTENANCE))
        .await
        .unwrap()
        .unwrap_or_else(|error| panic!("{operation}: {error}"));
    let mut stdout = Vec::new();
    reader.take(4097).read_to_end(&mut stdout).unwrap();
    assert!(
        stdout.len() <= 4096,
        "{operation}: oversized maintenance response"
    );
    assert!(output.status.success(), "{operation}: {output:?}");
    assert!(output.stderr.is_empty(), "{operation}: {output:?}");
    assert_eq!(String::from_utf8(stdout).unwrap(), expected, "{operation}");
}

async fn evict(kind: Victim) {
    let root = TestRoot::new().unwrap();
    let path = root.store("owner").unwrap();
    let corpus = Corpus::new();
    let tree = corpus.tree(&corpus.leaf, |_| {});
    let other_leaf = Blob::new(b"nested content for the surviving directory result".to_vec());
    let other_tree = corpus.tree(&other_leaf, |_| {});
    let direct = ActionResult {
        output_files: vec![OutputFile {
            path: "direct.o".into(),
            digest: Some(corpus.leaf.digest.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let actions = [
        Action::new(
            "first action using the selected Tree",
            corpus.result(&tree),
            true,
        ),
        Action::new(
            "second action using the selected Tree",
            corpus.result(&tree),
            true,
        ),
        Action::new(
            "action using the other Tree",
            corpus.result(&other_tree),
            false,
        ),
        Action::new(
            "action using the leaf directly",
            direct,
            matches!(kind, Victim::NestedFile),
        ),
    ];
    let (victim, invalidations) = match kind {
        Victim::NestedFile => (&corpus.leaf, 3),
        Victim::TreeDescriptor => (&tree, 2),
    };
    let action_bytes: usize = actions
        .iter()
        .filter(|a| a.invalidated)
        .map(|a| {
            // Tree v1 adds a 20-byte header and six distinct 40-byte
            // dependencies: descriptor, manifest, leaf, file and two logs.
            // The second path to the same leaf adds no stored edge.
            let metadata = if a.result.output_directories.is_empty() {
                0
            } else {
                20 + 6 * 40
            };
            a.result.encoded_len() + metadata
        })
        .sum();
    let blobs: Vec<_> = corpus
        .blobs()
        .into_iter()
        .chain([&tree, &other_tree, &other_leaf])
        .collect();
    let kept: Vec<_> = blobs
        .iter()
        .copied()
        .filter(|blob| blob.digest != victim.digest)
        .collect();
    assert_eq!(kept.len() + 1, blobs.len());

    let (service, client) = owner(&root, &path, false).await;
    client.put(&kept).await.unwrap();
    // A distinct single-chunk victim at EOF gives a deterministic trim size.
    client.put(&[victim]).await.unwrap();
    client.verify(&blobs, &[]).await.unwrap();
    for action in &actions {
        assert_eq!(
            client
                .update(&action.key, &action.result)
                .await
                .expect(action.name),
            action.result
        );
        action.check(&client, false).await;
    }
    stop(service, client).await;

    let bytes = victim.bytes.len();
    maintenance(
        &root,
        &path,
        "preview",
        victim,
        &format!("found=1 parts=1 exclusive_chunks=1 exclusive_bytes={bytes} invalidations={invalidations} action_bytes={action_bytes} reclaimable_bytes={bytes}\n"),
    ).await;
    maintenance(
        &root,
        &path,
        "evict",
        victim,
        &format!("evicted=1 invalidations={invalidations} reclaimed_bytes={bytes}\n"),
    )
    .await;

    let (reopened, client) = owner(&root, &path, true).await;
    client.verify(&kept, &[victim]).await.unwrap();
    for action in &actions {
        action.check(&client, true).await;
    }
    // Resolve the whole closure again to distinguish deletion from a miss
    // caused solely by a missing CAS dependency.
    client.put(&[victim]).await.unwrap();
    client.verify(&blobs, &[]).await.unwrap();
    for action in &actions {
        action.check(&client, true).await;
    }
    stop(reopened, client).await;

    let (reopened, client) = owner(&root, &path, true).await;
    client.verify(&blobs, &[]).await.unwrap();
    for action in &actions {
        action.check(&client, true).await;
    }
    stop(reopened, client).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_eviction_removes_nested_file_dependents() {
    evict(Victim::NestedFile).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_eviction_removes_tree_descriptor_dependents() {
    evict(Victim::TreeDescriptor).await;
}

//! Direct-owner closure checks for actions that carry both directory digests.

use super::*;
use std::{
    io::{Read as _, pipe},
    process::Command,
};

struct Fixture {
    file: Blob,
    child: Blob,
    parent: Blob,
    root: Blob,
    tree: Blob,
}

impl Fixture {
    fn new() -> Self {
        let file = Blob::new(b"nested dual-form artifact".to_vec());
        let node = FileNode {
            name: "artifact.o".into(),
            digest: Some(file.digest.clone()),
            ..Default::default()
        };
        let child = Blob::new(
            Directory {
                files: vec![node.clone()],
                ..Default::default()
            }
            .encode_to_vec(),
        );
        let parent = Blob::new(
            Directory {
                directories: vec![DirectoryNode {
                    name: "nested".into(),
                    digest: Some(child.digest.clone()),
                }],
                ..Default::default()
            }
            .encode_to_vec(),
        );
        let root = Blob::new(
            Directory {
                files: vec![node],
                directories: ["left", "right"]
                    .map(|name| DirectoryNode {
                        name: name.into(),
                        digest: Some(parent.digest.clone()),
                    })
                    .into(),
                ..Default::default()
            }
            .encode_to_vec(),
        );
        let tree = tree_blob(&root.bytes, &parent.bytes, &child.bytes);
        Self {
            file,
            child,
            parent,
            root,
            tree,
        }
    }

    fn result(tree: &Blob, root: Option<Digest>) -> ActionResult {
        ActionResult {
            output_directories: vec![OutputDirectory {
                path: "output".into(),
                tree_digest: Some(tree.digest.clone()),
                is_topologically_sorted: true,
                root_directory_digest: root,
            }],
            ..Default::default()
        }
    }

    fn dual(&self) -> ActionResult {
        Self::result(&self.tree, Some(self.root.digest.clone()))
    }
}

fn tree_blob(root: &[u8], parent: &[u8], child: &[u8]) -> Blob {
    // Frame the exact standalone Directory bytes, with only one record for
    // the parent referenced twice by the root.
    let mut wire = Vec::new();
    for (tag, record) in [(0x0a, root), (0x12, parent), (0x12, child)] {
        wire.push(tag);
        prost::encode_length_delimiter(record.len(), &mut wire).unwrap();
        wire.extend_from_slice(record);
    }
    Blob::new(wire)
}

async fn evict_child(root: &TestRoot, path: &Path, child: &Blob) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .args(["maintenance", "evict"])
        .arg(path)
        .arg(&child.digest.hash);
    let (reader, writer) = pipe().unwrap();
    let report = root.start_report(command, writer).unwrap();
    let receipt = tokio::task::spawn_blocking(move || {
        let exit = report
            .wait(Duration::from_secs(10))
            .expect("offline eviction");
        assert!(exit.status.success(), "{exit:?}");
        let mut bytes = Vec::new();
        reader.take(4097).read_to_end(&mut bytes).unwrap();
        String::from_utf8(bytes).unwrap()
    })
    .await
    .unwrap();
    assert_eq!(
        receipt,
        format!(
            "evicted=1 invalidations=1 reclaimed_bytes={}\n",
            child.bytes.len()
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dual_tree_requires_the_standalone_root_and_exact_embedded_digest() {
    let root = TestRoot::new().unwrap();
    let path = root.store("dual-tree-root").unwrap();
    let (service, client) = owner(&root, &path, false).await;
    let fixture = Fixture::new();
    let expected = fixture.dual();
    let key = digest(b"dual Tree root action");
    let present = [
        &fixture.file,
        &fixture.parent,
        &fixture.child,
        &fixture.tree,
    ];
    client.put(&present).await.unwrap();
    client.verify(&present, &[&fixture.root]).await.unwrap();
    expect_code(
        client.update(&key, &expected).await,
        Code::FailedPrecondition,
    )
    .expect("the matching root exists inside Tree but is absent as a CAS object");

    client.put(&[&fixture.root]).await.unwrap();
    expect_code(client.action(&key).await, Code::NotFound).unwrap();
    assert_eq!(client.update(&key, &expected).await.unwrap(), expected);

    // Reverse the order of the root's wire fields. This decodes to the same
    // Directory, but the canonical standalone bytes cannot identify this
    // different embedded record. The positive case above uses REAPI tag order.
    let mut canonical = Directory::decode(fixture.root.bytes.as_slice()).unwrap();
    let file_field_len = Directory {
        files: canonical.files.clone(),
        ..Default::default()
    }
    .encoded_len();
    let (files, directories) = fixture.root.bytes.split_at(file_field_len);
    let reordered = [directories, files].concat();
    assert_ne!(reordered, fixture.root.bytes);
    assert_eq!(Directory::decode(reordered.as_slice()).unwrap(), canonical);
    let reordered_tree = tree_blob(&reordered, &fixture.parent.bytes, &fixture.child.bytes);
    canonical.files[0].name = "artifact.x".into();
    let different = Blob::new(canonical.encode_to_vec());
    assert_eq!(different.digest.size_bytes, fixture.root.digest.size_bytes);
    assert_ne!(different.digest.hash, fixture.root.digest.hash);
    client.put(&[&different, &reordered_tree]).await.unwrap();
    client
        .verify(&[&different, &reordered_tree, &fixture.root], &[])
        .await
        .unwrap();

    for bad in [
        Fixture::result(&fixture.tree, Some(different.digest)),
        Fixture::result(&reordered_tree, Some(fixture.root.digest.clone())),
    ] {
        expect_code(client.update(&key, &bad).await, Code::InvalidArgument)
            .expect("a mismatched root cannot replace an acknowledged action");
        assert_eq!(client.action(&key).await.unwrap(), expected);
    }
    stop(service, client).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dual_tree_requires_the_standalone_child_and_tracks_its_eviction() {
    let root = TestRoot::new().unwrap();
    let path = root.store("dual-tree-child").unwrap();
    let (service, client) = owner(&root, &path, false).await;
    let fixture = Fixture::new();
    let dual_key = digest(b"dual Tree child action");
    let tree_key = digest(b"Tree-only child eviction control");
    let dual = fixture.dual();
    let tree_only = Fixture::result(&fixture.tree, None);
    let kept = [&fixture.file, &fixture.root, &fixture.parent, &fixture.tree];
    client.put(&kept).await.unwrap();
    client.verify(&kept, &[&fixture.child]).await.unwrap();
    expect_code(
        client.update(&dual_key, &dual).await,
        Code::FailedPrecondition,
    )
    .expect("the child is embedded in Tree but must also exist separately");
    assert_eq!(
        client.update(&tree_key, &tree_only).await.unwrap(),
        tree_only
    );

    // A separate small child upload at EOF gives an exact eviction receipt.
    client.put(&[&fixture.child]).await.unwrap();
    expect_code(client.action(&dual_key).await, Code::NotFound).unwrap();
    assert_eq!(client.update(&dual_key, &dual).await.unwrap(), dual);
    assert_eq!(client.action(&dual_key).await.unwrap(), dual);
    stop(service, client).await;

    evict_child(&root, &path, &fixture.child).await;
    let (reopened, client) = owner(&root, &path, true).await;
    client.verify(&kept, &[&fixture.child]).await.unwrap();
    expect_code(client.action(&dual_key).await, Code::NotFound).unwrap();
    assert_eq!(client.action(&tree_key).await.unwrap(), tree_only);
    client.put(&[&fixture.child]).await.unwrap();
    client.verify(&[&fixture.child], &[]).await.unwrap();
    // Restoring the complete closure would expose an action merely hidden
    // by a missing dependency. A durable eviction keeps the dual key absent.
    expect_code(client.action(&dual_key).await, Code::NotFound).unwrap();
    assert_eq!(client.action(&tree_key).await.unwrap(), tree_only);
    stop(reopened, client).await;
}

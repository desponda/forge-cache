//! Check the descriptors published by Bazel, then read their real mirror copies.
use super::OWNERS;
use crate::wire::build::bazel::remote::execution::v2::{
    Digest, Directory, FileNode, GetActionResultRequest, OutputDirectory, Tree,
    action_cache_client::ActionCacheClient,
};
use crate::{evidence::Result, tree_fixture::expected_files};
use forge_service::store::Store;
use prost::Message as _;
use sha2::{Digest as _, Sha256};
use std::{net::SocketAddrV4, path::Path, time::Duration};

const MAX_DESCRIPTOR: usize = 8 << 10;
const ACTIONS: usize = 4;

fn open(path: &Path) -> Result<Store> {
    // Same limits as these service processes with the fixture's cleared env.
    Store::open_existing(path, 1 << 30, 65536, 262144)
        .map_err(|error| format!("{}: {error}", path.display()))
}

pub(super) fn action_keys(path: &Path) -> Result<[Digest; ACTIONS]> {
    let page = open(path)?
        .action_page_after(None)
        .map_err(|error| error.to_string())?;
    if page.more || page.entries.len() != ACTIONS {
        return Err(format!(
            "{}: expected {ACTIONS} persisted Bazel actions, saw {}",
            path.display(),
            page.entries.len()
        ));
    }
    let mut keys = Vec::with_capacity(ACTIONS);
    for entry in page.entries {
        keys.push(Digest {
            hash: entry
                .digest
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect(),
            size_bytes: i64::try_from(entry.size).map_err(|_| "action key size exceeds i64")?,
        });
    }
    keys.try_into()
        .map_err(|_| "wrong number of action keys".into())
}

fn digest(bytes: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn basename(path: &str, name: &str) -> bool {
    Path::new(path).file_name().is_some_and(|file| file == name)
}

pub(super) fn serving_actions(
    router: SocketAddrV4,
    keys: [Digest; ACTIONS],
) -> Result<[OutputDirectory; 2]> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(8), async {
                let mut client = ActionCacheClient::connect(format!("http://{router}"))
                    .await
                    .map_err(|error| format!("connect to reopened router: {error}"))?
                    .max_decoding_message_size(MAX_DESCRIPTOR);
                let mut directories = Vec::with_capacity(2);
                let summaries = [false, true].map(|edited| digest(expected_files(edited)[3].bytes));
                let mut seen = [false; 2];
                for key in keys {
                    let result = client
                        .get_action_result(GetActionResultRequest {
                            digest_function: 1,
                            action_digest: Some(key.clone()),
                            ..Default::default()
                        })
                        .await
                        .map_err(|error| format!("reopened action {}: {error}", key.hash))?
                        .into_inner();
                    if result.exit_code != 0 {
                        return Err(format!("reopened action {} recorded failure", key.hash));
                    }
                    match (
                        result.output_directories.as_slice(),
                        result.output_files.as_slice(),
                    ) {
                        ([tree], []) if basename(&tree.path, "artifact.tree") => {
                            directories.push(tree.clone())
                        }
                        ([], [summary]) if basename(&summary.path, "summary.bin") => {
                            let revision = summaries
                                .iter()
                                .position(|expected| summary.digest.as_ref() == Some(expected))
                                .ok_or("reopened summary action has an unexpected digest")?;
                            if std::mem::replace(&mut seen[revision], true) {
                                return Err("duplicate reopened summary revision".into());
                            }
                        }
                        _ => {
                            return Err(format!(
                                "unexpected outputs for reopened action {}",
                                key.hash
                            ));
                        }
                    }
                }
                if !seen.into_iter().all(|present| present) {
                    return Err("missing original or edited summary action after reopen".into());
                }
                directories
                    .try_into()
                    .map_err(|_| "expected both reopened directory actions".into())
            })
            .await
            .map_err(|_| "reopened action probe timed out".to_owned())?
        })
}

pub(super) fn copies(root: &Path, directories: &[OutputDirectory; 2]) -> Result<()> {
    for owner in OWNERS {
        let store = open(&root.join(owner))?;
        let mut seen = [false; 2];
        for directory in directories {
            let descriptor = directory
                .tree_digest
                .as_ref()
                .ok_or("Bazel action did not publish a Tree digest")?;
            let bytes = read(&store, descriptor, MAX_DESCRIPTOR)
                .map_err(|error| format!("{owner}: Tree {}: {error}", descriptor.hash))?;
            let revision = verify_tree(directory, &bytes, |file, expected| {
                let actual = read(&store, file, expected.len())?;
                if actual != expected {
                    return Err(format!("wrong bytes for descendant {}", file.hash));
                }
                Ok(())
            })
            .map_err(|error| format!("{owner}: Tree {}: {error}", descriptor.hash))?;
            if std::mem::replace(&mut seen[revision], true) {
                return Err(format!(
                    "{owner}: expected distinct original and edited Tree roots"
                ));
            }
        }
    }
    println!(
        "recovery: verified original and edited Bazel Tree descriptors and descendants on all three mirrors"
    );
    Ok(())
}

fn read(store: &Store, key: &Digest, limit: usize) -> Result<Vec<u8>> {
    let size = usize::try_from(key.size_bytes).map_err(|_| "invalid payload size")?;
    if size > limit
        || key.hash.len() != 64
        || !key
            .hash
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err("payload digest or length outside fixture bounds".into());
    }
    let mut hash = [0; 32];
    for (index, byte) in hash.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&key.hash[2 * index..2 * index + 2], 16)
            .map_err(|error| error.to_string())?;
    }
    let bytes = store
        .get(hash, size as u64)
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("missing payload {}", key.hash))?;
    if digest(&bytes) != *key {
        return Err(format!("payload does not match {}", key.hash));
    }
    Ok(bytes)
}

fn verify_tree(
    output: &OutputDirectory,
    wire: &[u8],
    mut verify_file: impl FnMut(&Digest, &[u8]) -> Result<()>,
) -> Result<usize> {
    if wire.len() > MAX_DESCRIPTOR || output.tree_digest.as_ref() != Some(&digest(wire)) {
        return Err("Tree bytes do not match the published digest".into());
    }
    let tree = Tree::decode(wire).map_err(|error| error.to_string())?;
    let (Some(root), [nested]) = (tree.root, tree.children.as_slice()) else {
        return Err("expected one root and one embedded child".into());
    };
    let [edge] = root.directories.as_slice() else {
        return Err("expected one directory edge under the root".into());
    };
    // Bazel emits canonical protobuf Directory messages. The child edge
    // and optional root field bind the nested path to the actual Tree.
    if edge.name != "nested"
        || edge.digest.as_ref() != Some(&digest(&nested.encode_to_vec()))
        || !nested.directories.is_empty()
        || output
            .root_directory_digest
            .as_ref()
            .is_some_and(|key| *key != digest(&root.encode_to_vec()))
    {
        return Err("incorrect root or nested directory digest".into());
    }
    let script = file(&root, 1, "run.sh")?;
    let data = file(nested, 2, "data.bin")?;
    let empty = file(nested, 2, "empty.bin")?;
    let revision = [false, true]
        .into_iter()
        .position(|edited| data.digest.as_ref() == Some(&digest(expected_files(edited)[0].bytes)))
        .ok_or("nested data digest matches neither fixture revision")?;
    let [want_data, want_empty, want_script, _] = expected_files(revision == 1);
    for (node, expected) in [
        (data, want_data),
        (empty, want_empty),
        (script, want_script),
    ] {
        let key = digest(expected.bytes);
        if node.digest.as_ref() != Some(&key)
            || (expected.must_be_executable && !node.is_executable)
        {
            return Err(format!(
                "incorrect descendant digest or mode for {}",
                expected.path
            ));
        }
        verify_file(&key, expected.bytes)?;
    }
    Ok(revision)
}

fn file<'a>(dir: &'a Directory, count: usize, name: &str) -> Result<&'a FileNode> {
    if !dir.symlinks.is_empty() || dir.files.len() != count {
        return Err(format!("unexpected tree entries around {name}"));
    }
    dir.files
        .iter()
        .find(|file| file.name == name)
        .ok_or_else(|| format!("missing {name} from Tree"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::build::bazel::remote::execution::v2::DirectoryNode;

    fn tree(edited: bool) -> Tree {
        let [data, empty, script, _] = expected_files(edited);
        let node = |name: &str, bytes: &[u8], executable| FileNode {
            name: name.into(),
            digest: Some(digest(bytes)),
            is_executable: executable,
            ..Default::default()
        };
        let nested = Directory {
            files: vec![
                node("data.bin", data.bytes, false),
                node("empty.bin", empty.bytes, false),
            ],
            ..Default::default()
        };
        let root = Directory {
            files: vec![node("run.sh", script.bytes, true)],
            directories: vec![DirectoryNode {
                name: "nested".into(),
                digest: Some(digest(&nested.encode_to_vec())),
                ..Default::default()
            }],
            ..Default::default()
        };
        Tree {
            root: Some(root),
            children: vec![nested],
        }
    }

    fn descriptor(tree: &Tree) -> (OutputDirectory, Vec<u8>) {
        let bytes = tree.encode_to_vec();
        (
            OutputDirectory {
                tree_digest: Some(digest(&bytes)),
                root_directory_digest: Some(digest(&tree.root.as_ref().unwrap().encode_to_vec())),
                ..Default::default()
            },
            bytes,
        )
    }

    #[test]
    fn original_and_edited_descriptors_prove_distinct_nested_bytes_and_roots() {
        let mut roots = Vec::new();
        for edited in [false, true] {
            let (output, bytes) = descriptor(&tree(edited));
            let mut checked = Vec::new();
            assert_eq!(
                verify_tree(&output, &bytes, |_, file| {
                    checked.push(file.to_vec());
                    Ok(())
                })
                .unwrap(),
                usize::from(edited)
            );
            assert_eq!(
                checked,
                expected_files(edited)[..3]
                    .iter()
                    .map(|file| file.bytes.to_vec())
                    .collect::<Vec<_>>()
            );
            roots.push(output.root_directory_digest);
        }
        assert_ne!(roots[0], roots[1]);
    }

    #[test]
    fn matching_descriptor_hash_does_not_excuse_wrong_embedded_links_or_mode() {
        let mut broken = tree(true);
        broken.root.as_mut().unwrap().directories[0].digest = Some(digest(b"wrong child"));
        let (output, bytes) = descriptor(&broken);
        assert!(
            verify_tree(&output, &bytes, |_, _| panic!("unexpected read"))
                .unwrap_err()
                .contains("directory digest")
        );
        let mut broken = tree(true);
        broken.root.as_mut().unwrap().files[0].is_executable = false;
        let (output, bytes) = descriptor(&broken);
        assert!(
            verify_tree(&output, &bytes, |_, _| Ok(()))
                .unwrap_err()
                .contains("run.sh")
        );
    }
}

//! REAPI Tree closure fixtures built with the vendored message types.

use super::parse_tree;
use crate::api::{Digest, Directory, DirectoryNode, FileNode, Tree};
use prost::Message;
use sha2::{Digest as _, Sha256};
use std::collections::HashSet;

type Key = ([u8; 32], u64);

fn key(bytes: &[u8]) -> Key {
    (Sha256::digest(bytes).into(), bytes.len() as u64)
}

fn digest(bytes: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn file(name: &str, contents: &[u8], executable: bool) -> FileNode {
    FileNode {
        name: name.to_owned(),
        digest: Some(digest(contents)),
        is_executable: executable,
        ..Default::default()
    }
}

fn folder(name: &str, child: &Directory) -> DirectoryNode {
    DirectoryNode {
        name: name.to_owned(),
        digest: Some(digest(&child.encode_to_vec())),
    }
}

fn tree(root: Directory, children: Vec<Directory>) -> Tree {
    Tree {
        root: Some(root),
        children,
    }
}

fn check_closure(encoded: &Tree, topologically_sorted: bool, files: &[Key], entries: usize) {
    let expected_root = key(&encoded.root.as_ref().unwrap().encode_to_vec());
    let parsed = parse_tree(&encoded.encode_to_vec(), topologically_sorted).unwrap();
    assert_eq!(parsed.root, expected_root);
    assert_eq!(parsed.files, files.iter().copied().collect::<HashSet<_>>());
    // Entries are file and directory names beneath the root. The root
    // contributes its identity, and each path through a shared child counts.
    assert_eq!(parsed.entries, entries);
}

#[test]
fn canonical_root_returns_its_wire_digest_and_unique_files() {
    let root = Directory {
        files: vec![
            file("empty", b"", false),
            file("program", b"contents", true),
            file("readme", b"contents", false),
        ],
        ..Default::default()
    };
    let canonical = tree(root, vec![]);
    for topologically_sorted in [false, true] {
        check_closure(
            &canonical,
            topologically_sorted,
            &[key(b""), key(b"contents")],
            3,
        );
    }
}

#[test]
fn explicit_empty_root_is_a_valid_closure() {
    let empty = tree(Directory::default(), vec![]);
    assert_eq!(empty.encode_to_vec(), [0x0a, 0]);
    for topologically_sorted in [false, true] {
        check_closure(&empty, topologically_sorted, &[], 0);
    }
}

#[test]
fn shared_nested_child_is_counted_at_both_paths() {
    let leaf = Directory {
        files: vec![file("leaf", b"shared", true)],
        ..Default::default()
    };
    let branch = Directory {
        files: vec![file("alias", b"shared", false)],
        directories: vec![folder("nested", &leaf)],
        ..Default::default()
    };
    let root = Directory {
        files: vec![file("top", b"root", false)],
        directories: vec![folder("left", &branch), folder("right", &branch)],
        ..Default::default()
    };
    let files = [key(b"root"), key(b"shared")];

    // Root has three entries. Both paths through branch add a file, a
    // directory edge and a leaf file, for nine entries total.
    let sorted = tree(root.clone(), vec![branch.clone(), leaf.clone()]);
    check_closure(&sorted, true, &files, 9);
    check_closure(&sorted, false, &files, 9);

    // The embedded bytes and references are unchanged. Only the claim
    // that parents precede children makes this order invalid.
    let unsorted = tree(root, vec![leaf, branch]);
    check_closure(&unsorted, false, &files, 9);
    assert!(parse_tree(&unsorted.encode_to_vec(), true).is_err());
}

#[test]
fn rejects_missing_child_and_correct_hash_with_wrong_size() {
    let leaf = Directory {
        files: vec![file("f", b"contents", false)],
        ..Default::default()
    };
    let branch = Directory {
        directories: vec![folder("leaf", &leaf)],
        ..Default::default()
    };
    let mut root = Directory {
        directories: vec![folder("branch", &branch)],
        ..Default::default()
    };
    let missing = tree(root.clone(), vec![branch.clone()]);
    let size = &mut root.directories[0].digest.as_mut().unwrap().size_bytes;
    *size += 1;
    let wrong_size = tree(root, vec![branch, leaf]);
    for encoded in [missing, wrong_size] {
        for topologically_sorted in [false, true] {
            assert!(parse_tree(&encoded.encode_to_vec(), topologically_sorted).is_err());
        }
    }
}

#[test]
fn rejects_an_unreachable_subgraph_even_when_its_edges_resolve() {
    let live = Directory {
        files: vec![file("live", b"visible", false)],
        ..Default::default()
    };
    let root = Directory {
        directories: vec![folder("visible", &live)],
        ..Default::default()
    };
    let orphan_leaf = Directory::default();
    let orphan = Directory {
        directories: vec![folder("dangling", &orphan_leaf)],
        ..Default::default()
    };
    let disconnected = tree(root, vec![live, orphan, orphan_leaf]);
    for topologically_sorted in [false, true] {
        assert!(parse_tree(&disconnected.encode_to_vec(), topologically_sorted).is_err());
    }
}

#[test]
fn rejects_duplicate_embedded_records_in_a_topological_tree() {
    let child = Directory::default();
    let root = Directory {
        directories: vec![folder("first", &child), folder("second", &child)],
        ..Default::default()
    };
    check_closure(&tree(root.clone(), vec![child.clone()]), true, &[], 2);
    let duplicate = tree(root, vec![child.clone(), child]);
    assert!(parse_tree(&duplicate.encode_to_vec(), true).is_err());
}

#[test]
fn rejects_duplicate_names_across_both_kinds_and_unsorted_lists() {
    let child = Directory::default();
    for (files, directories) in [
        (vec!["dup", "dup"], vec!["other"]),
        (vec!["other"], vec!["dup", "dup"]),
        (vec!["dup"], vec!["dup"]),
        (vec!["z", "a"], vec!["other"]),
        (vec!["other"], vec!["z", "a"]),
    ] {
        let root = Directory {
            files: files
                .into_iter()
                .enumerate()
                .map(|(i, name)| file(name, &[i as u8], false))
                .collect(),
            directories: directories
                .into_iter()
                .map(|name| folder(name, &child))
                .collect(),
            ..Default::default()
        };
        let encoded = tree(root, vec![child.clone()]).encode_to_vec();
        // In both modes all digest references can resolve. The names and
        // ordering themselves must cause refusal.
        assert!(parse_tree(&encoded, false).is_err());
        assert!(parse_tree(&encoded, true).is_err());
    }
}

#[test]
fn rejects_names_that_cannot_be_single_relative_path_components() {
    for name in ["", ".", "..", "/absolute", "nested/file", "nul\0name"] {
        let child = Directory::default();
        let roots = [
            (
                Directory {
                    files: vec![file(name, b"contents", false)],
                    ..Default::default()
                },
                vec![],
            ),
            (
                Directory {
                    directories: vec![folder(name, &child)],
                    ..Default::default()
                },
                vec![child],
            ),
        ];
        for (root, children) in roots {
            assert!(
                parse_tree(&tree(root, children).encode_to_vec(), false).is_err(),
                "{name:?}"
            );
        }
    }
}

#[test]
fn expanded_entries_are_bounded_independently_of_wire_counts_and_unique_files() {
    let mut root = Directory {
        files: vec![file("a", b"shared", false), file("b", b"shared", false)],
        ..Default::default()
    };
    let mut children = Vec::new();
    for _ in 0..10 {
        let parent = Directory {
            directories: vec![folder("left", &root), folder("right", &root)],
            ..Default::default()
        };
        children.push(root);
        root = parent;
    }
    children.reverse();

    // Each level doubles its subtree and adds two directory entries.
    // Starting with two files, ten levels reach 4 * 2^10 - 2 = 4094.
    // The wire still contains just 11 directory records and 24 nodes at
    // the limit, and every file resolves to the same digest.
    root.files = vec![file("a", b"shared", false), file("b", b"shared", false)];
    let mut exact = tree(root, children);
    check_closure(&exact, true, &[key(b"shared")], 4096);
    exact
        .root
        .as_mut()
        .unwrap()
        .files
        .push(file("c", b"shared", false));
    let over = exact.encode_to_vec();
    for topologically_sorted in [false, true] {
        assert!(parse_tree(&over, topologically_sorted).is_err());
    }
}

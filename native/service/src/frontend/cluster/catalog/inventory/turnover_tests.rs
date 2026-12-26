//! Test the retirement check against sealed action rows.
use super::*;
use crate::api::{ActionResult, Digest, OutputDirectory};
use prost::Message;
use tonic::Code;

pub(super) fn tree_row(edges: &[crate::action_record::Edge]) -> (Entry, u64) {
    let action = ActionResult {
        stdout_digest: Some(Digest {
            hash: "11".repeat(32),
            size_bytes: 7,
        }),
        output_directories: vec![OutputDirectory {
            path: "out".into(),
            tree_digest: Some(Digest {
                hash: "22".repeat(32),
                size_bytes: 41,
            }),
            ..Default::default()
        }],
        ..Default::default()
    };
    let payload = crate::action_record::encode_tree(&action.encode_to_vec(), edges).unwrap();
    let key = record::action_key([0xab; 32], 0);
    let value = record::seal_action(&key, &payload).unwrap();
    (
        Entry {
            key,
            value,
            created: 5,
            revision: 8,
            version: 2,
            lease: 0,
        },
        payload.len() as u64,
    )
}

const STDOUT: (Key, u64) = ([0x11; 32], 7);
const TREE: (Key, u64) = ([0x22; 32], 41);
const LEAF: (Key, u64) = ([0x33; 32], 19);

#[test]
fn protects_direct_and_stored_tree_edges_by_digest_and_size() {
    let (row, charged) = tree_row(&[STDOUT, TREE, LEAF]);
    let action = action_row(&row).unwrap();
    assert_eq!(action.charged_bytes as u64, charged);
    let unrelated = ([0x44; 32], 19, 3);
    for (key, size) in [STDOUT, TREE, LEAF] {
        let err =
            reject_referenced(&action.dependencies, &[unrelated, (key, size, 4)]).unwrap_err();
        let status = err.downcast_ref::<Status>().unwrap();
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert!(status.message().contains("referenced"));
        reject_referenced(&action.dependencies, &[unrelated, (key, size + 1, 4)]).unwrap();
    }
}

#[test]
fn corrupt_or_incomplete_closure_cannot_prove_absence() {
    let (missing_descriptor, _) = tree_row(&[STDOUT, LEAF]);
    let (oversized_edge, _) = tree_row(&[STDOUT, TREE, (LEAF.0, OBJECT_LIMIT as u64 + 1)]);
    let (mut bad_seal, _) = tree_row(&[STDOUT, TREE, LEAF]);
    bad_seal.value[1] ^= 1;
    for row in [missing_descriptor, oversized_edge, bad_seal] {
        assert!(action_row(&row).is_err());
    }
}

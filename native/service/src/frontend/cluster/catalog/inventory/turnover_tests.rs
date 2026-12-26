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
    let action = action_row(&row, OutputProfile::Standard).unwrap();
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
        assert!(action_row(&row, OutputProfile::Standard).is_err());
    }
}

#[tokio::test]
async fn skewed_walk_checks_all_buckets_and_finds_the_last_protected_leaf() {
    let total = 16_384_u64;
    for protected in [false, true] {
        let payload = if protected {
            let (row, _) = tree_row(&[STDOUT, TREE, LEAF]);
            record::open_action(&row.key, &row.value).unwrap().to_vec()
        } else {
            Vec::new()
        };
        let usage = record::Usage {
            actions: total,
            action_bytes: payload.len() as u64,
            ..Default::default()
        };
        let mut visited = 0;
        let mut ranges = 0;
        let mut fetched = 0;
        let mut requests = 0;
        let result = scan_actions(
            usage,
            1,
            OutputProfile::Standard,
            async |_, cursor: Option<&[u8]>| {
                requests += 1;
                if cursor.is_none() {
                    ranges += 1;
                }
                if ranges < 256 {
                    assert!(cursor.is_none());
                    return Ok((vec![], 0));
                }
                assert_eq!(ranges, 256);
                // All keys are in the last bucket. The final row alone
                // contains the nested leaf, with no direct output edge to it.
                if fetched > 0 {
                    let previous = record::action_key([0xff; 32], fetched - 1);
                    assert_eq!(cursor, Some(previous.as_slice()));
                }
                let remaining = total - fetched;
                let count = remaining.min(8);
                let rows = (fetched..fetched + count)
                    .map(|index| {
                        let key = record::action_key([0xff; 32], index);
                        let data = if index == total - 1 {
                            payload.as_slice()
                        } else {
                            b""
                        };
                        let value = record::seal_action(&key, data).unwrap();
                        Entry {
                            key,
                            value,
                            created: 5,
                            revision: 5,
                            version: 1,
                            lease: 0,
                        }
                    })
                    .collect();
                fetched += count;
                Ok((rows, remaining))
            },
            |dependencies| {
                visited += 1;
                reject_referenced(dependencies, &[(LEAF.0, LEAF.1, 9)])
            },
        )
        .await;
        if protected {
            assert_eq!(
                result.unwrap_err().downcast_ref::<Status>().unwrap().code(),
                Code::FailedPrecondition
            );
        } else {
            result.unwrap();
        }
        assert_eq!(visited, total);
        assert_eq!(requests, 2303);
    }
}

#[tokio::test]
async fn action_walk_rejects_missing_rows_and_changed_suffix_or_charge() {
    for (actions, bytes, mode) in [(0, 0, 0), (2, 0, 1), (9, 0, 2), (1, 1, 3), (1, 0, 4)] {
        let usage = record::Usage {
            actions,
            action_bytes: bytes,
            ..Default::default()
        };
        let mut requests = 0;
        let error = scan_actions(
            usage,
            1,
            OutputProfile::Standard,
            async |_, _: Option<&[u8]>| {
                requests += 1;
                let (rows, count, data) = match (mode, requests) {
                    (0, 1) => (1, 1, b"".as_slice()), // Unexpected row with zero usage.
                    (1, 1) => (1, 1, b"".as_slice()), // Missing row at completion.
                    (2, 1) => (8, 9, b"".as_slice()),
                    (2, 2) => (0, 0, b"".as_slice()), // Shrinking suffix is impossible.
                    (3, 1) => (1, 1, b"".as_slice()), // Charged payload absent.
                    (4, 1) => (1, 1, b"\x20\x07".as_slice()), // Charged payload exceeds usage.
                    _ => panic!("unexpected action page"),
                };
                let rows = (0..rows)
                    .map(|i| {
                        let key = record::action_key([7; 32], i);
                        let value = record::seal_action(&key, data).unwrap();
                        Entry {
                            key,
                            value,
                            created: 5,
                            revision: 5,
                            version: 1,
                            lease: 0,
                        }
                    })
                    .collect();
                Ok((rows, count))
            },
            |_| Ok(()),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.downcast_ref::<Status>().unwrap().code(),
            Code::DataLoss
        );
        assert_eq!(requests, if mode == 2 { 2 } else { 1 });
    }
}

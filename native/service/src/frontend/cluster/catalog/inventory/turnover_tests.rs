//! Test the retirement check against sealed action rows.
use super::*;
use crate::api::{ActionResult, Digest, ExecutedActionMetadata, OutputDirectory, OutputFile};
use prost::Message;
use std::collections::BTreeSet;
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

#[test]
fn tree_summary_preserves_encoded_lengths_and_closure() {
    let (row, charged) = tree_row(&[LEAF, STDOUT, TREE]);
    let (_, _, report) =
        summarize(Kind::Actions, &row, 1, &[0; 32], OutputProfile::Standard).unwrap();
    assert_eq!(charged, 287);
    assert_eq!(report["result_bytes"], "147");
    assert_eq!(report["charged_bytes"], "287");
    assert_eq!(report["record_bytes"], "320");
    assert_eq!(report["dependency_count"], 3);
    assert_eq!(report["dependency_bytes"], "67");
    assert_eq!(
        report["closure_sha256"],
        "b836026a3109ef168acd70201192a5fa32f83524a711f7ef78b594cdf841a729"
    );
    assert_eq!(pressure_row(&row, 1, 8).unwrap(), ([0xab; 32], 0, charged));
    assert_eq!(pressure_row(&row, 1, 7).unwrap_err().code(), Code::DataLoss);
}

#[tokio::test]
async fn census_distinguishes_invalid_wrapper_from_invalid_action() {
    let key = record::action_key([0xab; 32], 0);
    let wrapper = b"\0forge-action\xff";
    assert_eq!(
        record::seal_action(&key, wrapper).unwrap_err().code(),
        Code::InvalidArgument
    );
    let invalid_protobuf =
        crate::action_record::encode_tree(&[0x20], &[STDOUT, TREE, LEAF]).unwrap();
    let malformed_action = sealed_action(key, &invalid_protobuf);
    // Authenticate the malformed bytes without using the action writer,
    // which refuses them before they can reach the census.
    let mut malformed_wrapper = malformed_action.clone();
    malformed_wrapper.value = record::seal(&malformed_wrapper.key, wrapper);
    assert_eq!(
        record::open(&malformed_wrapper.key, &malformed_wrapper.value).unwrap(),
        wrapper
    );
    let (missing_descriptor, _) = tree_row(&[STDOUT, LEAF]);
    for (row, format_error) in [
        (malformed_wrapper, true),
        (malformed_action, false),
        (missing_descriptor, false),
    ] {
        let pressure_error = pressure_row(&row, 1, 8).unwrap_err();
        assert_eq!(pressure_error.code(), Code::DataLoss);
        assert_eq!(pressure_error.message(), "invalid inventory row");
        let usage = record::Usage {
            actions: 1,
            action_bytes: (row.value.len() - record::HEADER_LEN) as u64,
            ..Default::default()
        };
        let error = scan_actions(
            usage,
            1,
            OutputProfile::Standard,
            async |_, _| Ok((vec![row.clone()], 1)),
            |_| panic!("invalid row reached dependency visitor"),
        )
        .await
        .unwrap_err();
        if format_error {
            assert_scan_error(
                error,
                Code::DataLoss,
                "invalid stored catalog action payload",
            );
        } else {
            let error = error.downcast_ref::<std::io::Error>().unwrap();
            assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
            assert_eq!(error.to_string(), "invalid stored action");
        }
    }
}

const COMPACT_BYTES: u64 = 4 << 20;
const COMPACT_ROWS: usize = 64;
const TOTAL: u64 = 16_384;

fn inline_payload(worker_len: usize) -> Vec<u8> {
    ActionResult {
        execution_metadata: Some(ExecutedActionMetadata {
            worker: "w".repeat(worker_len),
            ..Default::default()
        }),
        ..Default::default()
    }
    .encode_to_vec()
}

fn sealed_action(key: Vec<u8>, payload: &[u8]) -> Entry {
    let value = record::seal_action(&key, payload).unwrap();
    Entry {
        key,
        value,
        created: 5,
        revision: 5,
        version: 1,
        lease: 0,
    }
}

fn file_row(size: u64) -> (Entry, record::Usage) {
    let payload = ActionResult {
        output_files: vec![
            OutputFile {
                path: "small".into(),
                digest: Some(Digest {
                    hash: "11".repeat(32),
                    size_bytes: 7,
                }),
                ..Default::default()
            },
            OutputFile {
                path: "large".into(),
                digest: Some(Digest {
                    hash: "33".repeat(32),
                    size_bytes: size as i64,
                }),
                ..Default::default()
            },
        ],
        ..Default::default()
    }
    .encode_to_vec();
    (
        sealed_action(record::action_key([0xab; 32], 0), &payload),
        record::Usage {
            actions: 1,
            action_bytes: payload.len() as u64,
            ..Default::default()
        },
    )
}

#[tokio::test]
async fn large_retirement_scan_protects_exact_small_and_large_references() {
    let size = LARGE_OBJECT_LIMIT as u64;
    let (row, usage) = file_row(size);
    let cases = [
        ([0x11; 32], 7, true),
        ([0x33; 32], size, true),
        ([0x33; 32], size - 1, false),
    ];
    for (key, size, protected) in cases {
        let cohort = [(key, size, 4)];
        validate_retirement_cohort(&cohort, OutputProfile::Large).unwrap();
        let result = scan_actions(
            usage,
            1,
            OutputProfile::Large,
            async |_, cursor: Option<&[u8]>| {
                assert!(cursor.is_none());
                Ok((vec![row.clone()], 1))
            },
            |edges| reject_referenced(edges, &cohort),
        )
        .await;
        if protected {
            assert_scan_error(
                result.unwrap_err(),
                Code::FailedPrecondition,
                "receipt is referenced by a stored action",
            );
        } else {
            result.unwrap();
        }
    }
    assert!(validate_retirement_cohort(&[([0x33; 32], size, 4)], OutputProfile::Standard).is_err());
    assert!(
        validate_retirement_cohort(&[([0x33; 32], size + 1, 4)], OutputProfile::Large).is_err()
    );
}

#[tokio::test]
async fn incompatible_or_corrupt_action_cannot_supply_retirement_evidence() {
    let (standard_overflow, standard_usage) = file_row(OBJECT_LIMIT as u64 + 1);
    let (large_overflow, large_usage) = file_row(LARGE_OBJECT_LIMIT as u64 + 1);
    let (mut corrupt, corrupt_usage) = file_row(LARGE_OBJECT_LIMIT as u64);
    corrupt.value[1] ^= 1;
    for (profile, row, usage) in [
        (OutputProfile::Standard, standard_overflow, standard_usage),
        (OutputProfile::Large, large_overflow, large_usage),
        (OutputProfile::Large, corrupt, corrupt_usage),
    ] {
        let result = scan_actions(
            usage,
            1,
            profile,
            async |_, cursor: Option<&[u8]>| {
                assert!(cursor.is_none());
                Ok((vec![row.clone()], 1))
            },
            |_| panic!("invalid action supplied retirement evidence"),
        )
        .await;
        assert!(result.is_err());
    }
}

fn assert_scan_error(error: Box<dyn Error>, code: Code, message: &str) {
    let status = error.downcast_ref::<Status>().expect("catalog scan status");
    assert_eq!(status.code(), code);
    assert_eq!(status.message(), message);
}

#[test]
fn historical_action_plan_uses_the_inclusive_compact_charge_cutoff() {
    for (actions, bytes, limit, buckets) in [
        (0, 0, COMPACT_ROWS, 1),
        (4096, COMPACT_BYTES, COMPACT_ROWS, 1),
        (4097, COMPACT_BYTES, COMPACT_ROWS, 16),
        (TOTAL, COMPACT_BYTES, COMPACT_ROWS, 16),
        (255, COMPACT_BYTES + 1, 8, 1),
        (256, COMPACT_BYTES + 1, 8, 16),
        (4096, COMPACT_BYTES + 1, 8, 16),
        (4097, COMPACT_BYTES + 1, 8, 256),
        (TOTAL, COMPACT_BYTES + 1, 8, 256),
    ] {
        let mut count = 0;
        for bucket in ActionBucket::all(actions, bytes) {
            assert_eq!(bucket.limit(), limit, "{actions} actions, {bytes} bytes");
            count += 1;
        }
        assert_eq!(count, buckets, "{actions} actions, {bytes} bytes");
    }
}

async fn walk(buckets: &[u64], limit: usize, inline_worker: usize, expected_requests: usize) {
    assert_eq!(buckets.iter().sum::<u64>(), TOTAL);
    let inline = inline_payload(inline_worker);
    let (tree, _) = tree_row(&[STDOUT, TREE, LEAF]);
    let tree = record::open_action(&tree.key, &tree.value).unwrap();
    for protected in [false, true] {
        let last = if protected { tree } else { inline.as_slice() };
        let usage = record::Usage {
            actions: TOTAL,
            action_bytes: (TOTAL - 1) * inline.len() as u64 + last.len() as u64,
            ..Default::default()
        };
        assert_eq!(usage.action_bytes <= COMPACT_BYTES, limit == COMPACT_ROWS);
        let mut ranges = 0;
        let mut fetched = 0;
        let mut range_start = 0;
        let mut visited = 0;
        let mut requests = 0;
        let result = scan_actions(
            usage,
            1,
            OutputProfile::Standard,
            async |bucket, cursor: Option<&[u8]>| {
                assert_eq!(bucket.limit(), limit);
                requests += 1;
                assert!(requests <= expected_requests);
                if cursor.is_none() {
                    ranges += 1;
                    range_start = fetched;
                }
                let remaining = buckets[ranges - 1] - (fetched - range_start);
                let high = (ranges * (256 / buckets.len()) - 1) as u8;
                let key = |index| record::action_key([high; 32], index);
                let (start, end) = bucket.bounds();
                assert!((start..end).contains(&key(fetched)));
                let previous = (fetched > range_start).then(|| key(fetched - 1));
                assert_eq!(cursor, previous.as_deref());
                let count = remaining.min(limit as u64);
                let rows = (fetched..fetched + count)
                    .map(|index| {
                        let payload = if index == TOTAL - 1 { last } else { &inline };
                        sealed_action(key(index), payload)
                    })
                    .collect();
                fetched += count;
                Ok((rows, remaining))
            },
            |dependencies| {
                visited += 1;
                // All earlier inline results are dependency-free; only the final
                // sealed Tree closure may supply the protected nested child.
                if protected && visited == TOTAL {
                    assert_eq!(
                        dependencies.iter().copied().collect::<BTreeSet<_>>(),
                        BTreeSet::from([STDOUT, TREE, LEAF])
                    );
                } else {
                    assert!(dependencies.is_empty());
                }
                reject_referenced(dependencies, &[(LEAF.0, LEAF.1, 9)])
            },
        )
        .await;
        if protected {
            assert_scan_error(
                result.unwrap_err(),
                Code::FailedPrecondition,
                "receipt is referenced by a stored action",
            );
        } else {
            result.unwrap();
        }
        assert_eq!(ranges, buckets.len());
        assert_eq!(fetched, TOTAL);
        assert_eq!(visited, TOTAL);
        assert_eq!(requests, expected_requests);
    }
}

#[tokio::test]
async fn skewed_walk_checks_all_buckets_and_finds_the_last_protected_leaf() {
    let mut legacy = [0; 256];
    legacy[255] = TOTAL;
    // 255 empty queries and 2,048 eight-row pages. Valid inline execution
    // metadata puts the sealed usage above the compact charge cutoff.
    walk(&legacy, 8, 256, 2303).await;

    let mut compact = [0; 16];
    compact[15] = TOTAL;
    // 15 empty queries and 256 full 64-row pages.
    walk(&compact, COMPACT_ROWS, 240, 271).await;
}

#[tokio::test]
async fn sparse_compact_walk_restarts_cursors_across_empty_ranges() {
    let mut sparse = [0; 16];
    sparse[0] = 65;
    sparse[6] = 1;
    sparse[15] = TOTAL - 66;
    // 13 empty queries and 2 + 1 + 255 nonempty pages.
    walk(&sparse, COMPACT_ROWS, 240, 271).await;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    Missing,
    Shrinking,
    Undersized,
    Oversized,
}

#[tokio::test]
async fn action_walk_rejects_missing_rows_and_changed_suffix_or_charge() {
    // The heavy fixture charges over 4 MiB while holding only eight
    // generated rows at once. The compact fixture needs two pages.
    for (limit, total, worker_len) in [(8_usize, 65_u64, 64 << 10), (COMPACT_ROWS, 65, 8)] {
        let payload = inline_payload(worker_len);
        for fault in [
            Fault::Missing,
            Fault::Shrinking,
            Fault::Undersized,
            Fault::Oversized,
        ] {
            let exact_charge = total * payload.len() as u64;
            let declared_charge = match fault {
                Fault::Undersized => exact_charge - 1,
                Fault::Oversized => exact_charge + 1,
                _ => exact_charge,
            };
            let usage = record::Usage {
                actions: total,
                action_bytes: declared_charge,
                ..Default::default()
            };
            assert_eq!(usage.action_bytes <= COMPACT_BYTES, limit == COMPACT_ROWS);
            let row_count = total - u64::from(fault == Fault::Missing);
            let key = |i| record::action_key([7; 32], i);
            let mut fetched = 0;
            let mut visited = 0;
            let mut requests = 0;
            let error = scan_actions(
                usage,
                1,
                OutputProfile::Standard,
                async |bucket, cursor: Option<&[u8]>| {
                    assert_eq!(bucket.limit(), limit);
                    requests += 1;
                    assert!(requests <= row_count.div_ceil(limit as u64));
                    let previous = (fetched > 0).then(|| key(fetched - 1));
                    assert_eq!(cursor, previous.as_deref());
                    // A correctly shaped page advertises a smaller historical
                    // suffix than the preceding page promised.
                    let remaining =
                        row_count - fetched - u64::from(fault == Fault::Shrinking && requests == 2);
                    let count = remaining.min(limit as u64);
                    let rows = (fetched..fetched + count)
                        .map(|index| sealed_action(key(index), &payload))
                        .collect();
                    fetched += count;
                    Ok((rows, remaining))
                },
                |dependencies| {
                    assert!(dependencies.is_empty());
                    visited += 1;
                    Ok(())
                },
            )
            .await
            .unwrap_err();
            let (message, expected_visited, expected_requests) = match fault {
                Fault::Missing => (
                    "action row count disagrees with the catalog cut",
                    row_count,
                    row_count.div_ceil(limit as u64),
                ),
                Fault::Shrinking => (
                    "action row count disagrees with the catalog cut",
                    limit as u64,
                    2,
                ),
                Fault::Undersized => (
                    "charged action bytes disagree with the catalog cut",
                    row_count - 1,
                    row_count.div_ceil(limit as u64),
                ),
                Fault::Oversized => (
                    "charged action bytes disagree with the catalog cut",
                    row_count,
                    row_count.div_ceil(limit as u64),
                ),
            };
            assert_scan_error(error, Code::DataLoss, message);
            assert_eq!(visited, expected_visited, "{limit} rows/page, {fault:?}");
            assert_eq!(requests, expected_requests, "{limit} rows/page, {fault:?}");
        }
    }
}

#[tokio::test]
async fn action_walk_rejects_a_row_outside_zero_usage() {
    let mut requests = 0;
    let error = scan_actions(
        record::Usage::default(),
        1,
        OutputProfile::Standard,
        async |bucket, cursor: Option<&[u8]>| {
            assert_eq!(bucket.limit(), COMPACT_ROWS);
            assert!(cursor.is_none());
            requests += 1;
            assert_eq!(requests, 1);
            Ok((vec![sealed_action(record::action_key([7; 32], 0), b"")], 1))
        },
        |_| panic!("inconsistent row count reached the action visitor"),
    )
    .await
    .unwrap_err();
    assert_scan_error(
        error,
        Code::DataLoss,
        "action row count disagrees with the catalog cut",
    );
    assert_eq!(requests, 1);
}

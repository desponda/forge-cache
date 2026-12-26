use super::*;
use sha2::{Digest as _, Sha256};
use tonic::Code;

// Declare logical sizes without creating any synthetic CAS payload.
const MIB: u64 = 1 << 20;

fn digest(id: u8, size: u64) -> api::Digest {
    api::Digest {
        hash: format!("{id:02x}").repeat(32),
        size_bytes: size as i64,
    }
}

fn file(id: u8, size: u64, path: &str) -> api::OutputFile {
    api::OutputFile {
        path: path.into(),
        digest: Some(digest(id, size)),
        ..Default::default()
    }
}

#[test]
fn flat_result_deduplicates_at_the_large_profile_limits() {
    let mut result = ActionResult {
        output_files: vec![
            file(1, 128 * MIB, "artifact"),
            file(1, 128 * MIB, "artifact-copy"),
            file(2, 64 * MIB, "sidecar"),
        ],
        ..Default::default()
    };
    assert_eq!(Closure::new(&result).unwrap_err().code(), Code::NotFound);
    let plan = Closure::with_profile(&result, OutputProfile::Large).unwrap();
    assert_eq!(
        plan.payloads().collect::<HashSet<_>>(),
        HashSet::from([([1; 32], 128 * MIB), ([2; 32], 64 * MIB)]),
    );

    let row = plan.encode(&result).unwrap();
    assert_eq!(
        row,
        result.encode_to_vec(),
        "retain the flat protobuf format"
    );
    assert!(stored_dependencies(&row).is_err());
    assert_eq!(
        stored_dependencies_with_profile(&row, OutputProfile::Large)
            .unwrap()
            .into_iter()
            .collect::<HashSet<_>>(),
        plan.payloads().collect::<HashSet<_>>()
    );
    let stored = Stored::decode(&row).unwrap();
    Closure::with_profile(&stored.result, OutputProfile::Large)
        .unwrap()
        .check(stored.edges.as_deref())
        .unwrap();

    result.output_files.push(file(3, 1, "overflow"));
    assert_eq!(
        Closure::with_profile(&result, OutputProfile::Large)
            .unwrap_err()
            .code(),
        Code::NotFound,
    );
    assert!(
        stored_dependencies_with_profile(&result.encode_to_vec(), OutputProfile::Large).is_err()
    );
    result.output_files = vec![file(1, 128 * MIB + 1, "oversize-file")];
    assert_eq!(
        Closure::with_profile(&result, OutputProfile::Large)
            .unwrap_err()
            .code(),
        Code::NotFound,
    );
}

#[test]
fn logs_keep_the_old_aggregate_limit_even_when_referenced_as_files() {
    let mut result = ActionResult {
        output_files: vec![file(1, 128 * MIB, "artifact"), file(2, 64 * MIB, "log")],
        stdout_digest: Some(digest(2, 64 * MIB)),
        stderr_digest: Some(digest(2, 64 * MIB)),
        ..Default::default()
    };
    let plan = Closure::with_profile(&result, OutputProfile::Large).unwrap();
    assert_eq!(plan.payloads().count(), 2);
    result.stdout_digest = Some(digest(1, 128 * MIB));
    result.stderr_digest = None;
    assert_eq!(
        Closure::with_profile(&result, OutputProfile::Large)
            .unwrap_err()
            .code(),
        Code::NotFound,
    );

    result.output_files.clear();
    result.stdout_digest = Some(digest(2, 32 * MIB));
    result.stderr_digest = Some(digest(3, 32 * MIB + 1));
    assert_eq!(Closure::new(&result).unwrap_err().code(), Code::NotFound);
    assert_eq!(
        Closure::with_profile(&result, OutputProfile::Large)
            .unwrap_err()
            .code(),
        Code::NotFound,
    );
    result.stderr_digest = Some(digest(3, 32 * MIB));
    assert!(Closure::new(&result).is_ok());
    assert!(Closure::with_profile(&result, OutputProfile::Large).is_ok());
}

fn directory_result(size: u64) -> (ActionResult, Edge, Vec<u8>) {
    let wire = api::Tree {
        root: Some(api::Directory {
            files: vec![api::FileNode {
                name: "nested".into(),
                digest: Some(digest(1, size)),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    }
    .encode_to_vec();
    let hash = Sha256::digest(&wire);
    let digest = format!("{hash:x}");
    let edge = (hash.into(), wire.len() as u64);
    let result = ActionResult {
        output_directories: vec![api::OutputDirectory {
            path: "tree".into(),
            tree_digest: Some(api::Digest {
                hash: digest,
                size_bytes: wire.len() as i64,
            }),
            ..Default::default()
        }],
        ..Default::default()
    };
    (result, edge, wire)
}

#[test]
fn nested_file_and_stored_tree_share_the_same_large_work_budget() {
    let (mut result, descriptor, wire) = directory_result(128 * MIB);
    let sidecar = 64 * MIB - descriptor.1;
    result.output_files.push(file(2, sidecar, "sidecar"));

    let mut standard = Closure::new(&result).unwrap();
    assert_eq!(
        standard.expand(descriptor, &wire).unwrap_err().code(),
        Code::ResourceExhausted
    );
    let mut large = Closure::with_profile(&result, OutputProfile::Large).unwrap();
    large.expand(descriptor, &wire).unwrap();
    let row = large.encode(&result).unwrap();
    let expected = HashSet::from([descriptor, ([1; 32], 128 * MIB), ([2; 32], sidecar)]);
    let stored = Stored::decode(&row).unwrap();
    large.check(stored.edges.as_deref()).unwrap();
    assert!(stored_dependencies(&row).is_err());
    assert_eq!(
        stored_dependencies_with_profile(&row, OutputProfile::Large)
            .unwrap()
            .into_iter()
            .collect::<HashSet<_>>(),
        expected,
    );

    result.output_files[0].digest = Some(digest(2, sidecar + 1));
    let mut large = Closure::with_profile(&result, OutputProfile::Large).unwrap();
    assert_eq!(
        large.expand(descriptor, &wire).unwrap_err().code(),
        Code::ResourceExhausted
    );
    let over_budget = crate::action_record::encode_tree(
        &result.encode_to_vec(),
        &[descriptor, ([1; 32], 128 * MIB), ([2; 32], sidecar + 1)],
    )
    .unwrap();
    assert!(stored_dependencies_with_profile(&over_budget, OutputProfile::Large).is_err());

    let (mut oversize, descriptor, wire) = directory_result(128 * MIB + 1);
    let mut large = Closure::with_profile(&oversize, OutputProfile::Large).unwrap();
    assert_eq!(
        large.expand(descriptor, &wire).unwrap_err().code(),
        Code::ResourceExhausted
    );
    let oversized_leaf = crate::action_record::encode_tree(
        &oversize.encode_to_vec(),
        &[descriptor, ([1; 32], 128 * MIB + 1)],
    )
    .unwrap();
    assert!(stored_dependencies_with_profile(&oversized_leaf, OutputProfile::Large).is_err());

    oversize.output_directories[0]
        .tree_digest
        .as_mut()
        .unwrap()
        .size_bytes = MIB as i64 + 1;
    assert_eq!(
        Closure::with_profile(&oversize, OutputProfile::Large)
            .unwrap_err()
            .code(),
        Code::ResourceExhausted,
    );
}

#[test]
fn typed_opt_in_does_not_relax_stored_metadata_or_inlining() {
    let mut result = ActionResult {
        output_files: vec![file(1, 128 * MIB, "artifact")],
        ..Default::default()
    };
    result.output_files[0].contents = vec![0];
    assert!(
        stored_dependencies_with_profile(&result.encode_to_vec(), OutputProfile::Large).is_err()
    );
    result.output_files[0].contents.clear();
    result.output_files[0].path = "a".repeat(ACTION_LIMIT);
    assert!(
        stored_dependencies_with_profile(&result.encode_to_vec(), OutputProfile::Large).is_err()
    );
}

use super::*;
use crate::runner::Scratch;
use std::{
    fs::{self, File},
    os::unix::fs::{MetadataExt, symlink},
};

const EXPECTED: [&str; 11] = [
    "retired",
    "b",
    "c",
    "d",
    "e",
    "f",
    "actions",
    "replacement",
    "g",
    "h",
    "i",
];

fn volume(root: &Path, name: &str, len: u64) {
    let dir = root.join(name);
    fs::create_dir(&dir).unwrap();
    // Apparent payload length can change without allocating any blocks.
    File::create(dir.join(SEGMENT))
        .unwrap()
        .set_len(len)
        .unwrap();
    fs::write(dir.join(INDEX), [0x5a_u8; 1024]).unwrap();
}

fn fresh_trial() -> Scratch {
    Scratch::new(&std::env::temp_dir()).unwrap()
}

#[test]
fn recovery_cost_samples_only_owned_files_and_keeps_retired_allocation() {
    let root = fresh_trial();
    let root = root.path();
    // Build output has intentionally similar filenames and a symlink.
    volume(root, "build-output", 500_000);
    symlink(root.join("build-output"), root.join("unrelated")).unwrap();
    let before = StorageCost::sample(root).unwrap();

    for (slot, name) in EXPECTED.into_iter().enumerate() {
        volume(root, name, 8192 * (slot as u64 + 1));
    }
    // Charge blocks on the retired volume as well as its apparent tail.
    let retired = root.join("retired");
    fs::write(retired.join(SEGMENT), [7; 8192]).unwrap();

    let exact_blocks =
        |dir: &Path, filename: &str| fs::metadata(dir.join(filename)).unwrap().blocks() * 512;
    let expected_segment: u64 = EXPECTED
        .iter()
        .map(|name| exact_blocks(&root.join(name), SEGMENT))
        .sum();
    let expected_index: u64 = EXPECTED
        .iter()
        .map(|name| exact_blocks(&root.join(name), INDEX))
        .sum();
    let after = StorageCost::sample(root).unwrap();
    let report: Value = serde_json::from_str(&after.physical_delta(&before).unwrap()).unwrap();
    assert_eq!(report["schema"], "forge-bazel-recovery-footprint-v1");
    assert!(report.get("device_write_bytes").unwrap().is_null());
    assert_eq!(report["before"]["volumes"], 0);
    assert_eq!(report["after"]["volumes"], 11);
    assert_eq!(report["delta"]["segment_apparent_bytes"], 540_672);
    assert_eq!(report["delta"]["segment_allocated_bytes"], expected_segment);
    assert_eq!(report["delta"]["index_allocated_bytes"], expected_index);
    assert_eq!(
        report["delta"]["total_allocated_bytes"],
        expected_segment + expected_index
    );
    assert_eq!(report["retired_volume"]["volumes"], 1);
    assert_eq!(report["retired_volume"]["segment_apparent_bytes"], 8192);
    assert_eq!(
        report["retired_volume"]["index_allocated_bytes"],
        exact_blocks(&retired, INDEX)
    );

    File::options()
        .write(true)
        .open(retired.join(SEGMENT))
        .unwrap()
        .set_len(0)
        .unwrap();
    let trimmed = StorageCost::sample(root).unwrap();
    let shrink: Value = serde_json::from_str(&trimmed.physical_delta(&after).unwrap()).unwrap();
    assert_eq!(shrink["delta"]["segment_apparent_bytes"], -8192);
}

#[test]
fn recovery_cost_refuses_missing_and_substituted_volumes() {
    let root = fresh_trial();
    let root = root.path();
    let initial = StorageCost::sample(root).unwrap();
    for name in EXPECTED[..10].iter().copied() {
        volume(root, name, 0);
    }
    let incomplete = StorageCost::sample(root).unwrap();
    assert!(incomplete.physical_delta(&initial).is_err());
    volume(root, "i", 0);
    let complete = StorageCost::sample(root).unwrap();

    fs::rename(root.join("retired"), root.join("old-copy")).unwrap();
    assert!(
        StorageCost::sample(root)
            .unwrap_err()
            .contains("missing cache volume")
    );
    symlink(root.join("old-copy"), root.join("retired")).unwrap();
    assert!(StorageCost::sample(root).is_err());
    fs::remove_file(root.join("retired")).unwrap();
    volume(root, "retired", 0);
    assert!(
        StorageCost::sample(root)
            .unwrap()
            .physical_delta(&complete)
            .is_err()
    );
}

#[test]
fn recovery_cost_refuses_incomplete_or_linked_cache_files() {
    let root = fresh_trial();
    let root = root.path();
    volume(root, "retired", 1);
    let index = root.join("retired").join(INDEX);
    let original = root.join("original-index");
    fs::rename(&index, &original).unwrap();
    assert!(StorageCost::sample(root).is_err());
    symlink(&original, &index).unwrap();
    assert!(StorageCost::sample(root).is_err());
    fs::remove_file(&index).unwrap();
    fs::hard_link(&original, &index).unwrap();
    assert!(StorageCost::sample(root).is_err());
    fs::remove_file(original).unwrap();
    assert!(StorageCost::sample(root).is_ok());
    fs::write(root.join("retired/index.large.v1.redb"), []).unwrap();
    assert!(StorageCost::sample(root).is_err());
}

use super::*;
use crate::cas_dir::Dir;
use std::{fs, os::unix::fs::symlink};

const ADDED: &str = "19102=0505050505050505050505050505050505050505050505050505050505050505";

fn map() -> Layout {
    Layout {
        digest: [1; 32],
        blobs: vec![(19101, [2; 32])],
        actions: vec![(19201, [3; 32]), (19202, [4; 32])],
    }
}

#[test]
fn prepare_runs_with_shared_guards_but_activation_waits_for_each() {
    let scratch = Dir::new();
    let root = scratch.0.join("growth");
    let map = map();
    State::create(&map, &root).unwrap();
    assert!(State::create(&map, &root).is_err());
    let state = State::open(&map, &root).unwrap();
    let other = State::open(&map, &root).unwrap();
    assert_eq!(state.phase(&map).unwrap(), Phase::Base);

    let first = state.share().unwrap();
    let second = state.share().unwrap();
    let manifest = super::super::encode(&map, ADDED).unwrap();
    let stage = decode(&map, &manifest).unwrap();
    other.prepare(&map, &manifest).unwrap();
    assert!(other.prepare(&map, &manifest).is_err());
    assert_eq!(state.phase(&map).unwrap(), Phase::Prepared(stage.clone()));

    assert!(other.activate(&map, stage.id).is_err());
    drop(first);
    assert!(other.activate(&map, stage.id).is_err());
    drop(second);
    assert!(other.activate(&map, [0; 32]).is_err());
    assert!(!root.join(ACTIVE).exists());
    other.activate(&map, stage.id).unwrap();
    assert!(other.activate(&map, stage.id).is_err());
    assert_eq!(fs::read(root.join(STAGE)).unwrap(), manifest);
    let reopened = State::open(&map, &root).unwrap();
    assert_eq!(reopened.phase(&map).unwrap(), Phase::Active(stage));
}

#[test]
fn phases_refuse_orphan_activation_and_preserve_interrupted_staging() {
    let scratch = Dir::new();
    let root = scratch.0.join("growth");
    let map = map();
    State::create(&map, &root).unwrap();
    let state = State::open(&map, &root).unwrap();
    let pending = root.join(".stage.pending");
    fs::write(&pending, b"incomplete writer").unwrap();
    let manifest = super::super::encode(&map, ADDED).unwrap();

    assert_eq!(state.phase(&map).unwrap(), Phase::Base);
    assert!(state.prepare(&map, &manifest).is_err());
    assert_eq!(fs::read(&pending).unwrap(), b"incomplete writer");
    assert!(!root.join(STAGE).exists());
    fs::write(root.join(ACTIVE), seal(map.digest, Some([1; 32]))).unwrap();
    assert!(state.phase(&map).is_err());
    assert_eq!(fs::read(&pending).unwrap(), b"incomplete writer");
}

#[test]
fn refuses_foreign_layout_record_aliases_and_root_substitution() {
    let scratch = Dir::new();
    let root = scratch.0.join("growth");
    let mut map = map();
    State::create(&map, &root).unwrap();
    let state = State::open(&map, &root).unwrap();

    map.digest = [9; 32];
    assert!(State::open(&map, &root).is_err());
    assert!(state.phase(&map).is_err());
    map.digest = [1; 32];

    let stage = root.join(STAGE);
    symlink(root.join(IDENTITY), &stage).unwrap();
    assert!(state.phase(&map).is_err());
    fs::remove_file(&stage).unwrap();
    fs::hard_link(root.join(IDENTITY), &stage).unwrap();
    assert!(state.phase(&map).is_err());
    fs::remove_file(&stage).unwrap();
    fs::write(&stage, vec![0; MAX_RECORD + 1]).unwrap();
    assert!(state.phase(&map).is_err());
    fs::remove_file(&stage).unwrap();

    let old = scratch.0.join("original");
    fs::rename(&root, &old).unwrap();
    State::create(&map, &root).unwrap();
    assert!(state.check().is_err());
    assert!(state.share().is_err());
    assert!(state.phase(&map).is_err());
}

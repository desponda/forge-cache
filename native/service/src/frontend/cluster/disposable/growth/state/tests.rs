use super::super::Identity;
use super::*;
use crate::cas_dir::Dir;
use std::{fs, os::unix::fs::symlink};

const ADDED: &str = "19102=0505050505050505050505050505050505050505050505050505050505050505";

fn map() -> Layout {
    Layout {
        profile: crate::frontend::cluster::disposable::layout::Profile::Standard,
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

    assert!(other.activate(&map, stage.id, &[]).is_err());
    drop(first);
    assert!(other.activate(&map, stage.id, &[]).is_err());
    drop(second);
    assert!(other.activate(&map, [0; 32], &[]).is_err());
    assert!(!root.join(ACTIVE).exists());
    other.activate(&map, stage.id, &[]).unwrap();
    assert!(other.activate(&map, stage.id, &[]).is_err());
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

fn member(n: u8) -> Identity {
    Identity {
        local: [n; 32],
        count: 2,
    }
}

#[test]
fn a_missing_or_replaced_fleet_binding_cannot_reopen_as_a_local_root() {
    let scratch = Dir::new();
    let root = scratch.0.join("fleet");
    let map = map();
    let roster = format!("{},{}", "11".repeat(32), "22".repeat(32));
    let identity = member(0x11);
    State::create_member(&map, &root, &identity).unwrap();
    assert!(State::open(&map, &root).is_err());
    let digest = State::bind(&map, &root, &roster).unwrap();
    assert_eq!(State::bind(&map, &root, &roster).unwrap(), digest);
    let other = format!("{},{}", "11".repeat(32), "33".repeat(32));
    assert!(State::bind(&map, &root, &other).is_err());
    let state = State::open(&map, &root).unwrap();
    assert_eq!(state.fleet().unwrap().digest, digest);
    let serving = state.share().unwrap();
    assert_eq!(State::bind(&map, &root, &roster).unwrap(), digest);
    drop(serving);
    let stage = state.plan(&map, ADDED).unwrap();
    let id = state.decode_stage(&map, &stage).unwrap().id;
    state.prepare(&map, &stage).unwrap();
    assert!(state.activate(&map, id, &[]).is_err());
    assert!(matches!(state.phase(&map).unwrap(), Phase::Prepared(_)));

    let inconsistent = Fleet::bind(map.digest, &identity, &other).unwrap();
    fs::write(root.join(MEMBERS), inconsistent.encode(map.digest)).unwrap();
    assert!(state.phase(&map).is_err());
    assert!(
        State::open(&map, &root)
            .and_then(|s| s.phase(&map))
            .is_err()
    );
    fs::remove_file(root.join(MEMBERS)).unwrap();
    assert!(State::open(&map, &root).is_err());
}

#[test]
fn different_fleets_with_the_same_owner_map_cannot_exchange_stages() {
    let scratch = Dir::new();
    let map = map();
    let bind = |name: &str, n| {
        let root = scratch.0.join(name);
        let roster = format!("{},{}", format!("{n:02x}").repeat(32), "99".repeat(32));
        State::create_member(&map, &root, &member(n)).unwrap();
        State::bind(&map, &root, &roster).unwrap();
        State::open(&map, &root).unwrap()
    };
    let first = bind("a", 4);
    let other = bind("b", 6);
    let a = first.plan(&map, ADDED).unwrap();
    let b = other.plan(&map, ADDED).unwrap();
    assert_ne!(a, b);
    assert_ne!(
        first.decode_stage(&map, &a).unwrap().id,
        other.decode_stage(&map, &b).unwrap().id
    );
    assert!(other.prepare(&map, &a).is_err());
    let local = super::super::manifest::encode(&map, ADDED).unwrap();
    assert!(first.prepare(&map, &local).is_err());
    assert_eq!(first.phase(&map).unwrap(), Phase::Base);
    assert_eq!(other.phase(&map).unwrap(), Phase::Base);
}

#[test]
fn rolling_bind_resumes_an_interrupted_membership_write() {
    let scratch = Dir::new();
    let root = scratch.0.join("rolling");
    let map = map();
    let roster = format!("{},{}", "11".repeat(32), "22".repeat(32));
    let other = format!("{},{}", "11".repeat(32), "33".repeat(32));
    State::create_rolling(&map, &root, &member(0x11)).unwrap();
    let digest = State::bind(&map, &root, &roster).unwrap();
    let genesis = fs::read(root.join("head")).unwrap();
    let members = fs::read(root.join(MEMBERS)).unwrap();
    for pending in [b"".as_slice(), &members[..10], &members] {
        fs::rename(root.join(MEMBERS), root.join(".members.pending")).unwrap();
        fs::write(root.join(".members.pending"), pending).unwrap();
        assert!(State::open(&map, &root).is_err());
        assert!(State::bind(&map, &root, &other).is_err());
        assert_eq!(fs::read(root.join(".members.pending")).unwrap(), pending);
        assert_eq!(State::bind(&map, &root, &roster).unwrap(), digest);
        assert_eq!(fs::read(root.join(MEMBERS)).unwrap(), members);
        assert_eq!(fs::read(root.join("head")).unwrap(), genesis);
        assert_eq!(
            State::open(&map, &root).unwrap().current(&map).unwrap().0,
            super::super::rolling::Epoch::initial(&map)
        );
    }
}

use super::*;
use crate::cas_dir::Dir;
use rustix::fs::{CWD, mkfifoat};
use std::{fs, os::unix::fs::symlink, sync::mpsc, thread, time::Duration};

fn fixture(groups: usize) -> Config {
    Config {
        cluster_id: 1555,
        member_ids: [8003, 8001, 8002],
        endpoints: [23792, 23790, 23791],
        groups: (0..groups as u16)
            .map(|group| [41003, 41001, 41002].map(|port| port + group * 3))
            .collect(),
        two_copy: false,
        striped: false,
        members: Members {
            large: false,
            ids: (1..=(groups * 3) as u8).map(|id| [id; 32]).collect(),
            generation: 1,
            added: Vec::new(),
        },
    }
}

#[test]
fn canonical_round_trip_preserves_endpoint_pairs_and_owner_pin_order() {
    let dir = Dir::new();
    for groups in [1, 2, 4, 8] {
        for (two_copy, striped) in [(false, false), (true, false), (false, true), (true, true)] {
            let path = dir.0.join(format!("catalog-{groups}-{two_copy}-{striped}"));
            let mut config = fixture(groups);
            config.two_copy = two_copy;
            config.striped = striped;
            let bytes = config.encode().unwrap();
            assert!(bytes.len() <= 4096);
            config.save(&path).unwrap();
            assert_eq!(fs::read(&path).unwrap(), bytes);
            let loaded = Config::load(&path).unwrap();
            assert_eq!(loaded.cluster_id, config.cluster_id);
            assert_eq!(loaded.member_ids, config.member_ids);
            assert_eq!(loaded.endpoints, config.endpoints);
            assert_eq!(loaded.groups, config.groups);
            assert_eq!(loaded.two_copy, two_copy);
            assert_eq!(loaded.striped, striped);
            assert!(!loaded.members.large);
            assert_eq!(loaded.members.ids, config.members.ids);
            assert_eq!(loaded.members.generation, 1);
            assert!(loaded.members.added.is_empty());
            assert_eq!(loaded.encode().unwrap(), bytes);
            assert!(loaded.validate(0).is_ok());
            assert!(loaded.validate(31000).is_ok());
            assert!(loaded.validate(23790).is_err());
            assert!(loaded.validate(41001).is_err());
        }
    }
}

#[test]
fn two_copy_mode_changes_only_the_magic_and_checksum_and_pins_a_distinct_fingerprint() {
    let mut config = fixture(1);
    let strict = config.encode().unwrap();
    config.two_copy = true;
    let two_copy = config.encode().unwrap();
    let tag = b"forge-catalog-config-2a\0";
    let end = strict.len() - 32;
    assert_eq!(two_copy.len(), strict.len());
    assert_eq!(&two_copy[..tag.len()], tag);
    assert_eq!(&two_copy[tag.len()..end], &strict[tag.len()..end]);
    assert_eq!(
        format!("{:x}", Sha256::digest(&two_copy)),
        "ab396d5438dcf127299df64e08420806aea865a860831213f39fcc8b013ed31c"
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(&strict)),
        "98e859bc86992429d85054c1506b77a898d623d774595879f09bd0daad40152d"
    );

    let mut flipped = strict;
    flipped[..tag.len()].copy_from_slice(tag);
    assert!(Config::decode(&flipped).is_err());
}

#[test]
fn striped_bootstraps_have_distinct_wire_bytes_and_reject_cross_profile_routes() {
    use super::super::routes::Routes;

    let [strict, two_copy, striped, striped_two_copy] =
        [(false, false), (true, false), (false, true), (true, true)].map(|(two_copy, striped)| {
            let mut config = fixture(1);
            config.two_copy = two_copy;
            config.striped = striped;
            config
        });
    let profiles = [strict, two_copy, striped, striped_two_copy];
    let bytes = profiles.each_ref().map(|config| config.encode().unwrap());
    let stripe_goldens = [
        (
            b"forge-catalog-config-1S\0",
            "63921b1702391de468fce23eae5b4b5a78ad77a39961d1af20997f6ae7140343",
        ),
        (
            b"forge-catalog-config-2S\0",
            "45403a23bb6d4876678aa141d92221f9fd644560971075c4efb15e7189a231ce",
        ),
    ];
    for (i, (tag, checksum)) in stripe_goldens.into_iter().enumerate() {
        let (legacy, stripe) = (&bytes[i], &bytes[i + 2]);
        let end = legacy.len() - 32;
        assert_eq!(stripe.len(), legacy.len());
        assert_eq!(&stripe[..tag.len()], tag);
        assert_eq!(&stripe[tag.len()..end], &legacy[tag.len()..end]);
        assert_eq!(format!("{:x}", Sha256::digest(stripe)), checksum);

        let mut relabelled = legacy.clone();
        relabelled[..tag.len()].copy_from_slice(tag);
        assert!(Config::decode(&relabelled).is_err());
    }
    for (expected, config) in profiles.iter().enumerate() {
        for (observed, bootstrap) in bytes.iter().enumerate() {
            assert_eq!(
                Routes::decode(config, bootstrap, 0).is_ok(),
                expected == observed,
                "expected profile {expected}, observed profile {observed}"
            );
        }
    }
}

#[test]
fn striped_encoding_rejects_large_profiles_before_creating_a_file() {
    let dir = Dir::new();
    let path = dir.0.join("catalog");
    for two_copy in [false, true] {
        let mut bad = fixture(1);
        bad.striped = true;
        bad.two_copy = two_copy;
        bad.members.large = true;
        assert!(bad.validate(0).is_err());
        let error = bad.save(&path).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(!path.exists());
    }
}

#[test]
fn v1_file_matches_the_golden_body_and_checksum() {
    let bytes = fixture(1).encode().unwrap();
    let mut expected = b"forge-catalog-config-v1\0".to_vec();
    expected.extend([19, 6, 0, 0, 0, 0, 0, 0]);
    expected.extend([1, 0, 0, 0, 0, 0, 0, 0]);
    expected.extend([67, 31, 0, 0, 0, 0, 0, 0, 240, 92]);
    expected.extend([65, 31, 0, 0, 0, 0, 0, 0, 238, 92]);
    expected.extend([66, 31, 0, 0, 0, 0, 0, 0, 239, 92]);
    expected.push(1);
    expected.extend([43, 160]);
    expected.extend([1; 32]);
    expected.extend([41, 160]);
    expected.extend([2; 32]);
    expected.extend([42, 160]);
    expected.extend([3; 32]);
    assert_eq!(&bytes[..expected.len()], expected);
    let checksum = bytes[expected.len()..]
        .iter()
        .fold(String::new(), |mut hex, byte| {
            use std::fmt::Write;
            write!(hex, "{byte:02x}").unwrap();
            hex
        });
    assert_eq!(
        checksum,
        "4e98fb1785a3531ae514338cd8dcdb2ac556d8f39273764955138ff1114f9afc"
    );
}

#[test]
fn rejects_invalid_policy_and_duplicates_before_saving() {
    let mut bad = fixture(1);
    bad.cluster_id = 0;
    assert!(bad.encode().is_err());

    for member_ids in [[0, 2, 3], [1, 2, 1]] {
        let mut bad = fixture(1);
        bad.member_ids = member_ids;
        assert!(bad.encode().is_err());
    }
    for endpoints in [
        [0, 24001, 24002],
        [24000, 24001, 24000],
        [24000, 41001, 24002],
    ] {
        let mut bad = fixture(1);
        bad.endpoints = endpoints;
        assert!(bad.encode().is_err());
    }
    for groups in [0, 3, 5, 6, 7, 9] {
        assert!(fixture(groups).encode().is_err());
    }
    let mut bad = fixture(2);
    bad.groups[1][1] = bad.groups[0][2];
    assert!(bad.encode().is_err());
    let mut bad = fixture(2);
    bad.groups[1][1] = 0;
    assert!(bad.encode().is_err());
    let mut bad = fixture(2);
    bad.members.ids[4] = bad.members.ids[0];
    assert!(bad.encode().is_err());
    let mut bad = fixture(1);
    bad.members.ids[0] = [0; 32];
    assert!(bad.encode().is_err());
    let mut bad = fixture(1);
    bad.members.ids.pop();
    assert!(bad.encode().is_err());
    let mut bad = fixture(1);
    bad.members.generation = 2;
    assert!(bad.encode().is_err());
    bad.members.generation = 1;
    bad.members.added.push(([42001, 42002, 42003], 1));
    assert!(bad.encode().is_err());

    let dir = Dir::new();
    let path = dir.0.join("invalid");
    assert!(bad.save(&path).is_err());
    assert!(!path.exists());
}

fn seal(mut body: Vec<u8>) -> Vec<u8> {
    let digest = Sha256::digest(&body);
    body.extend(digest);
    body
}

#[test]
fn rejects_torn_frames_bad_digests_and_checksum_valid_invalid_records() {
    for (two_copy, striped) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut config = fixture(2);
        config.two_copy = two_copy;
        config.striped = striped;
        check_malformed_frames(&config.encode().unwrap());
    }
}

fn check_malformed_frames(bytes: &[u8]) {
    for length in 0..bytes.len() {
        assert!(
            Config::decode(&bytes[..length]).is_err(),
            "prefix of {length} bytes"
        );
    }
    let mut damaged = bytes.to_vec();
    damaged[32] ^= 1;
    assert!(Config::decode(&damaged).is_err());
    assert!(Config::decode(&[0; 4097]).is_err());
    let body = &bytes[..bytes.len() - 32];
    let count = MAGIC.len() + 16 + 30;
    for (offset, value) in [
        (0, b'F'),               // Unknown magic.
        (MAGIC.len() - 2, b'2'), // Mislabelled policy tag.
        (MAGIC.len() - 1, b'1'), // Missing magic terminator.
        (MAGIC.len() + 8, 2),    // Unsupported generation.
        (count, 3),              // Unsupported shard count.
        (count, 1),              // Plausible count with extra records.
        (count, 8),              // Plausible count missing records.
    ] {
        let mut malformed = body.to_vec();
        malformed[offset] = value;
        assert!(Config::decode(&seal(malformed)).is_err());
    }
    let mut extra = body.to_vec();
    extra.push(0);
    assert!(Config::decode(&seal(extra)).is_err());

    let mut duplicate = body.to_vec();
    let first_pin = count + 1 + 2;
    let second_pin = first_pin + 34;
    duplicate.copy_within(first_pin..first_pin + 32, second_pin);
    assert!(Config::decode(&seal(duplicate)).is_err());
}

#[test]
fn never_clobbers_a_valid_file_or_repairs_a_torn_creation() {
    let dir = Dir::new();
    let path = dir.0.join("catalog");
    let config = fixture(1);
    config.save(&path).unwrap();
    let original = fs::read(&path).unwrap();
    let mut other_mode = config.clone();
    other_mode.two_copy = true;
    assert_eq!(
        other_mode.save(&path).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    let mut striped = config.clone();
    striped.striped = true;
    assert_eq!(
        striped.save(&path).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(
        fixture(2).save(&path).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(
        config.save(&path).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(fs::read(&path).unwrap(), original);

    let torn = dir.0.join("torn");
    fs::write(&torn, &original[..original.len() / 2]).unwrap();
    assert!(Config::load(&torn).is_err());
    assert_eq!(
        config.save(&torn).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(fs::read(torn).unwrap(), original[..original.len() / 2]);

    let oversized = dir.0.join("oversized");
    fs::write(&oversized, [0; 4097]).unwrap();
    assert!(Config::load(&oversized).is_err());
}

#[test]
fn refuses_nonregular_files_without_waiting_for_a_fifo_writer() {
    let dir = Dir::new();
    let target = dir.0.join("catalog");
    let config = fixture(1);
    config.save(&target).unwrap();
    let symlink_path = dir.0.join("link");
    symlink(&target, &symlink_path).unwrap();
    let fifo = dir.0.join("fifo");
    mkfifoat(CWD, &fifo, Mode::RUSR | Mode::WUSR).unwrap();
    for path in [&dir.0, &symlink_path, &fifo] {
        let path = path.clone();
        let (tx, rx) = mpsc::sync_channel(1);
        let worker = thread::spawn(move || tx.send(Config::load(&path).is_err()).unwrap());
        assert!(
            rx.recv_timeout(Duration::from_secs(3))
                .expect("nonregular load blocked")
        );
        worker.join().unwrap();
    }
    assert_eq!(
        config.save(&symlink_path).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(fs::read(&target).unwrap(), config.encode().unwrap());
}

#[test]
fn concurrent_creators_allow_only_one_complete_configuration() {
    let dir = Dir::new();
    let path = dir.0.join("catalog");
    let gate = std::sync::Barrier::new(2);
    let first = fixture(1);
    let second = fixture(2);
    thread::scope(|scope| {
        let a = scope.spawn(|| {
            gate.wait();
            first.save(&path)
        });
        let b = scope.spawn(|| {
            gate.wait();
            second.save(&path)
        });
        let a = a.join().unwrap();
        let b = b.join().unwrap();
        let winner = match (a, b) {
            (Ok(()), Err(error)) if error.kind() == io::ErrorKind::AlreadyExists => &first,
            (Err(error), Ok(())) if error.kind() == io::ErrorKind::AlreadyExists => &second,
            other => panic!("unexpected create results: {other:?}"),
        };
        assert_eq!(
            Config::load(&path).unwrap().encode().unwrap(),
            winner.encode().unwrap()
        );
    });
}

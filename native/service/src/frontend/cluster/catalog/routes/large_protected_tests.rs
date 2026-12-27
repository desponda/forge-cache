use super::{Candidate, Routes};
use crate::frontend::cluster::catalog::config::large_tests::large_config;
use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT};
use sha2::{Digest, Sha256};

const V3: &[u8] = b"forge-catalog-routes-v3\0";
const V4: &[u8] = b"forge-catalog-routes-v4\0";
const V5: &[u8] = b"forge-catalog-routes-v5\0";
const PORTS: [u16; 3] = [42003, 42001, 42002];
const PINS: [[u8; 32]; 3] = [[31; 32], [32; 32], [33; 32]];
const SMALL: Candidate = ([1; 32], OBJECT_LIMIT as u64, 31);
const LARGE: Candidate = ([2; 32], LARGE_OBJECT_LIMIT as u64, 32);

fn seal(mut bytes: Vec<u8>) -> Vec<u8> {
    let checksum = Sha256::digest(&bytes);
    bytes.extend(checksum);
    bytes
}

// Build literal envelopes without using the route encoder under test.
fn lifecycle(magic: &[u8], nested: &[u8], serial: u64, marked: &[Candidate]) -> Vec<u8> {
    let mut bytes = magic.to_vec();
    bytes.extend(serial.to_le_bytes());
    bytes.push(u8::try_from(marked.len()).unwrap());
    bytes.extend(u16::try_from(nested.len()).unwrap().to_le_bytes());
    for (digest, size, created) in marked {
        bytes.extend(digest);
        bytes.extend(size.to_le_bytes());
        bytes.extend(created.to_le_bytes());
    }
    bytes.extend(nested);
    seal(bytes)
}

fn placement(base: &[u8], current: &[u8], next: &[u8]) -> Vec<u8> {
    let mut bytes = b"forge-catalog-routes-v1\0".to_vec();
    bytes.extend(Sha256::digest(base));
    bytes.extend(u16::try_from(current.len()).unwrap().to_le_bytes());
    bytes.extend(u16::try_from(next.len()).unwrap().to_le_bytes());
    bytes.extend(0u64.to_le_bytes());
    bytes.extend(current);
    bytes.extend(next);
    seal(bytes)
}

#[test]
fn v5_preserves_legacy_profile_bytes_and_the_exact_mark_limits() {
    let config = large_config(1);
    let bootstrap = config.encode().unwrap();
    let initial = Routes::decode(&config, &bootstrap, 0).unwrap();
    assert_eq!(initial.encode(&config).unwrap(), bootstrap);
    assert_eq!(initial.serial(), 0);
    assert!(!initial.protected_turnover());
    assert!(initial.enable_turnover().is_err());

    let protected_bytes = lifecycle(V5, &bootstrap, 1, &[]);
    let protected = Routes::decode(&config, &protected_bytes, 0).unwrap();
    assert!(protected.protected_turnover());
    assert_eq!(protected.current, config.members);
    assert_eq!(protected.serial(), 1);
    assert_eq!(protected.version().unwrap(), 2);
    assert!(protected.follows(&initial));
    assert!(!initial.follows(&protected));
    assert_eq!(protected.encode(&config).unwrap(), protected_bytes);

    let marked = protected.mark_turnover(vec![SMALL, LARGE]).unwrap();
    let marked_bytes = lifecycle(V5, &bootstrap, 2, &[SMALL, LARGE]);
    assert_eq!(marked.encode(&config).unwrap(), marked_bytes);
    let marked = Routes::decode(&config, &marked_bytes, 0).unwrap();
    assert_eq!(marked.marked(), &[SMALL, LARGE]);
    assert_eq!(marked.version().unwrap(), 3);
    assert!(marked.follows(&protected));

    let at_cap: Vec<Candidate> = (1..=16).map(|id| ([id; 32], 1, i64::from(id))).collect();
    assert!(protected.mark_turnover(at_cap.clone()).is_ok());
    let exact_cap = lifecycle(V5, &bootstrap, 2, &at_cap);
    assert_eq!(
        Routes::decode(&config, &exact_cap, 0).unwrap().marked(),
        at_cap.as_slice()
    );
    let mut over_cap = at_cap;
    over_cap.push(([17; 32], 1, 17));
    for invalid in [
        vec![([2; 32], 0, 32)],
        vec![([2; 32], LARGE.1 + 1, 32)],
        vec![([2; 32], LARGE.1, 0)],
        vec![([2; 32], LARGE.1, -1)],
        vec![LARGE, SMALL],
        vec![LARGE, LARGE],
        over_cap,
    ] {
        assert!(protected.mark_turnover(invalid.clone()).is_err());
        let bytes = lifecycle(V5, &bootstrap, 2, &invalid);
        assert!(Routes::decode(&config, &bytes, 0).is_err());
    }
}

#[test]
fn v5_refuses_resealed_envelopes_with_wrong_profile_or_generation() {
    let config = large_config(1);
    let bootstrap = config.encode().unwrap();
    let mut standard = config.clone();
    standard.members.large = false;
    let standard_bytes = standard.encode().unwrap();

    // The legacy formats retain their original profile boundaries.
    assert!(Routes::decode(&standard, &lifecycle(V3, &standard_bytes, 1, &[]), 0).is_ok());
    assert!(Routes::decode(&standard, &lifecycle(V4, &standard_bytes, 1, &[]), 0).is_ok());
    for magic in [V3, V4] {
        assert!(Routes::decode(&config, &lifecycle(magic, &bootstrap, 8, &[]), 0).is_err());
    }
    assert!(Routes::decode(&standard, &lifecycle(V5, &standard_bytes, 1, &[]), 0).is_err());
    standard.two_copy = false;
    let strict_bytes = standard.encode().unwrap();
    assert!(Routes::decode(&standard, &strict_bytes, 0).is_ok());
    assert!(Routes::decode(&standard, &lifecycle(V5, &strict_bytes, 1, &[]), 0).is_err());

    let initial = Routes::decode(&config, &bootstrap, 0).unwrap();
    let prepared = initial.begin(&config, PORTS, PINS, 7).unwrap();
    let current = initial.current.encode(&config.groups).unwrap();
    let mut next = prepared.next.unwrap();
    let valid_next = next.encode(&config.groups).unwrap();
    let valid_placement = placement(&bootstrap, &current, &valid_next);
    assert!(Routes::decode(&config, &lifecycle(V5, &valid_placement, 2, &[]), 0).is_ok());
    assert!(Routes::decode(&config, &lifecycle(V5, &valid_placement, 2, &[LARGE]), 0).is_err());

    next.large = false;
    let wrong_profile = next.encode(&config.groups).unwrap();
    let mixed = placement(&bootstrap, &current, &wrong_profile);
    // Both outer seals and the base fingerprint are valid. The pending member
    // record is sealed against the standard profile.
    assert!(Routes::decode(&config, &lifecycle(V5, &mixed, 2, &[]), 0).is_err());

    // Both member records are individually valid at generation two. Together
    // they describe a prepare that cannot succeed the committed generation.
    let wrong_generation = placement(&bootstrap, &valid_next, &valid_next);
    assert!(Routes::decode(&config, &lifecycle(V5, &wrong_generation, 2, &[]), 0).is_err());

    let nested_lifecycle = lifecycle(V5, &bootstrap, 1, &[]);
    for invalid in [
        lifecycle(V5, &nested_lifecycle, 2, &[]),
        lifecycle(V5, &bootstrap, 0, &[]),
        lifecycle(V5, &bootstrap, 1, &[LARGE]),
        lifecycle(V5, &bootstrap, i64::MAX as u64, &[]),
    ] {
        assert!(Routes::decode(&config, &invalid, 0).is_err());
    }
}

#[test]
fn v5_requires_clear_and_remark_across_growth_and_rejects_old_epochs() {
    let config = large_config(1);
    let bootstrap = config.encode().unwrap();
    let initial = Routes::decode(&config, &bootstrap, 0).unwrap();
    let reopen = |routes: &Routes| {
        let bytes = routes.encode(&config).unwrap();
        assert!(bytes.starts_with(V5));
        let decoded = Routes::decode(&config, &bytes, 0).unwrap();
        assert!(decoded.protected_turnover());
        decoded
    };

    let protected = Routes::decode(&config, &lifecycle(V5, &bootstrap, 1, &[]), 0).unwrap();
    let mark = reopen(&protected.mark_turnover(vec![LARGE]).unwrap());
    assert!(mark.begin(&config, PORTS, PINS, 7).is_err());
    assert!(
        mark.begin_replacement(&config, 0, config.members.ids[0], PINS[0])
            .is_err()
    );
    assert!(mark.mark_turnover(vec![SMALL]).is_err());
    let cleared = reopen(&mark.clear_turnover().unwrap());
    let prepared = reopen(&cleared.begin(&config, PORTS, PINS, 7).unwrap());
    let aborted = reopen(&prepared.abort().unwrap());
    let retried = reopen(&aborted.begin(&config, PORTS, PINS, 7).unwrap());
    let grown = reopen(&retried.finish().unwrap());
    for (previous, next) in [
        (&mark, &cleared),
        (&cleared, &prepared),
        (&prepared, &aborted),
        (&aborted, &retried),
        (&retried, &grown),
    ] {
        assert_eq!(next.version().unwrap(), previous.version().unwrap() + 1);
        assert!(next.follows(previous));
        assert!(!previous.follows(next));
        assert_eq!(next.serial(), 3);
    }
    assert!(prepared.mark_turnover(vec![LARGE]).is_err());
    assert_eq!(grown.current.generation, 2);
    assert_eq!(grown.current.added, vec![(PORTS, 7)]);
    assert_eq!(
        grown.current.ids,
        [config.members.ids.as_slice(), &PINS].concat()
    );
    assert!(grown.follows(&mark));

    let fresh = reopen(&grown.mark_turnover(vec![SMALL]).unwrap());
    assert_eq!(fresh.serial(), 4);
    assert!(fresh.follows(&grown));
    assert!(fresh.follows(&mark)); // Skipped the clear and the placement transitions.
    assert!(!mark.follows(&fresh));
    // Same numeric route version as "cleared", but a different mark cannot
    // consume just one serial after the old mark.
    let direct_remark =
        Routes::decode(&config, &lifecycle(V5, &bootstrap, 3, &[SMALL]), 0).unwrap();
    assert!(!direct_remark.follows(&mark));
    let unchanged_serial =
        Routes::decode(&config, &lifecycle(V5, &bootstrap, 2, &[SMALL]), 0).unwrap();
    assert!(!unchanged_serial.follows(&mark));

    let old_grown = initial
        .begin(&config, PORTS, PINS, 7)
        .unwrap()
        .finish()
        .unwrap();
    let old_grown_bytes = old_grown.encode(&config).unwrap();
    let stale = Routes::decode(&config, &old_grown_bytes, 0).unwrap();
    assert!(stale.version().unwrap() > protected.version().unwrap());
    assert!(!stale.follows(&protected));
    // A valid mark in the grown placement still needs two lifecycle steps
    // after an older mark: clear it and create a new cohort.
    for serial in [2, 3] {
        let bytes = lifecycle(V5, &old_grown_bytes, serial, &[LARGE]);
        assert!(!Routes::decode(&config, &bytes, 0).unwrap().follows(&mark));
    }
    let renewed = lifecycle(V5, &old_grown_bytes, 4, &[LARGE]);
    assert!(Routes::decode(&config, &renewed, 0).unwrap().follows(&mark));
}

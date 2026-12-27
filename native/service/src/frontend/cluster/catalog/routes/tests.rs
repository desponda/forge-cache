use super::*;

fn fixture(groups: usize) -> Config {
    Config {
        cluster_id: 1000,
        member_ids: [2001, 2002, 2003],
        endpoints: [21001, 21002, 21003],
        groups: (0..groups)
            .map(|index| [22001, 22002, 22003].map(|port| port + 3 * index as u16))
            .collect(),
        two_copy: false,
        striped: false,
        members: Members {
            large: false,
            ids: (1..=groups * 3).map(|index| [index as u8; 32]).collect(),
            generation: 1,
            added: Vec::new(),
        },
    }
}

const FIRST: Ports = [23001, 23002, 23003];
const SECOND: Ports = [24001, 24002, 24003];
const PINS_A: [[u8; 32]; 3] = [[31; 32], [32; 32], [33; 32]];
const PINS_B: [[u8; 32]; 3] = [[41; 32], [42; 32], [43; 32]];

fn initial(base: &Config) -> Routes {
    Routes::initial(base)
}

fn rechecksum(bytes: &mut Vec<u8>) {
    bytes.truncate(bytes.len() - DIGEST_BYTES);
    let checksum = Sha256::digest(bytes.as_slice());
    bytes.extend(checksum);
}

// Bypass the outer codec's semantic checks while retaining canonical nested
// membership records and a valid checksum.
fn frame(base: &Config, routes: &Routes) -> Vec<u8> {
    let current = routes.current.encode(&base.groups).unwrap();
    let next = routes
        .next
        .as_ref()
        .map(|members| members.encode(&base.groups).unwrap())
        .unwrap_or_default();
    let mut out = MAGIC.to_vec();
    out.extend(Sha256::digest(base.encode().unwrap()));
    out.extend((current.len() as u16).to_le_bytes());
    out.extend((next.len() as u16).to_le_bytes());
    out.extend(routes.aborts.to_le_bytes());
    out.extend(current);
    out.extend(next);
    let checksum = Sha256::digest(&out);
    out.extend(checksum);
    out
}

#[test]
fn initial_steady_state_is_the_exact_existing_config() {
    for groups in [1, 2, 4, 8] {
        let base = fixture(groups);
        let original = base.encode().unwrap();
        assert_eq!(initial(&base).encode(&base).unwrap(), original);
        let routes = Routes::decode(&base, &original, 20000).unwrap();
        assert_eq!(routes.current.ids, base.members.ids);
        assert_eq!(routes.current.generation, 1);
        assert!(routes.current.added.is_empty());
        assert!(routes.next.is_none());
        assert!(routes.finish().is_err());
    }
    let base = fixture(1);
    assert!(Routes::decode(&base, &frame(&base, &initial(&base)), 0).is_err());
}

#[test]
fn each_policy_pins_bootstrap_and_expanded_routes() {
    let strict = fixture(1);
    let mut two_copy = strict.clone();
    two_copy.two_copy = true;
    for (base, other) in [(&strict, &two_copy), (&two_copy, &strict)] {
        let bootstrap = base.encode().unwrap();
        assert_eq!(initial(base).encode(base).unwrap(), bootstrap);
        assert!(Routes::decode(other, &bootstrap, 0).is_err());

        let pending = initial(base).begin(base, FIRST, PINS_A, 1).unwrap();
        let active = pending.finish().unwrap();
        let aborted = pending.abort().unwrap();
        for routes in [pending, active, aborted] {
            let bytes = routes.encode(base).unwrap();
            assert_eq!(bytes, frame(base, &routes));
            let loaded = Routes::decode(base, &bytes, 0).unwrap();
            assert_eq!(loaded.encode(base).unwrap(), bytes);
            assert!(Routes::decode(other, &bytes, 0).is_err());
        }
    }

    let mut pending = initial(&two_copy)
        .begin(&two_copy, FIRST, PINS_A, 1)
        .unwrap();
    pending.next.as_mut().unwrap().ids[0] = [99; 32];
    assert!(pending.encode(&two_copy).is_err());
    assert!(Routes::decode(&two_copy, &frame(&two_copy, &pending), 0).is_err());
}

#[test]
fn successive_prepare_and_finish_preserve_every_prior_owner_and_weight() {
    let base = fixture(1);
    let first = initial(&base).begin(&base, FIRST, PINS_A, 256).unwrap();
    let bytes = first.encode(&base).unwrap();
    assert_eq!(&bytes[..MAGIC.len()], MAGIC);
    assert_eq!(
        &bytes[MAGIC.len()..MAGIC.len() + DIGEST_BYTES],
        &Sha256::digest(base.encode().unwrap())[..]
    );

    let prepared = Routes::decode(&base, &bytes, 20000).unwrap();
    assert_eq!(prepared.current.generation, 1);
    assert_eq!(prepared.next.as_ref().unwrap().added, [(FIRST, 256)]);
    assert_eq!(prepared.encode(&base).unwrap(), bytes);
    assert!(prepared.begin(&base, SECOND, PINS_B, 2).is_err());

    let committed = prepared.finish().unwrap();
    let bytes = committed.encode(&base).unwrap();
    let reopened = Routes::decode(&base, &bytes, 20000).unwrap();
    assert_eq!(reopened.current.generation, 2);
    assert!(reopened.next.is_none());
    let prepared = reopened.begin(&base, SECOND, PINS_B, 2).unwrap();
    let bytes = prepared.encode(&base).unwrap();
    let final_routes = Routes::decode(&base, &bytes, 20000)
        .unwrap()
        .finish()
        .unwrap();
    assert_eq!(final_routes.current.generation, 3);
    assert_eq!(final_routes.current.added, [(FIRST, 256), (SECOND, 2)]);
    let expected_pins: Vec<_> = base
        .members
        .ids
        .iter()
        .copied()
        .chain(PINS_A)
        .chain(PINS_B)
        .collect();
    assert_eq!(final_routes.current.ids, expected_pins);
    let bytes = final_routes.encode(&base).unwrap();
    assert_eq!(
        Routes::decode(&base, &bytes, 20000)
            .unwrap()
            .encode(&base)
            .unwrap(),
        bytes
    );
}

#[test]
fn rejects_bad_outer_frames_and_other_base_configs() {
    let base = fixture(1);
    let routes = initial(&base).begin(&base, FIRST, PINS_A, 1).unwrap();
    let bytes = routes.encode(&base).unwrap();
    for cut in 0..bytes.len() {
        assert!(
            Routes::decode(&base, &bytes[..cut], 20000).is_err(),
            "cut at {cut}"
        );
    }
    assert!(Routes::decode(&base, &vec![0; MAX_BYTES + 1], 0).is_err());

    let mut other = fixture(1);
    other.cluster_id += 1;
    assert!(Routes::decode(&other, &bytes, 0).is_err());
    assert!(Routes::decode(&other, &base.encode().unwrap(), 0).is_err());

    let mut corrupt = bytes.clone();
    corrupt[HEADER_BYTES] ^= 1;
    assert!(Routes::decode(&base, &corrupt, 0).is_err());
    // Recomputing the outer checksum cannot hide a damaged nested member record.
    rechecksum(&mut corrupt);
    assert!(Routes::decode(&base, &corrupt, 0).is_err());

    for (offset, replacement) in [
        (0, b'x'),
        (HEADER_BYTES - 9, 0xff),
        (HEADER_BYTES - 11, 0xff),
    ] {
        let mut corrupt = bytes.clone();
        corrupt[offset] = replacement;
        rechecksum(&mut corrupt);
        assert!(Routes::decode(&base, &corrupt, 0).is_err());
    }
    let mut trailing = bytes;
    trailing.insert(trailing.len() - DIGEST_BYTES, 0);
    rechecksum(&mut trailing);
    assert!(Routes::decode(&base, &trailing, 0).is_err());
}

#[test]
fn rejects_replacement_skipped_generation_and_rewritten_history() {
    let base = fixture(1);
    let committed = initial(&base)
        .begin(&base, FIRST, PINS_A, 1)
        .unwrap()
        .finish()
        .unwrap();
    let prepare = || committed.begin(&base, SECOND, PINS_B, 2).unwrap();
    let mut invalid_base = prepare();
    invalid_base.current.ids[0] = [99; 32];
    assert!(invalid_base.encode(&base).is_err());
    assert!(Routes::decode(&base, &frame(&base, &invalid_base), 0).is_err());

    let mut skipped = prepare();
    skipped.next.as_mut().unwrap().generation += 1;
    assert!(skipped.encode(&base).is_err());
    assert!(skipped.finish().is_err());
    assert!(Routes::decode(&base, &frame(&base, &skipped), 0).is_err());

    let mut history = prepare();
    history.next.as_mut().unwrap().added[0].1 = 2;
    assert!(history.encode(&base).is_err());
    assert!(history.finish().is_err());
    assert!(Routes::decode(&base, &frame(&base, &history), 0).is_err());

    let mut replaced = prepare();
    replaced.next.as_mut().unwrap().ids[3] = [99; 32];
    assert!(replaced.encode(&base).is_err());
    assert!(replaced.finish().is_err());
    assert!(Routes::decode(&base, &frame(&base, &replaced), 0).is_err());
}

#[test]
fn rejects_collisions_and_capacity_overruns() {
    let full = fixture(8);
    assert!(initial(&full).begin(&full, FIRST, PINS_A, 1).is_err());
    let base = fixture(1);
    let initial = initial(&base);
    for (ports, pins, weight) in [
        ([0, 23002, 23003], PINS_A, 1),
        ([23001, 23001, 23003], PINS_A, 1),
        ([22001, 23002, 23003], PINS_A, 1),
        ([21001, 23002, 23003], PINS_A, 1),
        (FIRST, [[0; 32], PINS_A[1], PINS_A[2]], 1),
        (FIRST, [[1; 32], PINS_A[1], PINS_A[2]], 1),
        (FIRST, [PINS_A[1], PINS_A[1], PINS_A[2]], 1),
        (FIRST, PINS_A, 0),
        (FIRST, PINS_A, 257),
    ] {
        assert!(initial.begin(&base, ports, pins, weight).is_err());
    }
    let prepared = initial.begin(&base, FIRST, PINS_A, 1).unwrap();
    assert!(Routes::decode(&base, &prepared.encode(&base).unwrap(), FIRST[0]).is_err());
    let committed = prepared.finish().unwrap();
    let bytes = committed.encode(&base).unwrap();
    assert!(Routes::decode(&base, &bytes, FIRST[0]).is_err());
    assert!(Routes::decode(&base, &bytes, base.endpoints[0]).is_err());
    assert!(Routes::decode(&base, &bytes, base.groups[0][0]).is_err());
}

mod replacement;

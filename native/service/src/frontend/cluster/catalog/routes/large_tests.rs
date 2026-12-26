use super::*;
use crate::frontend::cluster::catalog::config::large_tests::large_config;

const APPEND_PORTS: Ports = [42001, 42002, 42003];
const APPEND_PINS: [[u8; 32]; 3] = [[31; 32], [32; 32], [33; 32]];

#[test]
fn unexpanded_large_bootstrap_remains_exact_and_disjoint() {
    for groups in [1, 2] {
        let base = large_config(groups);
        let bytes = base.encode().unwrap();
        let routes = Routes::decode(&base, &bytes, 0).unwrap();
        assert_eq!(routes.current, base.members);
        assert_eq!((routes.state(), routes.version().unwrap()), ("active", 1));
        assert_eq!(routes.encode(&base).unwrap(), bytes);
        assert!(Routes::decode(&base, &bytes, base.groups[0][0]).is_err());

        let mut standard = base.clone();
        standard.members.large = false;
        assert!(Routes::decode(&standard, &bytes, 0).is_err());
        assert!(Routes::decode(&base, &standard.encode().unwrap(), 0).is_err());
        assert!(routes.encode(&standard).is_err());
        assert!(Routes::initial(&standard).encode(&base).is_err());
    }
}

#[test]
fn large_route_history_preserves_bootstrap_through_abort_and_multiple_appends() {
    for groups in [1, 2] {
        let base = large_config(groups);
        let initial = Routes::initial(&base);
        let prepared = initial.begin(&base, APPEND_PORTS, APPEND_PINS, 2).unwrap();
        let aborted = prepared.abort().unwrap();
        let retry = aborted.begin(&base, APPEND_PORTS, APPEND_PINS, 2).unwrap();
        let committed = retry.finish().unwrap();
        let second = committed
            .begin(
                &base,
                [43003, 43001, 43002],
                [[41; 32], [42; 32], [43; 32]],
                8,
            )
            .unwrap();
        let expanded = second.finish().unwrap();

        assert_eq!(aborted.current, base.members);
        assert_eq!(
            committed.current.ids,
            [base.members.ids.as_slice(), &APPEND_PINS].concat()
        );
        assert_eq!(
            expanded.current.added,
            [(APPEND_PORTS, 2), ([43003, 43001, 43002], 8)]
        );
        assert_ne!(
            prepared.encode(&base).unwrap(),
            retry.encode(&base).unwrap()
        );
        let mut previous = initial;
        for (routes, state, version, generation) in [
            (prepared, "copying", 2, 1),
            (aborted, "active", 3, 1),
            (retry, "copying", 4, 1),
            (committed, "active", 5, 2),
            (second, "copying", 6, 2),
            (expanded, "active", 7, 3),
        ] {
            let bytes = routes.encode(&base).unwrap();
            assert!(bytes.starts_with(MAGIC));
            let decoded = Routes::decode(&base, &bytes, 0).unwrap();
            assert_eq!(decoded.state(), state);
            assert_eq!(decoded.version().unwrap(), version);
            assert_eq!(decoded.current.generation, generation);
            assert_eq!(decoded.current, routes.current);
            assert_eq!(decoded.next, routes.next);
            assert_eq!(decoded.encode(&base).unwrap(), bytes);
            assert!(decoded.follows(&previous));
            previous = decoded;
        }
    }
}

#[test]
fn large_routes_reject_pin_substitution_and_unsupported_mutations() {
    let base = large_config(1);
    let routes = Routes::initial(&base);
    let prepared = routes.begin(&base, APPEND_PORTS, APPEND_PINS, 2).unwrap();
    assert!(Routes::decode(&base, &prepared.encode(&base).unwrap(), APPEND_PORTS[2]).is_err());
    let mut wrong_next = prepared.clone();
    wrong_next.next.as_mut().unwrap().ids[0] = [44; 32];
    assert!(wrong_next.encode(&base).is_err());

    for active in [routes.clone(), prepared.finish().unwrap()] {
        assert!(
            active
                .begin_replacement(&base, 0, base.members.ids[0], [44; 32])
                .is_err()
        );
        assert!(active.enable_turnover().is_err());

        let mut substituted = active;
        substituted.current.ids[0] = [44; 32];
        assert!(substituted.encode(&base).is_err());
    }
    assert!(routes.begin(&base, APPEND_PORTS, [[1; 32]; 3], 2).is_err());
    assert!(
        routes
            .begin(&base, [base.endpoints[0], 42002, 42003], APPEND_PINS, 2)
            .is_err()
    );
    assert!(
        routes
            .begin(&base, [base.groups[0][0], 42002, 42003], APPEND_PINS, 2)
            .is_err()
    );
}

fn prepared_frame(base: &Config, current_large: bool, next_large: bool) -> Vec<u8> {
    let mut current = base.members.clone();
    current.large = current_large;
    let mut next = current.clone();
    next.large = next_large;
    next.generation += 1;
    next.added.push((APPEND_PORTS, 2));
    next.ids.extend(APPEND_PINS);
    let current = current.encode(&base.groups).unwrap();
    let next = next.encode(&base.groups).unwrap();
    let mut bytes = b"forge-catalog-routes-v1\0".to_vec();
    bytes.extend(Sha256::digest(base.encode().unwrap()));
    bytes.extend((current.len() as u16).to_le_bytes());
    bytes.extend((next.len() as u16).to_le_bytes());
    bytes.extend(0u64.to_le_bytes());
    bytes.extend(current);
    bytes.extend(next);
    let checksum = Sha256::digest(&bytes);
    bytes.extend(checksum);
    bytes
}

#[test]
fn only_matching_profile_prepares_pass_with_valid_outer_seals() {
    let base = large_config(1);
    let mut standard = base.clone();
    standard.members.large = false;
    assert!(Routes::decode(&standard, &prepared_frame(&standard, false, false), 0).is_ok());
    for (current, next) in [(false, true), (true, false), (true, true)] {
        assert!(Routes::decode(&standard, &prepared_frame(&standard, current, next), 0).is_err());
    }
    assert!(Routes::decode(&base, &prepared_frame(&base, true, true), 0).is_ok());
    for (current, next) in [(false, false), (false, true), (true, false)] {
        assert!(Routes::decode(&base, &prepared_frame(&base, current, next), 0).is_err());
    }
    let replacement = Routes::initial(&standard)
        .begin_replacement(&standard, 0, standard.members.ids[0], APPEND_PINS[0])
        .unwrap();
    let mut replaced = replacement.encode(&standard).unwrap();
    assert!(Routes::decode(&standard, &replaced, 0).is_ok());
    let fingerprint = b"forge-catalog-routes-v2\0".len();
    replaced[fingerprint..fingerprint + 32]
        .copy_from_slice(&Sha256::digest(base.encode().unwrap()));
    replaced.truncate(replaced.len() - 32);
    let checksum = Sha256::digest(&replaced);
    replaced.extend(checksum);
    assert!(Routes::decode(&base, &replaced, 0).is_err());

    // Wrap the exact large bootstrap with an otherwise valid serial-only V3.
    let nested = base.encode().unwrap();
    let mut wrapped = b"forge-catalog-routes-v3\0".to_vec();
    wrapped.extend(1u64.to_le_bytes());
    wrapped.push(0);
    wrapped.extend((nested.len() as u16).to_le_bytes());
    wrapped.extend(nested);
    let checksum = Sha256::digest(&wrapped);
    wrapped.extend(checksum);
    assert!(Routes::decode(&base, &wrapped, 0).is_err());
}

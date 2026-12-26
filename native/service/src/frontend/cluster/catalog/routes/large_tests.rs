use super::*;
use crate::frontend::cluster::catalog::config::large_tests::large_config;

const APPEND_PORTS: Ports = [42001, 42002, 42003];
const APPEND_PINS: [[u8; 32]; 3] = [[31; 32], [32; 32], [33; 32]];

#[test]
fn only_the_exact_bootstrap_of_a_large_catalog_is_a_supported_route() {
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
fn large_routes_cannot_encode_roster_changes_turnover_or_replacement() {
    let base = large_config(1);
    let routes = Routes::initial(&base);
    assert!(routes.begin(&base, APPEND_PORTS, APPEND_PINS, 2).is_err());
    assert!(
        routes
            .begin_replacement(&base, 0, base.members.ids[0], APPEND_PINS[0])
            .is_err()
    );
    assert!(routes.enable_turnover().is_err());

    let mut changed = routes.clone();
    changed.current.ids[0] = APPEND_PINS[0];
    assert!(changed.encode(&base).is_err());
    let mut aborted = routes;
    aborted.aborts = 1;
    assert!(aborted.encode(&base).is_err());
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
fn even_resealed_prepares_and_turnover_envelopes_fail_closed() {
    let base = large_config(1);
    let mut standard = base.clone();
    standard.members.large = false;
    assert!(Routes::decode(&standard, &prepared_frame(&standard, false, false), 0).is_ok());
    for (current, next) in [(false, true), (true, false), (true, true)] {
        assert!(Routes::decode(&standard, &prepared_frame(&standard, current, next), 0).is_err());
    }
    for (current, next) in [(false, false), (false, true), (true, false), (true, true)] {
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

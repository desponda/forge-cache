use super::*;

const REPLACEMENT: [u8; 32] = [51; 32];
const LATER: [u8; 32] = [52; 32];

fn two_copy(groups: usize) -> Config {
    let mut config = fixture(groups);
    config.two_copy = true;
    config
}

fn reopen(base: &Config, routes: &Routes) -> Routes {
    let bytes = routes.encode(base).unwrap();
    let loaded = Routes::decode(base, &bytes, 20000).unwrap();
    assert_eq!(loaded.encode(base).unwrap(), bytes);
    loaded
}

#[test]
fn installs_the_new_pin_immediately_and_completes_without_a_second_change() {
    let base = two_copy(2);
    let start = initial(&base);
    let lost = start.current.ids[4];

    let replacing = start
        .begin_replacement(&base, 4, lost, REPLACEMENT)
        .unwrap();
    assert_eq!(replacing.rebuilding(), Some(4));
    assert!(replacing.has_replacements());
    assert_eq!(replacing.version().unwrap(), 2);
    assert_eq!(replacing.current.generation, 2);
    assert!(replacing.next.is_none());
    assert!(replacing.follows(&start));
    assert!(!start.follows(&replacing));
    assert!(replacing.begin(&base, FIRST, PINS_A, 256).is_err());
    assert!(
        replacing
            .begin_replacement(&base, 0, base.members.ids[0], LATER)
            .is_err()
    );
    assert!(replacing.abort().is_err());

    let replacing = reopen(&base, &replacing);
    let active = reopen(&base, &replacing.finish_replacement().unwrap());
    assert_eq!(active.rebuilding(), None);
    assert_eq!(active.version().unwrap(), 3);
    assert_eq!(active.current.generation, 2);
    assert!(active.follows(&replacing));
    assert!(active.follows(&start));
    assert!(!replacing.follows(&active));
    assert!(active.finish_replacement().is_err());

    let mut expected = base.members.ids.clone();
    expected[4] = REPLACEMENT;
    assert_eq!(active.current.ids, expected);
    assert_eq!(active.current.ports(&base.groups).unwrap(), base.groups);
    assert_eq!(
        active.current.placements(&base.groups).unwrap()[0].buckets(),
        base.members.placements(&base.groups).unwrap()[0].buckets(),
    );
}

#[test]
fn cold_and_skipped_routes_preserve_append_and_replacement_lineage() {
    let base = two_copy(2);
    let start = initial(&base);
    let prepared = start.begin(&base, FIRST, PINS_A, 256).unwrap();
    let grown = prepared.finish().unwrap();
    let replacing = grown
        .begin_replacement(&base, 7, PINS_A[1], REPLACEMENT)
        .unwrap();
    let rebuilt = replacing.finish_replacement().unwrap();
    let second = rebuilt.begin(&base, SECOND, PINS_B, 2).unwrap();
    let aborted = second.abort().unwrap();
    let next = aborted
        .begin(&base, SECOND, PINS_B, 2)
        .unwrap()
        .finish()
        .unwrap();
    let last = reopen(
        &base,
        &next.begin_replacement(&base, 0, [1; 32], LATER).unwrap(),
    );
    assert_eq!(last.version().unwrap(), 10);
    assert_eq!(last.current.generation, 5);
    assert_eq!(last.current.added, [(FIRST, 256), (SECOND, 2)]);
    assert_eq!(last.current.ids[7], REPLACEMENT);
    assert_eq!(last.current.ids[0], LATER);
    for prior in [
        &start, &prepared, &grown, &replacing, &rebuilt, &second, &aborted, &next,
    ] {
        assert!(last.follows(prior), "version {}", prior.version().unwrap());
    }

    let forged_prior = start.begin(&base, FIRST, PINS_B, 256).unwrap();
    assert!(!replacing.follows(&forged_prior));
    let competing = start.begin_replacement(&base, 0, [1; 32], LATER).unwrap();
    assert!(!last.follows(&competing));
    let wrong_order = reopen(
        &base,
        &competing
            .finish_replacement()
            .unwrap()
            .begin(&base, FIRST, PINS_A, 256)
            .unwrap()
            .finish()
            .unwrap(),
    );
    assert!(!wrong_order.follows(&prepared));
}

#[test]
fn refuses_wrong_old_pin_strict_policy_and_reuse_across_append() {
    let base = two_copy(2);
    let active = initial(&base);
    for (slot, old, new) in [
        (0, [2; 32], REPLACEMENT),
        (0, [1; 32], [0; 32]),
        (0, [1; 32], [1; 32]),
        (0, [1; 32], [2; 32]),
        (6, [7; 32], REPLACEMENT),
    ] {
        assert!(active.begin_replacement(&base, slot, old, new).is_err());
    }
    let strict = fixture(2);
    assert!(
        initial(&strict)
            .begin_replacement(&strict, 0, [1; 32], REPLACEMENT)
            .is_err()
    );
    let rebuilt = active
        .begin_replacement(&base, 0, [1; 32], REPLACEMENT)
        .unwrap()
        .finish_replacement()
        .unwrap();
    assert!(
        rebuilt
            .begin_replacement(&base, 0, REPLACEMENT, [1; 32])
            .is_err()
    );
    assert!(
        rebuilt
            .begin(&base, FIRST, [[1; 32], PINS_A[1], PINS_A[2]], 1)
            .is_err()
    );

    let mut value = rebuilt.encode(&base).unwrap();
    value[0] ^= 1;
    rechecksum(&mut value);
    assert!(Routes::decode(&base, &value, 0).is_err());
}

#[test]
fn v2_frame_checks_lineage_even_with_a_valid_outer_checksum() {
    let base = two_copy(2);
    let pending = initial(&base).begin(&base, FIRST, PINS_A, 2).unwrap();
    let first = pending
        .finish()
        .unwrap()
        .begin_replacement(&base, 7, PINS_A[1], REPLACEMENT)
        .unwrap();
    let second = first
        .finish_replacement()
        .unwrap()
        .begin_replacement(&base, 7, REPLACEMENT, LATER)
        .unwrap();
    let bytes = second.encode(&base).unwrap();
    assert!(bytes.starts_with(b"forge-catalog-routes-v2\0"));
    let start = HEADER_BYTES;
    let mut history = vec![2, 1];
    for (generation, old, new) in [(3u64, PINS_A[1], REPLACEMENT), (4, REPLACEMENT, LATER)] {
        history.extend(generation.to_le_bytes());
        history.push(7);
        history.extend(old);
        history.extend(new);
    }
    assert_eq!(&bytes[start..start + history.len()], history.as_slice());

    for (offset, changed) in [
        (start, 0),               // V2 must have history.
        (start, 33),              // Bound the complete history.
        (start + 1, 2),           // Marker is canonical.
        (start + 2, 2),           // First replacement before its slot existed.
        (start + 2 + 8, 5),       // Cannot change the target slot.
        (start + 2 + 41, 0),      // Consecutive changes must form a chain.
        (start + 2 + 73, 3),      // Generations must be strictly increasing.
        (start + 2 + 73 + 9, 0),  // Second change must use the first's installed pin.
        (start + 2 + 73 + 41, 0), // Current pin must match the last change.
    ] {
        let mut damaged = bytes.clone();
        damaged[offset] = changed;
        rechecksum(&mut damaged);
        assert!(
            Routes::decode(&base, &damaged, 20000).is_err(),
            "offset {offset}"
        );
    }
    for end in 0..bytes.len() {
        assert!(
            Routes::decode(&base, &bytes[..end], 20000).is_err(),
            "cut {end}"
        );
    }

    // A cold reader cannot independently know the first pin of an
    // appended slot. The observed earlier append must fence it.
    let mut alternate = bytes.clone();
    alternate[start + 2 + 9] = 9;
    rechecksum(&mut alternate);
    let alternate = Routes::decode(&base, &alternate, 20000).unwrap();
    assert!(!alternate.follows(&pending));
}

#[test]
fn history_limit_preserves_every_retired_pin_and_keeps_append_available() {
    let base = two_copy(1);
    let mut routes = initial(&base);
    let mut old = [1; 32];
    for (index, serial) in (70..102u8).enumerate() {
        let new = [serial; 32];
        routes = routes.begin_replacement(&base, 0, old, new).unwrap();
        assert_eq!(routes.version().unwrap(), 2 + 2 * index as i64);
        routes = routes.finish_replacement().unwrap();
        old = new;
    }
    let routes = reopen(&base, &routes);
    assert_eq!(routes.current.generation, 33);
    assert_eq!(routes.version().unwrap(), 65);
    assert_eq!(routes.replacement_budget(), (32, 32));
    assert!(routes.begin_replacement(&base, 0, old, [102; 32]).is_err());
    assert!(
        routes
            .begin(&base, FIRST, [[70; 32], PINS_A[1], PINS_A[2]], 1)
            .is_err()
    );
    let grown = routes
        .begin(&base, FIRST, PINS_A, 1)
        .unwrap()
        .finish()
        .unwrap();
    assert!(reopen(&base, &grown).follows(&routes));
}

#[test]
fn strict_replacement_lineage_refuses_cold_open_in_both_phases() {
    let strict = fixture(1);
    let two = two_copy(1);
    let selected = initial(&two)
        .begin_replacement(&two, 0, [1; 32], REPLACEMENT)
        .unwrap();
    for route in [selected.clone(), selected.finish_replacement().unwrap()] {
        let mut record = route.encode(&two).unwrap();
        assert!(record.starts_with(REPLACED));
        assert_eq!(reopen(&two, &route).rebuilding(), route.rebuilding());
        assert_eq!(
            Routes::decode(&strict, &record, 20000)
                .err()
                .unwrap()
                .to_string(),
            "catalog routes belong to a different base configuration"
        );

        // Use a valid strict fingerprint to reach lineage validation.
        // Completion retains the same compatibility boundary as selection.
        let fingerprint = Sha256::digest(strict.encode().unwrap());
        record[REPLACED.len()..REPLACED.len() + DIGEST_BYTES].copy_from_slice(&fingerprint);
        rechecksum(&mut record);
        assert_eq!(
            Routes::decode(&strict, &record, 20000)
                .err()
                .unwrap()
                .to_string(),
            "invalid catalog replacement state"
        );
        assert_eq!(
            Routes::decode(&two, &record, 20000)
                .err()
                .unwrap()
                .to_string(),
            "catalog routes belong to a different base configuration"
        );
    }
}

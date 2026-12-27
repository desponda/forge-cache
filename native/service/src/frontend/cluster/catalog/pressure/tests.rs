use super::*;

fn pressure(actions: u64, bytes: u64, draining: bool) -> bool {
    needs_space(
        record::Usage {
            blobs: record::MAX_BLOBS,
            actions,
            action_bytes: bytes,
        },
        draining,
    )
}

#[test]
fn both_watermarks_have_exact_inclusive_edges() {
    for (limit, is_count) in [
        (record::MAX_ACTIONS, true),
        (record::MAX_ACTION_BYTES, false),
    ] {
        let check = |value, draining| {
            if is_count {
                pressure(value, 0, draining)
            } else {
                pressure(128, value, draining)
            }
        };
        let high = (9 * limit).div_ceil(10);
        let low = (8 * limit) / 10;
        assert!(!check(high - 1, false));
        assert!(check(high, false));
        assert!(check(limit, false));
        assert!(check(low + 1, true));
        assert!(!check(low, true));
        // A restarted worker cannot inherit an unfinished depletion cycle.
        assert!(!check(low + 1, false));
    }
    assert!(!pressure(0, 0, false));
    assert!(!pressure(0, 0, true));
    assert!(pressure(
        record::MAX_ACTIONS,
        record::MAX_ACTION_BYTES,
        true
    ));
}

#[test]
fn pressure_command_takes_a_positive_canonical_generation_and_revision() {
    let parse_args = |args: &[&str]| {
        let strings = args.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        parse(&strings).map(|(_, _, generation, revision)| (generation, revision))
    };
    for mode in ["preview", "once", "watch"] {
        assert_eq!(parse_args(&[mode, "file", "2", "10"]).unwrap(), (2, 10));
    }
    for bad in [
        "0",
        "-1",
        "00",
        "05",
        "+4",
        "2 ",
        "",
        "18446744073709551616",
    ] {
        assert!(parse_args(&["once", "file", "2", bad]).is_err());
        assert!(parse_args(&["once", "file", bad, "10"]).is_err());
    }
    for args in [
        &["preview", "file", "1"][..],
        &["watch", "file", "1", "2", "again"],
        &["enable", "file", "1", "2"],
        &["once", "", "1", "2"],
        &["once", "file", "2", "9223372036854775808"],
    ] {
        assert!(parse_args(args).is_err());
    }
}

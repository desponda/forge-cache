//! Process supervision at the live append and returning-owner boundaries.
use crate::{
    evidence::Result,
    fleet::Fleet,
    growth::{Layout, OwnerReads, verify_continuity_read},
    process::FIXTURE_EXEC,
    runner::Scratch,
};
use rustix::fs::{Mode, mkfifoat};
use std::{
    env,
    fs::{self, File},
    io::ErrorKind,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

const SOURCE: &str = "18181,18182,18183";
const TARGET: &str = "18186,18187,18188";
const SERVICE: &str = r#"#!/bin/sh
set -eu

case "$1" in
    grow-live)
        test "$#" -eq 5
        test "$2 $3 $4 $5" = 'actions 1 2 18186,18187,18188'
        test -z "${FORGE_REQUIRE_EXISTING_STORE-}${FORGE_INVENTORY_PORT-}"
        printf 'grow-live\n' >> operator-starts
        printf '%s\n' "$$" > operator-pid
        printf 'append command waiting\n' >&2
        printf 'exit\n' > exit-source
        exec sleep 60
        ;;
    cluster)
        test "$#" -eq 4
        test "$4" = '18181,18182,18183'
        test "$FORGE_MIRROR_ACKS" = 2
        test -z "${FORGE_PREFILL_SOURCE-}${FORGE_INVENTORY_PORT-}${FORGE_REQUIRE_EXISTING_STORE-}"
        printf '%s\n' "$$" > authority-pid
        printf '127.0.0.1:18190\n'
        exec sleep 60
        ;;
esac

test "$#" -eq 2
test -d "$1"
test "$FORGE_PREFILL_SOURCE" = 1
test -z "${FORGE_MIRROR_ACKS-}"
case "${1##*/}" in
    source)
        test "$2" = 0
        test -z "${FORGE_REQUIRE_EXISTING_STORE-}${FORGE_INVENTORY_PORT-}"
        printf '127.0.0.1:18181\n'
        read -r command < exit-source
        test "$command" = exit
        printf 'source lost during append\n' >&2
        exit 23
        ;;
    returning)
        inventory=$FORGE_INVENTORY_PORT
        if [ "$2" = 0 ]; then
            test -z "${FORGE_REQUIRE_EXISTING_STORE-}"
            test "$inventory" = 0
            printf 'pinned target\n' > "$1/member"
            inventory=18189
        else
            test "$2" = 18186
            test "$FORGE_REQUIRE_EXISTING_STORE" = 1
            test "$(cat "$1/member")" = 'pinned target'
            test "$inventory" = 18189
            printf '%s\n' "$$" > reopen-pid
            if [ -f "$1/drift-inventory" ]; then
                inventory=18191
            fi
        fi
        printf '127.0.0.1:18186 inventory=127.0.0.1:%s\n' "$inventory"
        exec sleep 60
        ;;
    *) exit 19 ;;
esac
"#;

fn fixture() -> (Scratch, PathBuf) {
    let root = Scratch::new(&env::temp_dir()).unwrap();
    let binary = root.path().join("fixture-service");
    let _guard = FIXTURE_EXEC.lock().unwrap();
    fs::write(&binary, SERVICE).unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
    (root, binary)
}

fn assert_reaped(root: &Path, marker: &str) {
    let pid: u32 = fs::read_to_string(root.join(marker))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(
        fs::metadata(format!("/proc/{pid}")).unwrap_err().kind(),
        ErrorKind::NotFound,
        "{marker} child was not reaped"
    );
}

#[test]
fn strict_returning_owner_rejects_inventory_port_drift_and_can_retry() {
    let (root, binary) = fixture();
    let mut fleet = Fleet::new(root.path(), &binary);
    let source = fleet.start_source("returning", 0, Some(0)).unwrap();
    assert_eq!(source.port(), 18186);
    let authority = fleet
        .start("actions", 0, None, &[SOURCE.into()], true)
        .unwrap();
    fleet.stop("returning").unwrap();
    let degraded = fleet.snapshot().unwrap();
    assert_eq!(degraded.len(), 1);
    assert_eq!(degraded["actions"], Some(authority));

    let drift = root.path().join("returning/drift-inventory");
    fs::write(&drift, []).unwrap();
    let error = fleet
        .restart_existing("returning", source.port(), Some(18189), &[], false)
        .unwrap_err();
    assert!(
        error.contains("expected loopback port 18189, got 18191"),
        "{error}"
    );
    assert_reaped(root.path(), "reopen-pid");
    assert_eq!(fleet.snapshot().unwrap(), degraded);

    fs::remove_file(drift).unwrap();
    assert_eq!(
        fleet
            .restart_existing("returning", source.port(), Some(18189), &[], false)
            .unwrap(),
        source
    );
    let mut expanded = degraded;
    expanded.insert("returning".into(), Some(source));
    assert_eq!(fleet.snapshot().unwrap(), expanded);
    fleet.stop_all().unwrap();
    assert!(fleet.snapshot().unwrap().is_empty());
}

#[test]
fn unexpected_source_exit_aborts_and_reaps_inflight_live_growth_command() {
    let (root, binary) = fixture();
    let dir = File::open(root.path()).unwrap();
    mkfifoat(&dir, "exit-source", Mode::RUSR | Mode::WUSR).unwrap();
    let mut fleet = Fleet::new(root.path(), &binary);
    fleet.start_source("source", 0, None).unwrap();
    fleet
        .start("actions", 0, None, &[SOURCE.into()], true)
        .unwrap();

    let grow = ["grow-live", "actions", "1", "2", TARGET].map(str::to_owned);
    let error = fleet.maintenance(&grow, 0).unwrap_err();
    for detail in [
        "source exited early with exit status: 23",
        "source lost during append",
    ] {
        assert!(error.contains(detail), "{error}");
    }
    assert_reaped(root.path(), "operator-pid");
    let error = fleet.maintenance(&grow, 0).unwrap_err();
    assert!(error.contains("source exited early"), "{error}");
    assert_eq!(
        fs::read_to_string(root.path().join("operator-starts")).unwrap(),
        "grow-live\n"
    );

    let cleanup = fleet.stop_all().unwrap_err();
    assert!(cleanup.contains("source exited early"), "{cleanup}");
    assert_reaped(root.path(), "authority-pid");
    assert!(fleet.snapshot().unwrap().is_empty());
}

const SURVIVORS: [u16; 2] = [18187, 18188];
const COUNTERS: [&str; 3] = [
    "forge_cache_bytestream_reads_total{role=\"origin\"}",
    "forge_cache_batch_read_blobs_items_total{outcome=\"hit\"}",
    "forge_cache_batch_read_blobs_verified_bytes_total",
];

fn metrics(counts: [u64; 3]) -> String {
    let [origins, hits, bytes] = COUNTERS;
    let [origin_count, hit_count, verified_bytes] = counts;
    format!("{origins} {origin_count}\n{hits} {hit_count}\n{bytes} {verified_bytes}\n")
}

fn canary(ports: [u16; 2], before: [&str; 2], after: [&str; 2]) -> Result<()> {
    let layout = Layout::new(
        [
            18181, 18182, 18183, 18184, 18185, 18189, 18186, 18187, 18188,
        ],
        18190,
    )
    .expect("valid receipt fixture layout");
    verify_continuity_read(
        &layout,
        std::array::from_fn(|i| OwnerReads {
            port: ports[i],
            before: before[i],
            after: after[i],
        }),
    )
}

#[test]
fn continuity_receipt_accepts_one_origin_on_either_survivor() {
    let left = metrics([11, 5, 120]);
    let right = metrics([23, 7, 192]);
    let one_left = metrics([12, 5, 120]);
    let one_right = metrics([24, 7, 192]);
    canary(SURVIVORS, [&left, &right], [&one_left, &right]).unwrap();
    canary(SURVIVORS, [&left, &right], [&left, &one_right]).unwrap();
    canary([18188, 18187], [&right, &left], [&one_right, &left]).unwrap();
}

#[test]
fn continuity_receipt_rejects_wrong_or_duplicate_owner_ports() {
    let before = metrics([11, 5, 120]);
    let after = metrics([12, 5, 120]);
    for ports in [
        [18186, 18188],
        [18187, 18181],
        [18187, 18187],
        [18188, 18188],
    ] {
        assert!(
            canary(ports, [&before, &before], [&after, &before]).is_err(),
            "{ports:?}"
        );
    }
}

#[test]
fn continuity_receipt_rejects_missing_duplicate_or_invalid_samples_at_either_boundary() {
    let baseline = [11, 5, 120];
    let before = metrics(baseline);
    let one = metrics([12, 5, 120]);
    for (counter, value) in COUNTERS.into_iter().zip(baseline) {
        let row = format!("{counter} {value}\n");
        let missing = before.replace(&row, "");
        let duplicate = format!("{before}{row}");
        let malformed = before.replace(&row, &format!("{counter} NaN\n"));
        for invalid in [&missing, &duplicate, &malformed] {
            assert!(
                canary(SURVIVORS, [&before, invalid], [&one, &before]).is_err(),
                "before {counter}: {invalid:?}"
            );
            assert!(
                canary(SURVIVORS, [&before, &before], [&one, invalid]).is_err(),
                "after {counter}: {invalid:?}"
            );
        }
    }
}

#[test]
fn continuity_receipt_rejects_regressions_even_when_totals_appear_valid() {
    let baseline = [11, 5, 120];
    let before = metrics(baseline);
    for (i, counter) in COUNTERS.into_iter().enumerate() {
        let mut decreased = baseline;
        decreased[i] -= 1;
        let mut increased = [12, 5, 120];
        increased[i] += 1;
        let left = metrics(decreased);
        let right = metrics(increased);
        // Summing owner samples before checking monotonicity would report
        // one origin and zero batch activity in all three cases.
        assert!(
            canary(SURVIVORS, [&before, &before], [&left, &right]).is_err(),
            "{counter}"
        );
    }
}

#[test]
fn continuity_receipt_rejects_zero_two_and_batch_activity() {
    let before = metrics([11, 5, 120]);
    for (label, left, right) in [
        ("no origin", [11, 5, 120], [11, 5, 120]),
        ("two origins on one owner", [13, 5, 120], [11, 5, 120]),
        ("one origin on each owner", [12, 5, 120], [12, 5, 120]),
        ("batch hit", [12, 5, 120], [11, 6, 120]),
        ("verified batch bytes", [12, 5, 120], [11, 5, 163]),
        ("completed batch read", [12, 5, 120], [11, 6, 163]),
    ] {
        let left = metrics(left);
        let right = metrics(right);
        assert!(
            canary(SURVIVORS, [&before, &before], [&left, &right]).is_err(),
            "{label}"
        );
    }
}

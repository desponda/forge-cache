//! Process supervision at the live append and returning-owner boundaries.
use crate::{fleet::Fleet, process::FIXTURE_EXEC, runner::Scratch};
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

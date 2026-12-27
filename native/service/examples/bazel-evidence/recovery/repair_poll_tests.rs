use crate::{evidence::Result, fleet::Fleet, process, runner::Scratch};
use std::{
    env, fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const BUSY: &str = "Error: \"action store busy or unavailable\"";

fn fixture(body: &str) -> (Scratch, PathBuf) {
    let scratch = Scratch::new(&env::temp_dir()).unwrap();
    let binary = scratch.path().join("repair-status-fixture");
    let _guard = process::FIXTURE_EXEC.lock().unwrap();
    fs::write(&binary, format!("#!/bin/sh\nset -eu\n{body}\n")).unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
    (scratch, binary)
}

fn calls(root: &Path) -> usize {
    fs::read_to_string(root.join("calls"))
        .unwrap_or_default()
        .lines()
        .count()
}

fn invoke(body: &str) -> (Scratch, Result<()>) {
    let (scratch, binary) = fixture(body);
    let mut fleet = Fleet::new(scratch.path(), &binary);
    let result = super::wait_for_repairs(&mut fleet, 1, 1);
    drop(fleet);
    (scratch, result)
}

fn empty_report() -> String {
    let empty = serde_json::json!({
        "version": 1, "generation": "1", "capacity": 65536, "entries": 0, "logical_bytes": 0,
        "groups": [{"group": 0, "entries": 0, "logical_bytes": 0}]
    });
    assert_eq!(super::checks::debt(&empty.to_string(), 1, 1).unwrap(), 0);
    empty.to_string()
}

#[test]
fn repair_poll_rejects_zero_with_diagnostics_even_on_success() {
    let empty = empty_report();
    let body =
        format!("printf 'call\\n' >> calls\nprintf '%s\\n' '{empty}'\nprintf '%s\\n' '{BUSY}' >&2");
    let (scratch, result) = invoke(&body);
    assert!(result.unwrap_err().contains(BUSY));
    assert_eq!(calls(scratch.path()), 1);
    scratch.remove().unwrap();
}

#[test]
fn repair_poll_deadline_stops_a_blocked_observer() {
    let (scratch, binary) = fixture("printf 'call\\n' >> calls\nexec sleep 60");
    let mut fleet = Fleet::new(scratch.path(), &binary);
    let started = Instant::now();
    let error = fleet
        .repair_sample("actions", started + Duration::from_secs(2))
        .unwrap_err();
    assert!(error.contains("maintenance timed out"), "{error}");
    assert_eq!(calls(scratch.path()), 1);
    drop(fleet);
    scratch.remove().unwrap();
}

#[test]
fn repair_poll_retries_only_the_exact_action_store_busy_diagnostic() {
    let empty = empty_report();
    let body = format!(
        r#"
test "$1" = repair-status
test "$2" = actions
printf 'call\n' >> calls
if [ ! -e busy-seen ]; then
    : > busy-seen
    printf '%s\n' '{BUSY}' >&2
    exit 1
fi
printf '%s\n' '{empty}'
"#
    );
    let (scratch, result) = invoke(&body);
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(calls(scratch.path()), 2);
    scratch.remove().unwrap();
}

#[test]
fn repair_poll_rejects_partial_output_and_busy_plus_extra_diagnostic() {
    for body in [
        format!(
            "test \"$1\" = repair-status\ntest \"$2\" = actions\nprintf 'call\\n' >> calls\nprintf '{{partial'\nprintf '%s\\n' '{BUSY}' >&2\nexit 1"
        ),
        format!(
            "test \"$1\" = repair-status\ntest \"$2\" = actions\nprintf 'call\\n' >> calls\nprintf '%s\\n' '{BUSY}' 'unexpected detail' >&2\nexit 1"
        ),
    ] {
        let (scratch, result) = invoke(&body);
        assert!(result.is_err());
        assert_eq!(calls(scratch.path()), 1);
        scratch.remove().unwrap();
    }
}

#[test]
fn repair_poll_never_replays_maintenance_or_starts_after_expiry() {
    let body = format!("printf 'call\\n' >> calls\nprintf '%s\\n' '{BUSY}' >&2\nexit 1");
    let (scratch, binary) = fixture(&body);
    let mut fleet = Fleet::new(scratch.path(), &binary);
    assert!(fleet.repair_sample("actions", Instant::now()).is_err());
    assert_eq!(calls(scratch.path()), 0);
    assert!(fleet.maintenance(&["inspect-fixture".into()], 0).is_err());
    assert_eq!(calls(scratch.path()), 1);
    drop(fleet);
    scratch.remove().unwrap();
}

#[test]
fn repair_poll_does_not_swallow_other_exit_statuses_or_diagnostics() {
    for (message, code) in [(BUSY, 2), ("repair snapshot unavailable", 1)] {
        let (scratch, binary) = fixture(&format!(
            "printf 'call\\n' >> calls\nprintf '%s\\n' '{message}' >&2\nexit {code}"
        ));
        let mut fleet = Fleet::new(scratch.path(), &binary);
        let error = fleet
            .repair_sample("actions", Instant::now() + Duration::from_secs(5))
            .unwrap_err();
        assert!(error.contains(message), "{error}");
        assert_eq!(calls(scratch.path()), 1);
        drop(fleet);
        scratch.remove().unwrap();
    }
}

#[test]
fn repair_poll_rejects_malformed_success_without_retry() {
    let (scratch, result) = invoke(
        "test \"$1\" = repair-status\ntest \"$2\" = actions\nprintf 'call\\n' >> calls\nprintf '{'",
    );
    assert!(result.is_err());
    assert_eq!(calls(scratch.path()), 1);
    scratch.remove().unwrap();
}

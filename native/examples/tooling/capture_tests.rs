//! Offline process and pipe fixtures for the Unix tooling capture helper.
#![cfg(unix)]

use super::capture;
use std::{
    io::ErrorKind,
    process::Command,
    time::{Duration, Instant},
};

const COMMAND_BUDGET: Duration = Duration::from_secs(2);
const STALL_BUDGET: Duration = Duration::from_millis(250);

fn shell(script: &str) -> Command {
    let mut command = Command::new("/bin/sh");
    command.env_clear().env("LC_ALL", "C").args(["-c", script]);
    command
}

#[test]
fn preserves_raw_streams_and_nonzero_exit_status() {
    let command = shell(r"printf ' \t\000\377out\r\n\n'; printf '\n\200err \t\000' >&2; exit 19");
    let stdout = b" \t\x00\xffout\r\n\n";
    let stderr = b"\n\x80err \t\x00";
    let output = capture(command, COMMAND_BUDGET, [stdout.len(), stderr.len()]).unwrap();

    assert_eq!(output.status.code(), Some(19));
    assert_eq!(output.stdout, stdout);
    assert_eq!(output.stderr, stderr);
}

#[test]
fn drains_both_streams_concurrently_and_accepts_the_exact_limits() {
    // Each producer writes enough to fill a pipe. Their exact sizes differ
    // so a capture that switches stream limits fails here.
    let mut command = shell(
        r#"
emit() {
    count=0
    while [ "$count" -lt "$2" ]; do
        printf '%s' "$1" || return
        count=$((count + 1))
    done
}
# Keep the waiting shell out of both writers. A SIGCHLD from one
# producer can interrupt the shell builtin writing the other pipe.
emit "$1" 64 &
out=$!
emit "$2" 128 >&2 &
err=$!
wait "$out" && wait "$err"
"#,
    );
    let stdout_frame = "0123456789abcdef".repeat(256);
    let stderr_frame = "FEDCBA9876543210".repeat(256);
    command.args(["capture-fixture", &stdout_frame, &stderr_frame]);
    let stdout = stdout_frame.repeat(64).into_bytes();
    let stderr = stderr_frame.repeat(128).into_bytes();
    let output = capture(command, COMMAND_BUDGET, [stdout.len(), stderr.len()]).unwrap();

    assert!(
        output.status.success(),
        "status {} with {} stdout and {} stderr bytes",
        output.status,
        output.stdout.len(),
        output.stderr.len()
    );
    assert_eq!(output.stdout, stdout);
    assert_eq!(output.stderr, stderr);
}

#[test]
fn rejects_a_single_excess_byte_on_either_stream_while_child_is_live() {
    for (script, limits) in [
        ("printf '123456789'; exec /bin/sleep 2", [8, 64]),
        ("printf '123456789' >&2; exec /bin/sleep 2", [64, 8]),
    ] {
        let started = Instant::now();
        let error = capture(shell(script), Duration::from_secs(1), limits)
            .expect_err("output limit accepted a ninth byte");
        assert_ne!(
            error.kind(),
            ErrorKind::TimedOut,
            "output overrun should fail before the deadline: {error}"
        );
        assert!(
            started.elapsed() < COMMAND_BUDGET,
            "capture deferred the overrun until the child exited"
        );
    }
}

#[test]
fn zero_limits_accept_empty_output_and_refuse_any_byte() {
    let output = capture(shell("exit 0"), COMMAND_BUDGET, [0, 0]).unwrap();
    assert!(
        output.status.success(),
        "status {} with {} stdout and {} stderr bytes",
        output.status,
        output.stdout.len(),
        output.stderr.len()
    );
    assert!(output.stdout.is_empty() && output.stderr.is_empty());

    for script in ["printf x", "printf x >&2"] {
        capture(shell(script), COMMAND_BUDGET, [0, 0]).expect_err("accepted a byte at zero limit");
    }
}

fn require_timeout(script: &str) {
    // The fixture exits by itself in two seconds even if capture fails to
    // shut it down. Returning only after that exit still fails the test.
    let started = Instant::now();
    let error = capture(shell(script), STALL_BUDGET, [16, 16])
        .expect_err("stalled command completed within its capture budget");
    assert_eq!(error.kind(), ErrorKind::TimedOut, "{script}: {error}");
    assert!(
        started.elapsed() < COMMAND_BUDGET,
        "{script}: capture waited for the fixture to exit normally"
    );
}

#[test]
fn times_out_a_silent_child_even_after_both_streams_close() {
    require_timeout("exec /bin/sleep 2 >/dev/null 2>&1");
}

#[test]
fn times_out_when_an_exited_leader_leaves_either_pipe_open() {
    require_timeout("/bin/sleep 2 </dev/null 2>/dev/null & exit 0");
    require_timeout("/bin/sleep 2 </dev/null >/dev/null & exit 0");
}

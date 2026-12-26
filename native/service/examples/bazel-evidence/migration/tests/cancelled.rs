use super::*;
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    process::{
        Pid, PidfdFlags, Signal, getpid, getppid, getsid, kill_process, pidfd_open,
        pidfd_send_signal, setsid,
    },
};
use std::{
    os::{
        fd::OwnedFd,
        unix::fs::{PermissionsExt, symlink},
    },
    process::{Command, Stdio},
};

const CHILD_TEST: &str = "migration::tests::cancelled::blocked_migration_child";

#[test]
#[ignore = "subprocess fixture for signals_stop_bazel_group_and_remove_scratch"]
fn blocked_migration_child() {
    let root = PathBuf::from(env::var_os("FORGE_MIGRATION_SIGNAL_FIXTURE").unwrap());
    let expected = env::var("FORGE_MIGRATION_SIGNAL_NAME").unwrap();
    let mut cancel = Cancellation::new().unwrap();
    let mut journal = Journal::open(Some(&root.join("journal.jsonl")), 1).unwrap();
    let error = with_scratch(&root, |scratch| {
        Trial {
            root: scratch,
            workspace: root.clone(),
            bazel: root.join("fake-bazel"),
            target: "//:output",
            selected: vec![PathBuf::from("output")],
        }
        .verify("old", "new", &mut journal, &mut cancel)
    })
    .unwrap_err();
    let reason = match expected.as_str() {
        "overflow" => "capture exceeded".to_owned(),
        _ => format!("migration cancelled by {expected}"),
    };
    assert!(error.contains(&reason), "{error}");
}

#[test]
fn signals_stop_bazel_group_and_remove_scratch() {
    for (stage, signal, name) in [
        ("version", Signal::TERM, "SIGTERM"),
        ("build", Signal::INT, "SIGINT"),
        ("info", Signal::TERM, "SIGTERM"),
    ] {
        let root = runner::Scratch::new(&env::temp_dir()).unwrap();
        let fake = root.path().join("fake-bazel");
        fs::write(&fake, FAKE_BAZEL).unwrap();
        fs::set_permissions(&fake, fs::Permissions::from_mode(0o700)).unwrap();
        fs::write(root.path().join("stage"), format!("{stage}\n")).unwrap();
        let mut runner = start_runner(root.path(), name);
        let witness = ready(root.path(), &mut runner);
        let mut fields = witness.lines();
        let id = |raw: &str| Pid::from_raw(raw.parse().unwrap()).unwrap();
        let runner_pid = id(fields.next().unwrap());
        let leader = id(fields.next().unwrap());
        let descendant = id(fields.next().unwrap());
        let scratch = PathBuf::from(fields.next().unwrap());
        assert_eq!(fields.next(), Some(stage));
        assert!(scratch.starts_with(root.path()) && scratch.is_dir());
        assert_ne!(runner_pid, leader);
        let leader_group = live_group(leader).unwrap();
        assert_eq!(leader_group, leader.as_raw_nonzero().get());
        assert_eq!(live_group(descendant), Some(leader_group));

        kill_process(runner_pid, signal).unwrap();
        runner.finish(Duration::from_secs(7), || Ok(())).unwrap();
        assert!(!scratch.exists(), "{stage} left scratch");
        let deadline = Instant::now() + Duration::from_secs(1);
        while live_group(descendant).is_some() && Instant::now() < deadline {
            crate::process::pause(deadline);
        }
        assert!(
            live_group(leader).is_none(),
            "{stage} left the Bazel leader"
        );
        assert!(
            live_group(descendant).is_none(),
            "{stage} left a Bazel descendant"
        );
    }
}

fn start_runner(root: &Path, signal: &str) -> Process {
    let mut command = Command::new(env::current_exe().unwrap());
    command
        .args([CHILD_TEST, "--ignored", "--exact", "--nocapture"])
        .env("FORGE_MIGRATION_SIGNAL_FIXTURE", root)
        .env("FORGE_MIGRATION_SIGNAL_NAME", signal);
    Process::start(
        command,
        "migration signal fixture",
        &root.join("runner.log"),
        None,
    )
    .unwrap()
}

fn ready(root: &Path, runner: &mut Process) -> String {
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        match fs::read_to_string(root.join("ready")) {
            Ok(witness) => return witness,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                assert!(Instant::now() < deadline, "fixture never reached the gate");
                runner.require_running().unwrap();
                crate::process::pause(deadline);
            }
            Err(error) => panic!("read fixture gate: {error}"),
        }
    }
}

#[test]
fn interrupted_build_cancels_detached_action() {
    for (signal, name) in [
        (Some(Signal::INT), "SIGINT"),
        (Some(Signal::TERM), "SIGTERM"),
        (None, "overflow"),
    ] {
        let root = runner::Scratch::new(&env::temp_dir()).unwrap();
        let root = root.path();
        let fake = root.join("fake-bazel");
        fs::write(&fake, COOPERATIVE_BAZEL).unwrap();
        fs::set_permissions(&fake, fs::Permissions::from_mode(0o700)).unwrap();
        symlink(env::current_exe().unwrap(), root.join("fixture-bin")).unwrap();
        let mut runner = start_runner(root, name);

        let witness = ready(root, &mut runner);
        let mut lines = witness.lines();
        let mut pid = || Pid::from_raw(lines.next().unwrap().parse().unwrap()).unwrap();
        let supervisor = pid();
        let build = pid();
        let action = pid();
        let action_guard = FixtureProcess::pin(action);
        let build_guard = FixtureProcess::pin(build);
        let scratch = PathBuf::from(lines.next().unwrap());
        assert!(scratch.starts_with(root) && scratch.is_dir());
        assert_eq!(getsid(Some(action)).unwrap(), action);
        // A minimal Linux guest can put its init descendants in session
        // zero. Preserve that raw ID rather than constructing a positive Pid.
        assert_ne!(
            live_identity(build).unwrap().1,
            action.as_raw_nonzero().get()
        );
        assert!(!action_guard.exited());
        assert!(!root.join("saw-interrupt").exists());

        if let Some(signal) = signal {
            let supervisor = pidfd_open(supervisor, PidfdFlags::empty()).unwrap();
            pidfd_send_signal(&supervisor, signal).unwrap();
        } else {
            // Only start the overflow after the detached PID is pinned.
            fs::write(root.join("fill-console"), b"").unwrap();
        }
        runner.finish(Duration::from_secs(8), || Ok(())).unwrap();

        assert_eq!(fs::read(root.join("saw-interrupt")).unwrap(), b"SIGINT");
        assert!(
            action_guard.exited(),
            "detached action outlived cancellation"
        );
        assert!(build_guard.exited(), "interrupted build leader survived");
        assert!(!scratch.exists(), "cancelled migration left scratch");
        let journal = fs::read_to_string(root.join("journal.jsonl")).unwrap();
        let rows = journal
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 3, "{journal}");
        assert_eq!(rows[1]["kind"], "phase_start");
        assert_eq!(
            rows[2],
            json!({
                "kind": "phase_result",
                "phase": "previous",
                "outcome": "failed",
                "remote_hits": null,
                "local_executions": null,
                "verified_outputs": null,
                "stage": "build_or_evidence",
            })
        );
    }
}

struct FixtureProcess(OwnedFd);

impl FixtureProcess {
    fn pin(pid: Pid) -> Self {
        Self(pidfd_open(pid, PidfdFlags::empty()).unwrap())
    }

    fn exited(&self) -> bool {
        let mut fds = [PollFd::new(&self.0, PollFlags::IN)];
        poll(&mut fds, Some(&Timespec::default())).unwrap();
        fds[0].revents().intersects(PollFlags::IN | PollFlags::HUP)
    }
}

impl Drop for FixtureProcess {
    fn drop(&mut self) {
        // On failure the fixture may outlive its runner. Address only this PID's handle.
        let _ = pidfd_send_signal(&self.0, Signal::KILL);
        let mut fds = [PollFd::new(&self.0, PollFlags::IN)];
        let _ = poll(
            &mut fds,
            Some(&Timespec {
                tv_sec: 1,
                tv_nsec: 0,
            }),
        );
    }
}

#[test]
#[ignore = "subprocess fixture for interrupted_build_cancels_detached_action"]
fn cooperative_bazel_child() {
    let root = PathBuf::from(env::var_os("FORGE_MIGRATION_FAKE_ROOT").unwrap());
    let scratch = PathBuf::from(env::var_os("FORGE_MIGRATION_FAKE_SCRATCH").unwrap());
    let deadline = Instant::now() + Duration::from_secs(15);
    if env::var_os("FORGE_MIGRATION_DETACHED").is_some() {
        assert_eq!(setsid().unwrap(), getpid());
        fs::write(root.join("detached"), b"ready").unwrap();
        // A failure before the test can pin this PID still has finite lifetime.
        while root.join("fake-bazel").exists() && Instant::now() < deadline {
            crate::process::pause(deadline);
        }
        return;
    }

    let mut cancel = Cancellation::new().unwrap();
    let mut action = Command::new(env::current_exe().unwrap())
        .args([
            "migration::tests::cancelled::cooperative_bazel_child",
            "--ignored",
            "--exact",
        ])
        .env("FORGE_MIGRATION_DETACHED", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let lifetime_gate = root.join("fake-bazel");
    while !root.join("detached").is_file() {
        assert!(lifetime_gate.is_file(), "fixture was released");
        assert!(action.try_wait().unwrap().is_none());
        assert!(Instant::now() < deadline, "action did not detach");
        crate::process::pause(deadline);
    }
    fs::write(
        root.join("gate"),
        format!(
            "{}\n{}\n{}\n{}\n",
            getppid().unwrap().as_raw_nonzero(),
            getpid().as_raw_nonzero(),
            action.id(),
            scratch.display()
        ),
    )
    .unwrap();
    fs::rename(root.join("gate"), root.join("ready")).unwrap();

    let mut flooded = false;
    loop {
        if !flooded && root.join("fill-console").exists() {
            // A full console must keep draining during cancellation so the
            // writer can return and handle the interrupt. Never retain it.
            use std::io::Write;
            let mut out = std::io::stdout().lock();
            for _ in 0..256 {
                out.write_all(&[b'x'; 8192]).unwrap();
            }
            flooded = true;
        }
        if let Err(error) = cancel.check() {
            assert_eq!(error, "migration cancelled by SIGINT");
            action.kill().unwrap();
            while action.try_wait().unwrap().is_none() {
                assert!(Instant::now() < deadline, "could not reap detached action");
                crate::process::pause(deadline);
            }
            fs::write(root.join("saw-interrupt"), b"SIGINT").unwrap();
            // Even a zero status after cleanup must leave the migration failed.
            return;
        }
        assert!(lifetime_gate.is_file(), "fixture was released");
        assert!(Instant::now() < deadline, "build did not receive SIGINT");
        crate::process::pause(deadline);
    }
}

const COOPERATIVE_BAZEL: &str = r#"#!/bin/sh
set -eu
if [ "$1" = --version ]; then printf 'bazel 7.6.1\n'; exit 0; fi
scratch=${HOME%/home}
root=${scratch%/*}
export FORGE_MIGRATION_FAKE_ROOT="$root" FORGE_MIGRATION_FAKE_SCRATCH="$scratch"
exec "$root/fixture-bin" migration::tests::cancelled::cooperative_bazel_child --ignored --exact
"#;

fn live_group(pid: Pid) -> Option<i32> {
    live_identity(pid).map(|(group, _)| group)
}

fn live_identity(pid: Pid) -> Option<(i32, i32)> {
    let stat = match fs::read_to_string(format!("/proc/{}/stat", pid.as_raw_nonzero())) {
        Ok(stat) => stat,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
        Err(error) => panic!("read process witness: {error}"),
    };
    let mut fields = stat.rsplit_once(") ").unwrap().1.split_whitespace();
    if matches!(fields.next(), Some("Z" | "X")) {
        // This is an orphan awaiting reaping by the guest's PID 1.
        return None;
    }
    let group = fields.nth(1).unwrap().parse().unwrap();
    let session = fields.next().unwrap().parse().unwrap();
    Some((group, session))
}

// Trusted, finite mock used below standalone path validation. A descendant
// closes its capture streams, so absence of output cannot prove group cleanup.
const FAKE_BAZEL: &str = r#"#!/bin/sh
set -eu
scratch=${HOME%/home}
root=${scratch%/*}
read -r blocked < "$root/stage"
case "$1" in
    --version) stage=version ;;
    *)
        for arg do
            case "$arg" in build|info) stage=$arg; break ;; esac
        done
        ;;
esac
if [ "$stage" != "$blocked" ]; then
    if [ "$stage" = version ]; then printf 'bazel 7.6.1\n'; fi
    exit 0
fi
/bin/sleep 15 </dev/null >/dev/null 2>&1 &
child=$!
printf '%s\n' "$PPID" "$$" "$child" "$scratch" "$stage" > "$root/gate"
mv "$root/gate" "$root/ready"
wait "$child"
"#;

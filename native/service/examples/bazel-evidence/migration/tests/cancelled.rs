use super::*;
use rustix::process::{Pid, Signal, kill_process};
use std::{os::unix::fs::PermissionsExt, process::Command};

const CHILD_TEST: &str = "migration::tests::cancelled::blocked_migration_child";

#[test]
#[ignore = "subprocess fixture for signals_stop_bazel_group_and_remove_scratch"]
fn blocked_migration_child() {
    let root = PathBuf::from(env::var_os("FORGE_MIGRATION_SIGNAL_FIXTURE").unwrap());
    let expected = env::var("FORGE_MIGRATION_SIGNAL_NAME").unwrap();
    let mut cancel = Cancellation::new().unwrap();
    let mut journal = Journal::open(None, 1).unwrap();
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
    assert!(
        error.contains(&format!("migration cancelled by {expected}")),
        "{error}"
    );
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
        let mut command = Command::new(env::current_exe().unwrap());
        command
            .args([CHILD_TEST, "--ignored", "--exact", "--nocapture"])
            .env("FORGE_MIGRATION_SIGNAL_FIXTURE", root.path())
            .env("FORGE_MIGRATION_SIGNAL_NAME", name);
        let mut runner = Process::start(
            command,
            "migration signal fixture",
            &root.path().join("runner.log"),
            None,
        )
        .unwrap();

        let deadline = Instant::now() + Duration::from_secs(4);
        let marker = root.path().join("ready");
        let witness = loop {
            match fs::read_to_string(&marker) {
                Ok(witness) => break witness,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    assert!(Instant::now() < deadline, "{stage} never reached the gate");
                    runner.require_running().unwrap();
                    crate::process::pause(deadline);
                }
                Err(error) => panic!("read fixture gate: {error}"),
            }
        };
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

fn live_group(pid: Pid) -> Option<i32> {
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
    Some(fields.nth(1).unwrap().parse().unwrap())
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

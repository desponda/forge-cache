//! The verification opt-in belongs to disposable serving roles, not setup or maintenance.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;

use std::{fs, path::Path, process::Command, time::Duration};
use support::TestRoot;

const WAIT: Duration = Duration::from_secs(5);
const SETTING: &str = "FORGE_LOCAL_VERIFY";
const CAS: &str = "19101=1111111111111111111111111111111111111111111111111111111111111111";
const ACTIONS: &str = concat!(
    "19201=2222222222222222222222222222222222222222222222222222222222222222,",
    "19202=3333333333333333333333333333333333333333333333333333333333333333"
);
const FINGERPRINT: &str = "4444444444444444444444444444444444444444444444444444444444444444";
const OLD_PIN: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const NEW_PIN: &str = "5555555555555555555555555555555555555555555555555555555555555555";

fn cli(verb: &str, path: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(verb)
        .arg(path);
    command
}

fn layout(path: &Path) -> Command {
    let mut command = cli("disposable-layout", path);
    command.args([CAS, ACTIONS]);
    command
}

fn create_layout(path: &Path) -> Vec<u8> {
    let output = process::output(&mut layout(path), WAIT, 4096).expect("bounded layout creation");
    assert!(output.status.success(), "{output:?}");
    fs::read(path).expect("created layout")
}

fn refuse(root: &TestRoot, command: Command, reasons: &[&str]) {
    let invocation = format!("{command:?}");
    let Err(error) = root.start(command, WAIT) else {
        panic!("{invocation} unexpectedly started serving");
    };
    assert!(error.cleanup_error.is_none(), "{invocation}: {error}");
    let exit = error
        .exit
        .expect("policy refusal must exit before readiness");
    assert_eq!(exit.status.code(), Some(1), "{invocation}: {exit:?}");
    assert!(exit.stdout.is_empty(), "{invocation}: {exit:?}");
    assert!(
        reasons.iter().any(|&reason| exit.stderr.contains(reason)),
        "{invocation}: {exit:?}"
    );
}

#[test]
fn disposable_edge_rejects_invalid_verification_values() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("edge.layout");
    let original = create_layout(&map);

    // A valid layout and a dynamic listener make the configuration error
    // observable even if a regression ignores the flag and starts serving.
    for (value, reasons) in [
        ("2", &["FORGE_LOCAL_VERIFY must be 0 or 1"][..]),
        (
            "invalid",
            &["FORGE_LOCAL_VERIFY must be 0 or 1", "InvalidDigit"][..],
        ),
        (
            "",
            &["FORGE_LOCAL_VERIFY must be 0 or 1", "kind: Empty"][..],
        ),
    ] {
        let mut command = cli("disposable-edge", &map);
        command.arg("0").env(SETTING, value);
        refuse(&root, command, reasons);
        assert_eq!(fs::read(&map).unwrap(), original);
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
    }
}

#[test]
fn non_serving_disposable_commands_reject_verification_even_when_disabled() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("edge.layout");
    let original = create_layout(&map);
    let new_map = root.path().join("new.layout");
    let store = root.store("untouched").unwrap();

    for value in ["0", "1"] {
        let mut prepare = cli("prepare-member", &store);
        prepare.env(SETTING, value);
        refuse(
            &root,
            prepare,
            &["prepare-member requires all FORGE_ settings to be unset"],
        );
        assert!(fs::read_dir(&store).unwrap().next().is_none());
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 2);

        let mut init = cli("disposable-init", &store);
        init.arg("19101");
        let mut replace = cli("disposable-replace", &store);
        replace.args(["1", FINGERPRINT, "0", OLD_PIN, NEW_PIN]);
        let mut capacity = cli("disposable-capacity", &store);
        capacity.arg("--require-writable");
        let mut bind = cli("disposable-bind", &map);
        bind.arg("19201").arg(&store);
        let mut actions = cli("disposable-actions", &map);
        actions.arg("19201").arg(&store);
        for (verb, mut command) in [
            ("disposable-init", init),
            ("disposable-replace", replace),
            ("disposable-capacity", capacity),
            (
                "disposable-edge-capacity",
                cli("disposable-edge-capacity", &map),
            ),
            ("disposable-layout", layout(&new_map)),
            ("disposable-bind", bind),
            ("disposable-actions", actions),
        ] {
            let reason = format!("{SETTING} is unsupported for {verb}");
            command.env(SETTING, value);
            refuse(&root, command, &[&reason]);
            assert_eq!(fs::read(&map).unwrap(), original);
            assert!(fs::read_dir(&store).unwrap().next().is_none(), "{verb}");
            assert_eq!(fs::read_dir(root.path()).unwrap().count(), 2, "{verb}");
        }
    }
}

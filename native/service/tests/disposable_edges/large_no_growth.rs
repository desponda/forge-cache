//! A valid large layout must never acquire live placement state.
use super::*;
use sha2::{Digest as _, Sha256};
use std::fs;

fn refuses(cmd: &mut Command) {
    let output = process::output(cmd, START, 8192).expect("bounded growth refusal");
    assert_eq!(output.status.code(), Some(1), "{cmd:?}: {output:?}");
    assert!(output.stdout.is_empty(), "{cmd:?}: {output:?}");
    assert!(!output.stderr.is_empty(), "{cmd:?}: {output:?}");
}

fn identity_only(root: &Path) -> Vec<u8> {
    let mut entries = fs::read_dir(root).unwrap();
    assert_eq!(entries.next().unwrap().unwrap().file_name(), "identity");
    assert!(entries.next().is_none(), "extra control state at {root:?}");
    fs::read(root.join("identity")).unwrap()
}

// Model a prior initializer that accepted the large map. Keep the record
// from a working standard enrollment, change only its layout binding, and
// reseal it independently so a digest mismatch cannot explain refusal.
fn rebind_fixture(root: &Path, standard: &str, large: &str) -> Vec<u8> {
    let record = String::from_utf8(identity_only(root)).unwrap();
    let (body, _) = record.rsplit_once("sha256 ").expect("sealed identity");
    let field = format!("base {standard}\n");
    assert!(body.lines().any(|line| line == field.trim_end()));
    let body = body.replacen(&field, &format!("base {large}\n"), 1);
    let bytes = format!("{body}sha256 {:x}\n", Sha256::digest(body.as_bytes())).into_bytes();
    fs::write(root.join("identity"), &bytes).unwrap();
    bytes
}

#[test]
fn disposable_large_never_enrolls_in_live_growth() {
    let scratch = TestRoot::new().unwrap();
    let [base_dir, candidate_dir, ac_a, ac_b] =
        ["base", "candidate", "ac-a", "ac-b"].map(|name| scratch.store(name).unwrap());
    let prepared = setup(command().args(["prepare-member", "--large"]).arg(&base_dir));
    let base_pin = prepared.strip_suffix('\n').expect("prepared large pin");
    let candidate_pin = prepare(&candidate_dir);
    let action_pins = [&ac_a, &ac_b].map(|dir| prepare(dir));
    let [base_socket, candidate_socket, ac_left, ac_right] = restart_ports::reserve().unwrap();
    let port = |socket: &TcpListener| socket.local_addr().unwrap().port();
    let cas = format!("{}={base_pin}", port(&base_socket));
    let added = format!("{}={candidate_pin}", port(&candidate_socket));
    let actions = member_list([&ac_left, &ac_right].map(port), &action_pins);

    let base_port = restart_ports::release(base_socket);
    let mut start = command();
    start
        .arg(&base_dir)
        .arg(base_port.to_string())
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1");
    let base = scratch.start(start, START).expect("strict large owner");
    let candidate = owner(
        &scratch,
        &candidate_dir,
        restart_ports::release(candidate_socket),
    );

    let large = scratch.path().join("large.layout");
    let standard = scratch.path().join("standard.layout");
    for (verb, map) in [
        ("disposable-large-layout", &large),
        ("disposable-layout", &standard),
    ] {
        setup(command().arg(verb).arg(map).arg(&cas).arg(&actions));
    }
    let large_bytes = fs::read(&large).unwrap();
    let standard_sha = format!("{:x}", Sha256::digest(fs::read(&standard).unwrap()));
    let large_sha = format!("{:x}", Sha256::digest(&large_bytes));
    assert_ne!(standard_sha, large_sha);

    let local = scratch.path().join("local-state");
    let fleet = scratch.path().join("fleet-state");
    for (state, flags) in [(&local, &[][..]), (&fleet, &["--fleet", "2"][..])] {
        refuses(fleet_command("init", &large, state).args(flags));
        assert!(
            !state.try_exists().unwrap(),
            "refused init created {state:?}"
        );
        setup(fleet_command("init", &standard, state).args(flags));
    }

    let second = scratch.path().join("second-fleet-state");
    let second_id = setup(fleet_command("init", &standard, &second).args(["--fleet", "2"]));
    let first_id = setup(&mut fleet_command("id", &standard, &fleet));
    let ids = format!("{},{}", first_id.trim_end(), second_id.trim_end());
    setup(fleet_command("bind", &standard, &second).arg(&ids));
    let unbound = rebind_fixture(&fleet, &standard_sha, &large_sha);
    refuses(&mut fleet_command("id", &large, &fleet));
    refuses(fleet_command("bind", &large, &fleet).arg(&ids));
    assert_eq!(identity_only(&fleet), unbound);

    let local_identity = rebind_fixture(&local, &standard_sha, &large_sha);
    refuses(&mut fleet_command("status", &large, &local));
    refuses(fleet_command("edge", &large, &local).arg("0"));
    refuses(fleet_command("prepare", &large, &local).arg(&added));
    assert_eq!(identity_only(&local), local_identity);
    assert_eq!(fs::read(&large).unwrap(), large_bytes);

    // The same candidate is live and eligible under the standard profile.
    rebind_fixture(&local, &large_sha, &standard_sha);
    let report = setup(fleet_command("prepare", &standard, &local).arg(&added));
    let report: serde_json::Value = serde_json::from_str(&report).unwrap();
    assert_eq!(report["phase"], "prepared");
    assert_eq!(report["target_owners"], 2);

    stop(candidate);
    stop(base);
}

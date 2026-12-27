//! Local and fleet controls bind the layout profile as well as member pins.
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

#[test]
fn disposable_large_cannot_adopt_a_standard_control_or_candidate() {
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

    // An enrolled large rolling root binds the large layout digest even
    // when a standard map names the same ports and raw pin strings.
    let rolling = rolling_support::Fleet::enroll(
        &large,
        ["rolling-a", "rolling-b"].map(|name| scratch.path().join(name)),
    );
    for (i, root) in rolling.roots.iter().enumerate() {
        let before = setup(&mut rolling.command(i, "status"));
        let row = rolling_support::report(&before);
        rolling.check(i, &row, "active", 0);
        assert_eq!(row["base_sha256"], large_sha);
        refuses(&mut fleet_command("status", &standard, root));
        refuses(&mut fleet_command("id", &standard, root));
        refuses(&mut rolling.edge_command(i, 0));
        assert_eq!(setup(&mut rolling.command(i, "status")), before);
    }

    let local = scratch.path().join("local-state");
    let fleet = scratch.path().join("fleet-state");
    for (state, flags) in [(&local, &[][..]), (&fleet, &["--fleet", "2"][..])] {
        setup(fleet_command("init", &standard, state).args(flags));
        let before = identity_only(state);
        refuses(fleet_command("init", &large, state).args(flags));
        assert_eq!(identity_only(state), before);
    }

    let second = scratch.path().join("second-fleet-state");
    let second_id = setup(fleet_command("init", &standard, &second).args(["--fleet", "2"]));
    let first_id = setup(&mut fleet_command("id", &standard, &fleet));
    let ids = format!("{},{}", first_id.trim_end(), second_id.trim_end());
    setup(fleet_command("bind", &standard, &second).arg(&ids));
    let unbound = identity_only(&fleet);
    refuses(&mut fleet_command("id", &large, &fleet));
    refuses(fleet_command("bind", &large, &fleet).arg(&ids));
    assert_eq!(identity_only(&fleet), unbound);

    let local_identity = identity_only(&local);
    refuses(&mut fleet_command("status", &large, &local));
    refuses(fleet_command("edge", &large, &local).arg("0"));
    refuses(fleet_command("prepare", &large, &local).arg(&added));
    assert_eq!(identity_only(&local), local_identity);
    assert_eq!(fs::read(&large).unwrap(), large_bytes);

    // A fresh root can enroll the large layout but cannot accept a standard
    // candidate even with the correct port, identity and capacity service.
    let live = scratch.path().join("large-state");
    setup(&mut fleet_command("init", &large, &live));
    let large_identity = identity_only(&live);
    refuses(&mut fleet_command("status", &standard, &live));
    refuses(fleet_command("prepare", &large, &live).arg(&added));
    assert_eq!(identity_only(&live), large_identity);

    // The same candidate is live and eligible under the standard profile.
    let report = setup(fleet_command("prepare", &standard, &local).arg(&added));
    let report: serde_json::Value = serde_json::from_str(&report).unwrap();
    assert_eq!(report["phase"], "prepared");
    assert_eq!(report["target_owners"], 2);

    stop(candidate);
    stop(base);
}

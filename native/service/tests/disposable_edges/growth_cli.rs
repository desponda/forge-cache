//! Operator-facing checks against strict owner processes and real filesystem locks.
use super::{
    START, TestRoot, authority, command, member_list, owner, prepare, process, restart_ports,
    setup, stop,
};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::{
    fs::{self, File},
    io::ErrorKind,
    path::Path,
    process::Command,
};

fn live(verb: &str, map: &Path, state: &Path) -> Command {
    let mut cmd = command();
    cmd.arg(format!("disposable-live-{verb}"))
        .arg(map)
        .arg(state);
    cmd
}

fn report(cmd: &mut Command) -> Value {
    let output = setup(cmd);
    let line = output.strip_suffix('\n').expect("LF-terminated status");
    assert!(!line.contains('\n'), "{cmd:?}: {output:?}");
    serde_json::from_str(line).expect("structured status")
}

fn check_report(
    report: &Value,
    phase: &str,
    map_hash: &str,
    stage_hash: Option<&str>,
    target: u64,
    moved: u64,
) {
    let stage_hash = stage_hash.map_or(Value::Null, Value::from);
    for (key, expected) in [
        ("phase", Value::from(phase)),
        ("base_sha256", Value::from(map_hash)),
        ("stage_sha256", stage_hash),
        ("original_owners", Value::from(1)),
        ("target_owners", Value::from(target)),
        ("moved_buckets", Value::from(moved)),
        ("total_buckets", Value::from(65_536)),
    ] {
        assert_eq!(report.get(key), Some(&expected), "wrong {key}: {report}");
    }
}

fn saved(map: &Path, state: &Path) -> [Option<Vec<u8>>; 4] {
    [
        map.to_path_buf(),
        state.join("identity"),
        state.join("stage"),
        state.join("active"),
    ]
    .map(|path| match fs::read(&path) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => panic!("cannot read {}: {error}", path.display()),
    })
}

fn refuses(cmd: &mut Command, map: &Path, state: &Path) {
    let before = saved(map, state);
    let output = process::output(cmd, START, 4096).expect("bounded refusal");
    assert!(
        output.status.code().is_some_and(|code| code != 0),
        "{cmd:?}: {output:?}"
    );
    assert!(output.stdout.is_empty(), "{cmd:?}: {output:?}");
    assert_eq!(saved(map, state), before, "{cmd:?} changed committed state");
}

#[test]
fn disposable_live_growth_cli_refuses_invalid_state_and_reopens_active() {
    let root = TestRoot::new().unwrap();
    let state = root.path().join("growth-state");
    let map = root.path().join("layout");
    let foreign_map = root.path().join("foreign.layout");
    let base = root.store("growth-base").unwrap();
    let candidate = root.store("growth-candidate").unwrap();
    let wrong = root.store("growth-wrong").unwrap();
    let actions = ["growth-ac-a", "growth-ac-b"].map(|name| root.store(name).unwrap());
    let [base_pin, candidate_pin, wrong_pin] = [&base, &candidate, &wrong].map(|dir| prepare(dir));
    let action_pins = actions.each_ref().map(|dir| prepare(dir));

    let [base_port, candidate_port, ac_a, ac_b] = restart_ports::reserve().unwrap();
    let action_ports = [&ac_a, &ac_b].map(|sock| sock.local_addr().unwrap().port());
    let base_address = base_port.local_addr().unwrap().port();
    let candidate_address = candidate_port.local_addr().unwrap().port();
    let base_entry = format!("{base_address}={base_pin}");
    let candidate_entry = format!("{candidate_address}={candidate_pin}");
    let wrong_entry = format!("{candidate_address}={wrong_pin}");
    for (layout, action_ports, action_pins) in [
        (&map, action_ports, action_pins.clone()),
        (
            &foreign_map,
            [action_ports[1], action_ports[0]],
            [action_pins[1].clone(), action_pins[0].clone()],
        ),
    ] {
        setup(
            command()
                .arg("disposable-layout")
                .arg(layout)
                .arg(&base_entry)
                .arg(member_list(action_ports, &action_pins)),
        );
    }
    for (port, dir) in action_ports.into_iter().zip(&actions) {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&map)
                .arg(port.to_string())
                .arg(dir),
        );
    }

    let base_service = owner(&root, &base, restart_ports::release(base_port));
    let action_services = [ac_a, ac_b]
        .into_iter()
        .zip(&actions)
        .map(|(port, dir)| authority(&root, &map, restart_ports::release(port), dir))
        .collect::<Vec<_>>();
    let original_map = fs::read(&map).unwrap();
    let map_hash = format!("{:x}", Sha256::digest(&original_map));
    setup(&mut live("init", &map, &state));
    let [_, identity, stage, active] = saved(&map, &state);
    assert!(identity.is_some());
    assert!(stage.is_none() && active.is_none());
    check_report(
        &report(&mut live("status", &map, &state)),
        "base",
        &map_hash,
        None,
        1,
        0,
    );

    refuses(&mut live("prepare", &map, &state), &map, &state);
    for invalid in ["", &format!("{candidate_address}="), &base_entry] {
        refuses(live("prepare", &map, &state).arg(invalid), &map, &state);
    }
    // This endpoint is reserved outside the ephemeral range and has no listener.
    assert_eq!(restart_ports::release(candidate_port), candidate_address);
    refuses(
        live("prepare", &map, &state).arg(&candidate_entry),
        &map,
        &state,
    );
    let candidate_service = owner(&root, &candidate, candidate_address);
    for invalid in [wrong_entry, format!("{candidate_entry},{candidate_entry}")] {
        refuses(live("prepare", &map, &state).arg(invalid), &map, &state);
    }
    let prepare_report = report(live("prepare", &map, &state).arg(&candidate_entry));
    let stage_hash = prepare_report["stage_sha256"]
        .as_str()
        .expect("stage digest");
    assert_eq!(stage_hash.len(), 64);
    assert!(
        stage_hash
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    );
    check_report(
        &prepare_report,
        "prepared",
        &map_hash,
        Some(stage_hash),
        2,
        32_768,
    );
    let prepared = saved(&map, &state);
    assert!(prepared[2].is_some() && prepared[3].is_none());
    assert_eq!(prepare_report, report(&mut live("status", &map, &state)));

    let wrong_hash = format!(
        "{}{}",
        if stage_hash.starts_with('0') {
            '1'
        } else {
            '0'
        },
        &stage_hash[1..]
    );
    let activate = |hash: &str| {
        let mut cmd = live("activate", &map, &state);
        cmd.arg(hash);
        cmd
    };
    refuses(&mut activate(&wrong_hash), &map, &state);
    let reader = File::open(&state).unwrap();
    reader.lock_shared().unwrap();
    refuses(&mut activate(stage_hash), &map, &state);
    drop(reader);

    stop(candidate_service);
    let impostor = owner(&root, &wrong, candidate_address);
    refuses(&mut activate(stage_hash), &map, &state);
    assert_eq!(saved(&map, &state), prepared);
    assert_eq!(report(&mut live("status", &map, &state)), prepare_report);
    stop(impostor);
    let candidate_service = owner(&root, &candidate, candidate_address);
    let active_report = report(&mut activate(stage_hash));
    check_report(
        &active_report,
        "active",
        &map_hash,
        Some(stage_hash),
        2,
        32_768,
    );
    assert_eq!(report(&mut live("status", &map, &state)), active_report);
    assert_eq!(fs::read(&map).unwrap(), original_map);
    assert_eq!(saved(&map, &state)[1], identity);

    refuses(&mut activate(stage_hash), &map, &state);
    refuses(&mut live("status", &foreign_map, &state), &map, &state);
    refuses(live("edge", &foreign_map, &state).arg("0"), &map, &state);
    let active = state.join("active");
    let committed = fs::read(&active).unwrap();
    assert!(committed.len() > 1);
    fs::write(&active, &committed[..committed.len() / 2]).unwrap();
    refuses(&mut live("status", &map, &state), &map, &state);
    refuses(live("edge", &map, &state).arg("0"), &map, &state);
    fs::write(&active, &committed).unwrap();

    let start_edge = || {
        let mut cmd = live("edge", &map, &state);
        cmd.arg("0");
        root.start(cmd, START).expect("active edge must open")
    };
    stop(start_edge());
    stop(start_edge());
    assert_eq!(report(&mut live("status", &map, &state)), active_report);
    for service in [base_service, candidate_service]
        .into_iter()
        .chain(action_services)
    {
        stop(service);
    }
}

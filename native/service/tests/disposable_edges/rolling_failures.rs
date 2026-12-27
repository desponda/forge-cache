//! A refused transition leaves both rolling roots on their exact prior cut.
use super::*;
use serde_json::Value;
use std::fs;

struct Receipt {
    path: PathBuf,
    stdout: String,
    head: String,
}

struct Rolling {
    map: PathBuf,
    roots: [PathBuf; 2],
    ids: [String; 2],
    fleet: String,
}

fn hex(text: &str) -> &str {
    assert_eq!(text.len(), 64, "{text:?}");
    assert!(text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    text
}

fn identity(cmd: &mut Command) -> String {
    let stdout = setup(cmd);
    let id = hex(stdout.strip_suffix('\n').expect("one LF-terminated ID"));
    assert!(id.bytes().any(|b| b != b'0'));
    id.to_owned()
}

fn other(id: &str) -> String {
    format!(
        "{}{}",
        if id.starts_with('1') { '2' } else { '1' },
        &id[1..]
    )
}

fn refuses(cmd: &mut Command) {
    let result = process::output(cmd, START, 4096).expect("bounded rolling refusal");
    assert!(
        result.status.code().is_some_and(|code| code != 0),
        "{cmd:?}: {result:?}"
    );
    assert!(result.stdout.is_empty(), "{cmd:?}: {result:?}");
    assert!(!result.stderr.is_empty(), "{cmd:?}: {result:?}");
}

impl Rolling {
    fn command(&self, index: usize, verb: &str) -> Command {
        fleet_command(verb, &self.map, &self.roots[index])
    }

    fn capture(
        &self,
        index: usize,
        cmd: &mut Command,
        name: &str,
        phase: &str,
        generation: u64,
    ) -> Receipt {
        let stdout = setup(cmd);
        let line = stdout
            .strip_suffix('\n')
            .expect("LF-terminated rolling receipt");
        assert!(!line.contains('\n'), "{stdout:?}");
        let report: Value = serde_json::from_str(line).expect("one rolling receipt");
        assert_eq!(report["phase"], phase, "{report}");
        assert_eq!(report["generation"].as_u64(), Some(generation), "{report}");
        assert_eq!(report["root_id"], self.ids[index], "{report}");
        assert_eq!(report["fleet_sha256"], self.fleet, "{report}");
        let head = hex(report["head_sha256"].as_str().expect("cut head")).to_owned();
        let path = self.map.with_file_name(name);
        fs::write(&path, &stdout).unwrap();
        Receipt { path, stdout, head }
    }

    fn unchanged(&self, expected: [&Receipt; 2]) {
        for (slot, report) in expected.into_iter().enumerate() {
            assert_eq!(setup(&mut self.command(slot, "status")), report.stdout);
        }
    }

    fn refuse(&self, cmd: &mut Command, expected: [&Receipt; 2]) {
        refuses(cmd);
        self.unchanged(expected);
    }

    fn replace(&self, index: usize, args: [&str; 4], active: &[&Path]) -> Command {
        let mut cmd = self.command(index, "replace");
        cmd.args(args).args(active);
        cmd
    }

    fn transition(&self, index: usize, verb: &str, head: &str, reports: &[&Path]) -> Command {
        let mut cmd = self.command(index, verb);
        cmd.arg(head).args(reports);
        cmd
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_refuses_invalid_transitions_without_advancing_either_root() {
    let Shards {
        root,
        layout,
        cas: [lost, survivor],
        actions,
        cas_ports,
        cas_pins,
        action_ports,
        action_pins,
        ..
    } = start_shards();
    let map_bytes = fs::read(&layout).unwrap();
    let mut roots = ["rolling-a", "rolling-b"].map(|name| root.path().join(name));
    for args in [
        vec!["--rolling"],
        vec!["--rolling", "1"],
        vec!["--rolling", "9"],
    ] {
        refuses(fleet_command("init", &layout, &roots[0]).args(args));
        assert!(!roots[0].try_exists().unwrap());
    }
    let mut ids = roots
        .each_ref()
        .map(|dir| identity(fleet_command("init", &layout, dir).args(["--rolling", "2"])));
    assert_ne!(ids[0], ids[1]);
    if ids[1] < ids[0] {
        ids.swap(0, 1);
        roots.swap(0, 1);
    }
    let ab = format!("{},{}", ids[0], ids[1]);
    let ba = format!("{},{}", ids[1], ids[0]);
    let fleet = identity(fleet_command("bind", &layout, &roots[0]).arg(ab));
    assert_eq!(
        identity(fleet_command("bind", &layout, &roots[1]).arg(ba)),
        fleet
    );
    let rolling = Rolling {
        map: layout,
        roots,
        ids,
        fleet,
    };

    let a0 = rolling.capture(
        0,
        &mut rolling.command(0, "status"),
        "a-genesis",
        "active",
        0,
    );
    let b0 = rolling.capture(
        1,
        &mut rolling.command(1, "status"),
        "b-genesis",
        "active",
        0,
    );
    assert_eq!(a0.head, b0.head);
    let genesis = [&a0, &b0];
    let active = [a0.path.as_path(), b0.path.as_path()];
    let [candidate_socket] = restart_ports::reserve().unwrap();
    let candidate_dir = root.store("rolling-candidate").unwrap();
    let candidate_pin = prepare(&candidate_dir);
    let candidate_port = restart_ports::release(candidate_socket);
    let candidate_entry = format!("{candidate_port}={candidate_pin}");
    let old_pin = cas_pins[0].as_str();
    let correct = [a0.head.as_str(), "0", old_pin, candidate_entry.as_str()];

    let initial_candidate = owner(&root, &candidate_dir, candidate_port);
    let duplicate = root.path().join("a-genesis-alias");
    fs::hard_link(&a0.path, &duplicate).unwrap();
    let foreign = root.path().join("foreign-genesis");
    let mutated = b0
        .stdout
        .replacen(&rolling.fleet, &other(&rolling.fleet), 1);
    assert_ne!(mutated, b0.stdout);
    fs::write(&foreign, mutated).unwrap();
    let invalid_receipts = [
        vec![active[0]],
        vec![active[0], duplicate.as_path()],
        vec![active[0], foreign.as_path()],
        vec![active[0], active[1], duplicate.as_path()],
    ];
    for invalid in &invalid_receipts {
        let mut append = rolling.command(0, "prepare");
        append.arg(&a0.head).arg(&candidate_entry).args(invalid);
        rolling.refuse(&mut append, genesis);
    }
    let mut duplicate_add = rolling.command(0, "prepare");
    duplicate_add
        .arg(&a0.head)
        .arg(format!("{candidate_entry},{candidate_entry}"))
        .args(active);
    rolling.refuse(&mut duplicate_add, genesis);

    // Make the intended refusal attributable to the new endpoint, rather
    // than to a still live owner or an invalid prior receipt.
    stop(initial_candidate);
    lose(lost).await;
    rolling.refuse(&mut rolling.replace(0, correct, &active), genesis);
    let candidate = owner(&root, &candidate_dir, candidate_port);

    let wrong_head = other(&a0.head);
    let wrong_candidate = format!("{candidate_port}={}", other(&candidate_pin));
    let occupied_cas = format!("{}={}", cas_ports[1], cas_pins[1]);
    let occupied_action = format!("{}={}", action_ports[0], action_pins[0]);
    let invalid_replacements: [[&str; 4]; 8] = [
        [&wrong_head, "0", old_pin, &candidate_entry],
        ["invalid-head", "0", old_pin, &candidate_entry],
        [&a0.head, "-1", old_pin, &candidate_entry],
        [&a0.head, "2", old_pin, &candidate_entry],
        [&a0.head, "0", &cas_pins[1], &candidate_entry],
        [&a0.head, "0", old_pin, &wrong_candidate],
        [&a0.head, "0", old_pin, &occupied_cas],
        [&a0.head, "0", old_pin, &occupied_action],
    ];
    for args in invalid_replacements {
        rolling.refuse(&mut rolling.replace(0, args, &active), genesis);
    }
    for invalid in &invalid_receipts {
        rolling.refuse(&mut rolling.replace(0, correct, invalid), genesis);
    }

    let a1 = rolling.capture(
        0,
        &mut rolling.replace(0, correct, &active),
        "a-prepared",
        "prepared",
        1,
    );
    assert_ne!(a1.head, a0.head);
    rolling.refuse(
        &mut rolling.transition(0, "activate", &a1.head, &[&a1.path, active[1]]),
        [&a1, &b0],
    );
    // These prior receipts also match an append on the other root. That
    // proposal conflicts with the prepared replacement on the first root.
    let mut conflict = rolling.command(1, "prepare");
    conflict.arg(&a0.head).arg(&candidate_entry).args(active);
    rolling.refuse(&mut conflict, [&a1, &b0]);
    conflict.arg(&a1.path);
    rolling.refuse(&mut conflict, [&a1, &b0]);
    rolling.refuse(&mut rolling.replace(1, correct, &active), [&a1, &b0]);
    rolling.refuse(
        rolling.replace(1, correct, &active).arg(&a0.path),
        [&a1, &b0],
    );
    let b1 = rolling.capture(
        1,
        rolling.replace(1, correct, &active).arg(&a1.path),
        "b-prepared",
        "prepared",
        1,
    );
    assert_eq!(b1.head, a1.head);
    let prepared = [a1.path.as_path(), b1.path.as_path()];
    let prepared_cut = [&a1, &b1];

    let mut append = rolling.command(0, "prepare");
    append.arg(&a1.head).arg(&candidate_entry).args(prepared);
    rolling.refuse(&mut append, prepared_cut);
    let phase_field = "\"phase\":\"prepared\"";
    assert!(b1.stdout.contains(phase_field));
    let wrong_phase = root.path().join("wrong-phase");
    fs::write(
        &wrong_phase,
        b1.stdout.replacen(phase_field, "\"phase\":\"base\"", 1),
    )
    .unwrap();
    let foreign_prepared = b1
        .stdout
        .replacen(&rolling.fleet, &other(&rolling.fleet), 1);
    assert_ne!(foreign_prepared, b1.stdout);
    fs::write(&foreign, foreign_prepared).unwrap();
    for (head, reports) in [
        (a0.head.as_str(), prepared.to_vec()),
        (a1.head.as_str(), vec![prepared[0]]),
        (a1.head.as_str(), vec![prepared[0], prepared[0]]),
        (a1.head.as_str(), vec![prepared[0], active[1]]),
        (a1.head.as_str(), vec![prepared[0], foreign.as_path()]),
        (a1.head.as_str(), vec![prepared[0], wrong_phase.as_path()]),
    ] {
        rolling.refuse(
            &mut rolling.transition(0, "activate", head, &reports),
            prepared_cut,
        );
    }
    rolling.refuse(
        &mut rolling.transition(0, "verify", &a1.head, &prepared),
        prepared_cut,
    );

    let a2 = rolling.capture(
        0,
        &mut rolling.transition(0, "activate", &a1.head, &[prepared[1], prepared[0]]),
        "a-active",
        "active",
        1,
    );
    assert_eq!(a2.head, a1.head);
    rolling.refuse(
        &mut rolling.transition(0, "activate", &a0.head, &prepared),
        [&a2, &b1],
    );
    rolling.refuse(
        &mut rolling.transition(0, "activate", &a1.head, &prepared),
        [&a2, &b1],
    );
    rolling.refuse(&mut rolling.replace(0, correct, &active), [&a2, &b1]);

    let b2 = rolling.capture(
        1,
        &mut rolling.transition(1, "activate", &a1.head, &[&a2.path, &b1.path]),
        "b-active",
        "active",
        1,
    );
    assert_eq!(b2.head, a2.head);
    let verified = setup(&mut rolling.transition(1, "verify", &b2.head, &[&a2.path, &b2.path]));
    assert_eq!(verified, b2.stdout);
    rolling.unchanged([&a2, &b2]);
    assert_eq!(fs::read(rolling.map).unwrap(), map_bytes);
    for service in actions.into_iter().chain([survivor, candidate]) {
        stop(service);
    }
}

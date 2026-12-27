//! A received prepare report survives loss of its edge process.
use super::{
    Blob, Client, Code, START, Service, TestRoot, action_result, authority, command, digest,
    fleet_command, member_list, placement_oracle, prepare, restart_ports, setup, stop, timeout,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    fs, os::unix::process::ExitStatusExt as _, path::Path, process::Command, time::Duration,
};

fn capture(cmd: &mut Command, file: &Path) -> Value {
    let stdout = setup(cmd);
    let line = stdout.strip_suffix('\n').expect("LF-terminated receipt");
    assert!(!line.contains('\n'));
    let receipt = serde_json::from_str(line).expect("one fleet receipt");
    fs::write(file, stdout).unwrap();
    receipt
}

fn moved(label: &str, target: &placement_oracle::Placement) -> Blob {
    for nonce in 0..128 {
        let bytes = format!("prepared reopen {label} {nonce}");
        if target.route(&Sha256::digest(bytes.as_bytes()).into()) == 1 {
            return Blob::new(bytes.as_bytes());
        }
    }
    panic!("no moved digest for {label}");
}

fn crash(mut edge: Service) {
    let exit = edge.crash(START).expect("kill and reap the prepared edge");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fleet_prepared_root_reopens_during_peer_activation() {
    timeout(Duration::from_secs(100), exercise())
        .await
        .expect("prepared fleet reopen deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("layout");
    let states = ["left", "right"].map(|name| root.path().join(name));
    let [old_dir, new_dir, ac_left_dir, ac_right_dir] =
        ["old-cas", "new-cas", "ac-left", "ac-right"].map(|name| root.store(name).unwrap());
    let [old_pin, new_pin, left_pin, right_pin] =
        [&old_dir, &new_dir, &ac_left_dir, &ac_right_dir].map(|dir| prepare(dir));
    // CAS processes stay up, so only the action layout needs reserved ports.
    let start_cas = |dir: &Path| {
        let mut cmd = command();
        cmd.arg(dir)
            .arg("0")
            .env("FORGE_REQUIRE_EXISTING_STORE", "1")
            .env("FORGE_PREFILL_SOURCE", "1");
        root.start(cmd, START).expect("prepared CAS owner")
    };
    let old = start_cas(&old_dir);
    let new = start_cas(&new_dir);
    let [ac_left, ac_right] = restart_ports::reserve().unwrap();
    let action_ports = [&ac_left, &ac_right].map(|socket| socket.local_addr().unwrap().port());
    setup(
        command()
            .arg("disposable-layout")
            .arg(&map)
            .arg(format!("{}={old_pin}", old.ready.address.port()))
            .arg(member_list(action_ports, &[left_pin, right_pin])),
    );
    for (port, dir) in action_ports.into_iter().zip([&ac_left_dir, &ac_right_dir]) {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&map)
                .arg(port.to_string())
                .arg(dir),
        );
    }
    let ac_left = authority(&root, &map, restart_ports::release(ac_left), &ac_left_dir);
    let ac_right = authority(&root, &map, restart_ports::release(ac_right), &ac_right_dir);

    let ids = states.each_ref().map(|state| {
        setup(fleet_command("init", &map, state).args(["--fleet", "2"]))
            .trim_end()
            .to_owned()
    });
    assert_ne!(ids[0], ids[1]);
    let roster = ids.join(",");
    let bind = |i: usize| setup(fleet_command("bind", &map, &states[i]).arg(&roster));
    let fleet = bind(0);
    assert_eq!(bind(1), fleet);
    let start = |i: usize| {
        let mut cmd = fleet_command("edge", &map, &states[i]);
        cmd.args(["0", "--fleet", fleet.trim_end()]);
        root.start(cmd, START).expect("fleet edge ready")
    };
    let a = start(0);
    let b = start(1);
    let active = Client::new(&a);
    let target = placement_oracle::Placement::initial(1)
        .unwrap()
        .append(1)
        .unwrap();
    let old_only = moved("before prepare", &target);
    let new_only = moved("peer active", &target);
    let prepared_write = moved("reopened prepared", &target);
    let active_write = moved("reopened active", &target);
    active.put(&[&old_only]).await;

    let [a_prepare, b_prepare, a_active, b_active] =
        ["a.prepared", "b.prepared", "a.active", "b.active"].map(|n| root.path().join(n));
    let addition = format!("{}={new_pin}", new.ready.address.port());
    let prepare = |i: usize, path: &Path| {
        capture(
            fleet_command("prepare", &map, &states[i]).arg(&addition),
            path,
        )
    };
    let a_plan = prepare(0, &a_prepare);
    let b_plan = prepare(1, &b_prepare);
    assert_eq!(a_plan["phase"], "prepared");
    assert_eq!(b_plan["phase"], "prepared");
    assert_eq!(a_plan["root_id"].as_str(), Some(ids[0].as_str()));
    assert_eq!(b_plan["root_id"].as_str(), Some(ids[1].as_str()));
    let stage = a_plan["stage_sha256"].as_str().expect("prepared stage");
    assert_eq!(b_plan["stage_sha256"], stage);
    let activate = |i: usize| {
        let mut cmd = fleet_command("activate", &map, &states[i]);
        cmd.arg(stage);
        cmd
    };
    crash(b);
    let a_report = capture(activate(0).args([&a_prepare, &b_prepare]), &a_active);
    assert_eq!(a_report["phase"], "active");
    active.put(&[&new_only]).await;
    let key = digest(b"action spanning fleet placement during prepared reopen");
    let action = action_result(&[&old_only, &new_only], None);
    assert_eq!(active.update(&key, &action).await.unwrap(), action);

    // The first request on the restarted prepared root needs both routes.
    let b = start(1);
    let prepared = Client::new(&b);
    let (a_hit, b_hit) = tokio::join!(active.action(&key), prepared.action(&key));
    assert_eq!(a_hit.unwrap(), action);
    assert_eq!(b_hit.unwrap(), action);
    prepared.put(&[&prepared_write]).await;
    drop(prepared);
    crash(b);

    // The restarted process's adoption guard must be gone after it exits.
    // Activation can confirm the durable cut while this root is offline.
    let b_report = capture(activate(1).args([&a_active, &b_prepare]), &b_active);
    let mut expected = b_plan;
    expected["phase"] = Value::from("active");
    assert_eq!(b_report, expected);
    let b = start(1);
    let reopened = Client::new(&b);
    reopened.put(&[&active_write]).await;
    assert_eq!(reopened.action(&key).await.unwrap(), action);
    let all = [&old_only, &new_only, &prepared_write, &active_write];
    active.read(&all, &[Code::Ok; 4]).await;
    Client::new(&old)
        .read(&all, &[Code::Ok, Code::NotFound, Code::Ok, Code::NotFound])
        .await;
    Client::new(&new)
        .read(&all, &[Code::NotFound, Code::Ok, Code::NotFound, Code::Ok])
        .await;
    let verified = setup(
        fleet_command("verify", &map, &states[1])
            .arg(stage)
            .args([&b_active, &a_active]),
    );
    assert_eq!(serde_json::from_str::<Value>(&verified).unwrap(), expected);
    drop((active, reopened));
    for service in [a, b, ac_left, ac_right, old, new] {
        stop(service);
    }
}

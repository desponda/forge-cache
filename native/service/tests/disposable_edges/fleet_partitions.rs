//! A lost base edge cannot be counted as prepared merely because its peer is ready.
use super::{
    Blob, Client, Code, START, Service, TestRoot, action_result, authority, command, digest,
    fleet_command, lose, member_list, owner, prepare, process, restart_ports, setup, stop, timeout,
};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    fs,
    net::TcpListener,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

fn single_line(stdout: &str) -> &str {
    let line = stdout.strip_suffix('\n').expect("LF-terminated receipt");
    assert!(!line.contains('\n'), "{stdout:?}");
    line
}

fn hex(line: &str) -> &str {
    assert_eq!(line.len(), 64);
    assert!(line.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    assert!(line.bytes().any(|b| b != b'0'));
    line
}

fn receipt(cmd: &mut Command, path: &Path) -> Value {
    let stdout = setup(cmd);
    let output = serde_json::from_str(single_line(&stdout)).expect("one fleet receipt");
    fs::write(path, stdout).unwrap();
    output
}

fn refuse(cmd: &mut Command) {
    let output = process::output(cmd, START, 4096).expect("bounded activation refusal");
    assert_eq!(output.status.code(), Some(1), "{cmd:?}: {output:?}");
    assert!(output.stdout.is_empty(), "{cmd:?}: {output:?}");
    assert!(!output.stderr.is_empty(), "{cmd:?}: {output:?}");
}

fn edge(root: &TestRoot, map: &Path, state: &Path, port: u16, fleet: &str) -> Service {
    let mut cmd = fleet_command("edge", map, state);
    cmd.arg(port.to_string()).args(["--fleet", fleet]);
    let service = root.start(cmd, START).expect("fleet edge startup");
    assert_eq!(service.ready.address.port(), port);
    service
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fleet_requires_a_lost_base_edges_prepare_receipt() {
    timeout(Duration::from_secs(100), exercise())
        .await
        .expect("fleet partition fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("layout");
    let states = ["edge-a-state", "edge-b-state"].map(|name| root.path().join(name));
    let [old_dir, new_dir, ac_a_dir, ac_b_dir] =
        ["old-cas", "new-cas", "ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let [old_pin, new_pin, ac_a_pin, ac_b_pin] =
        [&old_dir, &new_dir, &ac_a_dir, &ac_b_dir].map(|dir| prepare(dir));
    let [
        old_socket,
        new_socket,
        ac_a_socket,
        ac_b_socket,
        left_socket,
        right_socket,
    ] = restart_ports::reserve().unwrap();
    let port = |socket: &TcpListener| socket.local_addr().unwrap().port();
    let action_ports = [&ac_a_socket, &ac_b_socket].map(port);
    setup(
        command()
            .arg("disposable-layout")
            .arg(&map)
            .arg(format!("{}={old_pin}", port(&old_socket)))
            .arg(member_list(action_ports, &[ac_a_pin, ac_b_pin])),
    );
    for (port, dir) in action_ports.into_iter().zip([&ac_a_dir, &ac_b_dir]) {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&map)
                .arg(port.to_string())
                .arg(dir),
        );
    }
    let old = owner(&root, &old_dir, restart_ports::release(old_socket));
    let new = owner(&root, &new_dir, restart_ports::release(new_socket));
    let ac_a = authority(&root, &map, restart_ports::release(ac_a_socket), &ac_a_dir);
    let ac_b = authority(&root, &map, restart_ports::release(ac_b_socket), &ac_b_dir);
    let map_bytes = fs::read(&map).unwrap();
    let base_sha = format!("{:x}", Sha256::digest(&map_bytes));
    let addition = format!("{}={new_pin}", new.ready.address.port());
    let ids = states.each_ref().map(|state| {
        let output = setup(fleet_command("init", &map, state).args(["--fleet", "2"]));
        hex(single_line(&output)).to_owned()
    });
    assert_ne!(ids[0], ids[1]);
    let rosters = [ids.join(","), format!("{},{}", ids[1], ids[0])];
    let membership = std::array::from_fn::<_, 2, _>(|i| {
        let output = setup(fleet_command("bind", &map, &states[i]).arg(&rosters[i]));
        hex(single_line(&output)).to_owned()
    });
    assert_eq!(membership[0], membership[1]);
    let fleet = &membership[0];

    let a_service = edge(
        &root,
        &map,
        &states[0],
        restart_ports::release(left_socket),
        fleet,
    );
    let right_port = restart_ports::release(right_socket);
    let b_service = edge(&root, &map, &states[1], right_port, fleet);
    let a = Client::new(&a_service);
    let b = Client::new(&b_service);
    let origin = Client::new(&old);
    let candidate = Client::new(&new);
    let path = |name: &str| root.path().join(name);
    let expected = |i: usize, phase: &str, stage: Option<&str>| {
        json!({
            "phase": phase,
            "base_sha256": base_sha,
            "stage_sha256": stage,
            "root_id": ids[i],
            "fleet_sha256": fleet,
            "original_owners": 1,
            "target_owners": if stage.is_some() { 2 } else { 1 },
            "moved_buckets": if stage.is_some() { 32768 } else { 0 },
            "total_buckets": 65536,
        })
    };
    let b_base = path("b-base.json");
    assert_eq!(
        receipt(&mut fleet_command("status", &map, &states[1]), &b_base),
        expected(1, "base", None)
    );

    // These witnesses move in the equal-weight 1-to-2 append.
    let before = Blob::new(b"growth old moved 0");
    let during = Blob::new(b"growth new only 0");
    let after = Blob::new(b"growth failed upload 0");
    let key = digest(b"fleet partition retained result");
    let action = action_result(&[&before], None);
    a.put(&[&before]).await;
    assert_eq!(a.update(&key, &action).await.unwrap(), action);
    assert_eq!(b.action(&key).await.unwrap(), action);

    let a_ready = path("a-prepared.json");
    let prepared = receipt(
        fleet_command("prepare", &map, &states[0]).arg(&addition),
        &a_ready,
    );
    let stage = hex(prepared["stage_sha256"].as_str().unwrap());
    assert_eq!(prepared, expected(0, "prepared", Some(stage)));
    let transition = |verb: &str, i: usize, files: &[&PathBuf]| {
        let mut cmd = fleet_command(verb, &map, &states[i]);
        cmd.arg(stage).args(files);
        cmd
    };
    refuse(&mut transition("activate", 0, &[&a_ready, &b_base]));
    for client in [&a, &b] {
        assert_eq!(client.action(&key).await.unwrap(), action);
    }

    b.put(&[&during]).await;
    a.read(&[&during], &[Code::Ok]).await;

    // B has issued no prepare command and its only receipt is still base.
    // Reap it and prove the endpoint is down before attempting activation.
    drop(b);
    lose(b_service).await;
    refuse(&mut transition("activate", 0, &[&a_ready]));
    let a_status = path("a-status.json");
    assert_eq!(
        receipt(&mut fleet_command("status", &map, &states[0]), &a_status),
        prepared
    );
    a.read(&[&during], &[Code::Ok]).await;
    origin.read(&[&before, &during], &[Code::Ok; 2]).await;
    candidate
        .read(&[&before, &during], &[Code::NotFound; 2])
        .await;

    let b_service = edge(&root, &map, &states[1], right_port, fleet);
    let b = Client::new(&b_service);
    assert_eq!(
        receipt(&mut fleet_command("status", &map, &states[1]), &b_base),
        expected(1, "base", None)
    );
    assert_eq!(b.action(&key).await.unwrap(), action);
    b.read(&[&during], &[Code::Ok]).await;
    let b_ready = path("b-prepared.json");
    assert_eq!(
        receipt(
            fleet_command("prepare", &map, &states[1]).arg(&addition),
            &b_ready
        ),
        expected(1, "prepared", Some(stage))
    );
    candidate
        .read(&[&before, &during], &[Code::NotFound; 2])
        .await;

    let a_active = path("a-active.json");
    assert_eq!(
        receipt(
            &mut transition("activate", 0, &[&b_ready, &a_ready]),
            &a_active
        ),
        expected(0, "active", Some(stage))
    );
    refuse(&mut transition("verify", 0, &[&a_active, &b_ready]));
    let b_active = path("b-active.json");
    assert_eq!(
        receipt(
            &mut transition("activate", 1, &[&a_active, &b_ready]),
            &b_active
        ),
        expected(1, "active", Some(stage))
    );
    assert_eq!(
        receipt(
            &mut transition("verify", 1, &[&b_active, &a_active]),
            &path("verified.json")
        ),
        expected(1, "active", Some(stage))
    );

    b.put(&[&after]).await;
    candidate.read(&[&after], &[Code::Ok]).await;
    origin.read(&[&after], &[Code::NotFound]).await;
    a.read(&[&before, &during, &after], &[Code::Ok; 3]).await;
    assert_eq!(a.action(&key).await.unwrap(), action);
    assert_eq!(fs::read(&map).unwrap(), map_bytes);

    for service in [a_service, b_service, ac_a, ac_b, old, new] {
        stop(service);
    }
}

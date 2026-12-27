//! Hold an admitted CAS write on its old route while both live edges promote.
use super::{
    Blob, Client, Code, START, Service, TestRoot, action_result, authority, command, digest,
    member_list, owner, prepare, restart_ports, setup, stop,
};
use serde_json::Value;
use std::{path::Path, process::Command, time::Duration};
use tokio::time::timeout;

#[allow(dead_code)]
#[path = "../live_growth/gate.rs"]
mod gate;

use gate::{Gate, WriteKind};

fn live(verb: &str, map: &Path, state: &Path) -> Command {
    let mut cmd = command();
    cmd.arg(verb).arg(map).arg(state);
    cmd
}

fn report(cmd: &mut Command) -> Value {
    let output = setup(cmd);
    assert_eq!(output.lines().count(), 1, "{output:?}");
    serde_json::from_str(&output).expect("one growth report")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_live_activation_preserves_an_inflight_old_route_write() {
    timeout(Duration::from_secs(60), exercise())
        .await
        .expect("live edge overlap fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("layout");
    let state = root.path().join("live-state");
    let [base_dir, candidate_dir, ac_a_dir, ac_b_dir] =
        ["base", "candidate", "ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let base_pin = prepare(&base_dir);
    let candidate_pin = prepare(&candidate_dir);
    assert_ne!(base_pin, candidate_pin);

    let [base_sock, candidate_sock, ac_a_sock, ac_b_sock] = restart_ports::reserve().unwrap();
    let base = owner(&root, &base_dir, restart_ports::release(base_sock));
    let candidate = owner(
        &root,
        &candidate_dir,
        restart_ports::release(candidate_sock),
    );
    let gate = Gate::start(base.ready.address).await;
    let action_ports = [&ac_a_sock, &ac_b_sock].map(|socket| socket.local_addr().unwrap().port());
    let action_pins = [&ac_a_dir, &ac_b_dir].map(|dir| prepare(dir));
    setup(
        command()
            .arg("disposable-layout")
            .arg(&map)
            .arg(format!("{}={base_pin}", gate.port))
            .arg(member_list(action_ports, &action_pins)),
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
    let ac_a = authority(&root, &map, restart_ports::release(ac_a_sock), &ac_a_dir);
    let ac_b = authority(&root, &map, restart_ports::release(ac_b_sock), &ac_b_dir);
    setup(&mut live("disposable-live-init", &map, &state));
    let start_edge = || {
        let mut cmd = live("disposable-live-edge", &map, &state);
        cmd.arg("0");
        root.start(cmd, START).expect("live edge ready")
    };
    let left: Service = start_edge();
    let right = start_edge();
    assert_ne!(left.ready.address, right.ready.address);
    let a = Client::new(&left);
    let b = Client::new(&right);
    let old_owner = Client::new(&base);
    let new_owner = Client::new(&candidate);

    // Independent one-to-two placement v1 witnesses. Buckets 20507,
    // 16216 and 25094 all move to the new member.
    let old = Blob::new(b"live inflight old output 0");
    let held_blob = Blob::new(b"live inflight held batch 0");
    let fresh = Blob::new(b"live inflight post-activation write 1");
    let key = digest(b"live inflight action");
    let action = action_result(&[&old], None);
    a.put(&[&old]).await;
    assert_eq!(a.update(&key, &action).await.unwrap(), action);
    assert_eq!(b.action(&key).await.unwrap(), action);

    let mut expected = report(live("disposable-live-prepare", &map, &state).arg(format!(
        "{}={candidate_pin}",
        candidate.ready.address.port()
    )));
    assert_eq!(expected["phase"], "prepared");
    assert_eq!(expected["moved_buckets"], 32768);
    let mut activate = live("disposable-live-activate", &map, &state);
    activate.arg(expected["stage_sha256"].as_str().unwrap());
    expected["phase"] = Value::from("active");

    let (arrived, mut release) = gate.arm();
    let batch = [&held_blob];
    let held = a.write(&batch, &[Code::Ok]);
    tokio::pin!(held);
    tokio::select! {
        result = &mut held => panic!("write finished before reaching the old owner: {result:?}"),
        result = timeout(START, arrived) => assert_eq!(
            result.expect("old route dispatch deadline").expect("old route write received"),
            WriteKind::Batch
        ),
    }

    // The relay observed the old route RPC before passing its body to the
    // owner. Leave that write pending while the real CLI and another edge
    // make progress. The gate's own four-second deadline bounds this overlap.
    let promote_and_write = async {
        let (active, warm) = tokio::join!(
            tokio::task::spawn_blocking(move || report(&mut activate)),
            b.action(&key)
        );
        assert_eq!(active.unwrap(), expected);
        assert_eq!(warm.unwrap(), action);
        b.put(&[&fresh]).await;
        let pending = [&held_blob, &fresh];
        tokio::join!(
            old_owner.read(&pending, &[Code::NotFound, Code::NotFound]),
            new_owner.read(&pending, &[Code::NotFound, Code::Ok])
        );
    };
    tokio::select! {
        result = &mut held => panic!("old route finished before the gate opened: {result:?}"),
        () = release.closed() => panic!("old route gate closed during activation"),
        () = promote_and_write => {}
    }

    release
        .send(())
        .expect("release old route after confirmed activation");
    held.await
        .expect("original caller receives its exact acknowledgement");
    let settled = [&old, &held_blob, &fresh];
    tokio::join!(
        old_owner.read(&settled, &[Code::Ok, Code::Ok, Code::NotFound]),
        new_owner.read(&settled, &[Code::NotFound, Code::NotFound, Code::Ok])
    );
    for client in [&a, &b] {
        client.read(&[&held_blob, &fresh], &[Code::Ok; 2]).await;
        assert_eq!(client.action(&key).await.unwrap(), action);
    }
    assert_eq!(
        report(&mut live("disposable-live-status", &map, &state)),
        expected
    );
    for service in [left, right, ac_a, ac_b, base, candidate] {
        stop(service);
    }
}

//! An active disposable edge may fall back on a moved miss, but never
//! on corrupt primary data or to a second destination for a write.
use super::{
    Blob, Client, START, Service, TestRoot, action_result, authority, command, digest, lose,
    member_list, miss, owner, prepare, replace_leaf, restart_ports, setup, stop,
};
use serde_json::Value;
use std::{path::Path, process::Command, time::Duration};
use tokio::time::timeout;
use tonic::Code;

fn live(verb: &str, map: &Path, state: &Path) -> Command {
    let mut command = command();
    command.arg(verb).arg(map).arg(state);
    command
}

fn edge(root: &TestRoot, map: &Path, state: &Path) -> Service {
    let mut command = live("disposable-live-edge", map, state);
    command.arg("0");
    root.start(command, START).expect("disposable live edge")
}

fn hex_digest(value: &Value) -> &str {
    let hex = value.as_str().expect("placement fingerprint");
    assert_eq!(hex.len(), 64);
    assert!(
        hex.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    hex
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("layout");
    let state = root.path().join("live");

    let [old_dir, new_dir, ac_a_dir, ac_b_dir] =
        ["old-cas", "new-cas", "ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let old_pin = prepare(&old_dir);
    let new_pin = prepare(&new_dir);
    let action_pins = [&ac_a_dir, &ac_b_dir].map(|dir| prepare(dir));

    let [old_socket, new_socket, ac_a_socket, ac_b_socket] = restart_ports::reserve().unwrap();
    let old_port = old_socket.local_addr().unwrap().port();
    let new_port = new_socket.local_addr().unwrap().port();
    let action_ports = [&ac_a_socket, &ac_b_socket].map(|s| s.local_addr().unwrap().port());
    setup(
        command()
            .arg("disposable-layout")
            .arg(&map)
            .arg(format!("{old_port}={old_pin}"))
            .arg(member_list(action_ports, &action_pins)),
    );
    let original_map = std::fs::read(&map).unwrap();
    for (port, dir) in action_ports.into_iter().zip([&ac_a_dir, &ac_b_dir]) {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&map)
                .arg(port.to_string())
                .arg(dir),
        );
    }
    let ac_a = authority(&root, &map, restart_ports::release(ac_a_socket), &ac_a_dir);
    let ac_b = authority(&root, &map, restart_ports::release(ac_b_socket), &ac_b_dir);
    let old = owner(&root, &old_dir, restart_ports::release(old_socket));
    let new = owner(&root, &new_dir, restart_ports::release(new_socket));

    // Known one-to-two placement v1 witnesses. The three moved digests
    // use buckets 40143, 1518 and 29979. The retained buckets are 1173 and 40563.
    let moved = Blob::new(b"growth old moved 0");
    let retained = Blob::new(b"growth unmoved 0");
    let new_only = Blob::new(b"growth new only 0");
    let failed = Blob::new(b"growth failed upload 0");
    let healthy = Blob::new(b"growth surviving upload 0");

    setup(&mut live("disposable-live-init", &map, &state));
    let base: Value =
        serde_json::from_str(&setup(&mut live("disposable-live-status", &map, &state))).unwrap();
    assert_eq!(base["phase"], "base");
    assert!(base["stage_sha256"].is_null());
    let base_sha = hex_digest(&base["base_sha256"]);
    let base_edge = edge(&root, &map, &state);
    Client::new(&base_edge).put(&[&moved, &retained]).await;
    stop(base_edge);

    let prepared: Value = serde_json::from_str(&setup(
        live("disposable-live-prepare", &map, &state).arg(format!("{new_port}={new_pin}")),
    ))
    .unwrap();
    assert_eq!(prepared["phase"], "prepared");
    assert_eq!(prepared["base_sha256"], base_sha);
    assert_eq!(prepared["original_owners"], 1);
    assert_eq!(prepared["target_owners"], 2);
    assert_eq!(prepared["moved_buckets"], 32768);
    assert_eq!(prepared["total_buckets"], 65536);
    let stage_sha = hex_digest(&prepared["stage_sha256"]);
    let prepared_edge = edge(&root, &map, &state);
    let active: Value = serde_json::from_str(&setup(
        live("disposable-live-activate", &map, &state).arg(stage_sha),
    ))
    .unwrap();
    let mut expected = prepared;
    expected["phase"] = Value::from("active");
    assert_eq!(active, expected);

    let client = Client::new(&prepared_edge);
    client.put(&[&new_only]).await;
    let base_owner = Client::new(&old);
    base_owner
        .read(
            &[&moved, &retained, &new_only],
            &[Code::Ok, Code::Ok, Code::NotFound],
        )
        .await;
    Client::new(&new)
        .read(
            &[&moved, &retained, &new_only],
            &[Code::NotFound, Code::NotFound, Code::Ok],
        )
        .await;

    lose(new).await;
    drop(client);
    stop(prepared_edge);
    // Establish an opening refusal on the new owner, without depending on
    // how a previously connected channel reports the owner's process exit.
    let degraded = edge(&root, &map, &state);
    let client = Client::new(&degraded);
    client
        .read(
            &[&moved, &new_only, &retained, &moved],
            &[Code::Ok, Code::NotFound, Code::Ok, Code::Ok],
        )
        .await;
    client
        .missing(&[&moved, &retained, &new_only], &[&new_only])
        .await;
    client.stream(&moved, 1, 4, Code::Ok).await;
    client.stream(&new_only, 0, 0, Code::NotFound).await;

    client
        .write(&[&failed, &healthy], &[Code::Unavailable, Code::Ok])
        .await
        .unwrap();
    base_owner
        .read(&[&failed, &healthy], &[Code::NotFound, Code::Ok])
        .await;
    let key = digest(b"growth action whose upload was refused");
    let result = action_result(&[&failed, &healthy], None);
    assert_eq!(
        client.update(&key, &result).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    miss(&client, &key).await;
    drop(client);
    stop(degraded);

    // The added owner's only committed object is new_only. Give the old
    // owner an exact copy, then damage one byte on the stopped primary.
    // A fallback on DataLoss would incorrectly return this valid old copy.
    base_owner.put(&[&new_only]).await;
    base_owner.read(&[&new_only], &[Code::Ok]).await;
    let mut damaged = new_only.data.clone();
    damaged[0] ^= 1;
    replace_leaf(&new_dir, &new_only.data, &damaged);
    let new = owner(&root, &new_dir, new_port);
    Client::new(&new)
        .read(&[&new_only], &[Code::DataLoss])
        .await;
    let fault = edge(&root, &map, &state);
    let client = Client::new(&fault);
    client
        .read(
            &[&moved, &new_only, &healthy, &new_only],
            &[Code::Ok, Code::DataLoss, Code::Ok, Code::DataLoss],
        )
        .await;
    client.stream(&new_only, 0, 0, Code::DataLoss).await;
    drop(client);
    stop(fault);
    stop(new);

    replace_leaf(&new_dir, &damaged, &new_only.data);
    let new = owner(&root, &new_dir, new_port);
    let recovered = edge(&root, &map, &state);
    let client = Client::new(&recovered);
    client
        .read(&[&moved, &new_only, &healthy], &[Code::Ok; 3])
        .await;
    client.put(&[&failed]).await;
    Client::new(&new).read(&[&failed], &[Code::Ok]).await;
    // The previously rejected action must still miss even when its entire
    // dependency closure can now verify. Do not resubmit the action.
    miss(&client, &key).await;
    assert_eq!(std::fs::read(&map).unwrap(), original_map);

    drop((client, base_owner));
    for service in [recovered, new, old, ac_a, ac_b] {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_live_active_loss_preserves_moved_fallback_and_hard_errors() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("disposable live loss fixture deadline");
}

//! The immutable layout supports live, CAS-only capacity observations.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use serde_json::{Value, json};
use std::{
    fs,
    io::ErrorKind,
    net::{Ipv4Addr, TcpListener},
    os::unix::process::ExitStatusExt as _,
    path::Path,
    process::{Command, Output},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::Code;
use wire_client::{Blob, Client, digest};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(6);

fn cli(verb: &str, file: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(verb)
        .arg(file);
    command
}

fn output(command: &mut Command) -> Output {
    process::output(command, START, 8192).expect("bounded capacity fixture command")
}

fn setup(command: &mut Command) -> String {
    let result = output(command);
    assert!(result.status.success(), "{command:?}: {result:?}");
    String::from_utf8(result.stdout).unwrap()
}

fn prepare(dir: &Path) -> String {
    let pin = setup(&mut cli("prepare-member", dir));
    pin.strip_suffix('\n').unwrap().to_owned()
}

fn start_owner(root: &TestRoot, dir: &Path) -> Service {
    let mut command = root.owner(dir, 0);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_PREFILL_SOURCE", "1")
        .env("FORGE_INVENTORY_PORT", "0");
    root.start(command, START).unwrap()
}

fn inspect(layout: &Path, strict: bool, expected_code: i32) -> Value {
    let mut command = cli("disposable-edge-capacity", layout);
    if strict {
        command.arg("--require-writable");
    }
    let result = output(&mut command);
    assert_eq!(result.status.code(), Some(expected_code), "{result:?}");
    let report: Value = serde_json::from_slice(&result.stdout)
        .expect("one capacity JSON report even on strict refusal");
    assert_eq!(report["schema"], "forge-disposable-capacity-v1");
    assert_eq!(report["copies"], 1);
    let owners = report["owners"].as_array().unwrap();
    assert_eq!(owners.len(), 2, "the report must only contain CAS slots");
    for (slot, owner) in owners.iter().enumerate() {
        assert_eq!(owner["slot"], slot);
    }
    report
}

fn blob(slot: u8, bytes: usize) -> Blob {
    for tag in 1..=128 {
        let data = vec![tag; bytes];
        let prefix = u8::from_str_radix(&digest(&data).hash[..2], 16).unwrap();
        if prefix % 2 == slot {
            return Blob::new(&data);
        }
    }
    panic!("no test digest for slot {slot}");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let dirs = ["cas0", "cas1", "other-pin"].map(|name| root.store(name).unwrap());
    let [pin0, pin1, wrong_pin] = dirs.each_ref().map(|path| prepare(path));
    let mut owners = [start_owner(&root, &dirs[0]), start_owner(&root, &dirs[1])];
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());

    // Reserve two distinct action ports, but run no action service. Any
    // connection queued there is an unexpected probe, even if it times out.
    let action_sockets: [_; 2] = std::array::from_fn(|_| {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        listener
    });
    let actions = action_sockets
        .each_ref()
        .map(|listener| listener.local_addr().unwrap().port());
    let action_members = format!("{0}={2:064x},{1}={3:064x}", actions[0], actions[1], 1, 2);

    let layout = root.path().join("layout");
    let foreign = root.path().join("wrong-pin.layout");
    for (path, second_pin) in [(&layout, &pin1), (&foreign, &wrong_pin)] {
        let cas_members = format!("{}={pin0},{}={second_pin}", ports[0], ports[1]);
        setup(cli("disposable-layout", path).args([&cas_members, &action_members]));
    }
    let layout_bytes = fs::read(&layout).unwrap();
    let edges: [_; 2] = std::array::from_fn(|_| {
        let mut command = cli("disposable-edge", &layout);
        command.arg("0");
        root.start(command, START).unwrap()
    });
    let clients = edges.each_ref().map(Client::new);
    let kept = blob(0, 257);
    let second = blob(1, 389);
    clients[0].put(&[&kept, &second]).await;
    clients[1].read(&[&kept, &second], &[Code::Ok; 2]).await;

    let complete = inspect(&layout, true, 0);
    assert_eq!(complete["complete"], true);
    assert_eq!(complete["observed_owners"], 2);
    for (slot, bytes) in ["257", "389"].into_iter().enumerate() {
        let row = &complete["owners"][slot];
        assert_eq!(row["status"], "ok");
        assert_eq!(row["capacity"]["indexed_chunk_bytes"], bytes);
    }
    assert_eq!(complete["totals"]["indexed_chunk_bytes"], "646");

    // A second immutable layout deliberately expects a different pin at
    // the listening CAS address. The edges keep serving the original map.
    let rejected = inspect(&foreign, true, 1);
    assert_eq!(rejected["complete"], false);
    assert_eq!(rejected["observed_owners"], 1);
    assert_eq!(
        rejected["owners"][1],
        json!({"slot": 1, "status": "identity_mismatch", "capacity": null})
    );

    let exit = owners[1].crash(START).unwrap();
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    let incomplete = inspect(&layout, false, 0);
    assert_eq!(incomplete["complete"], false);
    assert_eq!(incomplete["observed_owners"], 1);
    assert!(matches!(
        incomplete["owners"][1]["status"].as_str(),
        Some("transport_error" | "timeout")
    ));
    assert_eq!(incomplete["owners"][1]["capacity"], Value::Null);
    let strict = inspect(&layout, true, 1);
    assert_eq!(strict["complete"], false);
    assert_eq!(strict["observed_owners"], 1);
    assert_eq!(strict["owners"][1]["capacity"], Value::Null);
    for report in [rejected, incomplete, strict] {
        assert_eq!(
            report["owners"][0]["capacity"]["indexed_chunk_bytes"],
            "257"
        );
        assert_eq!(
            report["totals"],
            json!({
                "indexed_chunk_bytes": null,
                "payload_allocated_bytes": null,
                "index_allocated_bytes": null,
            })
        );
    }

    for client in &clients {
        client.read(&[&kept], &[Code::Ok]).await;
    }
    for socket in action_sockets {
        assert_eq!(socket.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    }
    assert_eq!(fs::read(&layout).unwrap(), layout_bytes);

    drop(clients);
    let [mut survivor, _] = owners;
    for mut edge in edges {
        assert!(edge.terminate(START).unwrap().status.success());
    }
    assert!(survivor.terminate(START).unwrap().status.success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn edge_capacity_samples_only_pinned_cas_while_both_edges_serve() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("live edge capacity fixture deadline");
}

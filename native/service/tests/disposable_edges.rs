//! Two independent edges must agree on one-copy action records and live closures.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[path = "disposable_edges/action_turnover.rs"]
mod action_turnover;
#[path = "disposable_edges/cas_window.rs"]
mod cas_window;
#[path = "disposable_edges/fleet_adoption.rs"]
mod fleet_adoption;
#[path = "disposable_edges/fleet_partitions.rs"]
mod fleet_partitions;
#[path = "disposable_edges/fleet_prepared_reopen.rs"]
mod fleet_prepared_reopen;
#[path = "disposable_edges/fleet_refusals.rs"]
mod fleet_refusals;
#[path = "disposable_edges/fleet_reopen.rs"]
mod fleet_reopen;
#[path = "disposable_edges/growth.rs"]
mod growth;
#[path = "disposable_edges/growth_adoption.rs"]
mod growth_adoption;
#[path = "disposable_edges/growth_capacity.rs"]
mod growth_capacity;
#[path = "disposable_edges/growth_cli.rs"]
mod growth_cli;
#[path = "disposable_edges/growth_failure.rs"]
mod growth_failure;
#[path = "disposable_edges/growth_inflight.rs"]
mod growth_inflight;
#[path = "disposable_edges/growth_proof.rs"]
mod growth_proof;
#[path = "disposable_edges/growth_stream.rs"]
mod growth_stream;
#[path = "disposable_edges/handoff.rs"]
mod handoff;
#[allow(dead_code)]
#[path = "../examples/prefill-load/oracle.rs"]
mod placement_oracle;
#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[path = "support/restart_ports.rs"]
mod restart_ports;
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

#[path = "disposable_edges/hot_growth.rs"]
mod hot_growth;
#[path = "disposable_edges/hot_large.rs"]
mod hot_large;
#[path = "disposable_edges/hot_owner_loss.rs"]
mod hot_owner_loss;
#[path = "disposable_edges/hot_phase.rs"]
mod hot_phase;
#[path = "disposable_edges/hot_reads.rs"]
mod hot_reads;
#[path = "disposable_edges/large_actions.rs"]
mod large_actions;
#[path = "disposable_edges/large_append.rs"]
mod large_append;
#[path = "disposable_edges/large_fixture.rs"]
mod large_fixture;
#[path = "disposable_edges/large_fleet.rs"]
mod large_fleet;
#[path = "disposable_edges/large_held.rs"]
mod large_held;
#[path = "disposable_edges/large_live_guard.rs"]
mod large_live_guard;
#[path = "disposable_edges/large_presence.rs"]
mod large_presence;
#[path = "disposable_edges/large_profiles.rs"]
mod large_profiles;
#[path = "disposable_edges/large_roles.rs"]
mod large_roles;
#[path = "disposable_edges/large_rolling.rs"]
mod large_rolling;
#[path = "disposable_edges/large_transfer.rs"]
mod large_transfer;

use prost::Message as _;
use std::{
    fs::OpenOptions,
    io::{ErrorKind, Read},
    net::TcpListener,
    os::unix::{fs::FileExt as _, process::ExitStatusExt as _},
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{net::TcpStream, time::timeout};
use tonic::Code;
use wire::build::bazel::remote::execution::v2 as api;
use wire_client::{Blob, Client, action_result, digest};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(6);

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().env("TOKIO_WORKER_THREADS", "2");
    command
}

fn fleet_command(verb: &str, map: &Path, root: &Path) -> Command {
    let mut cmd = command();
    cmd.arg(format!("disposable-live-{verb}"))
        .arg(map)
        .arg(root);
    cmd
}

fn setup(command: &mut Command) -> String {
    let result = process::output(command, START, 4096).expect("bounded setup command");
    assert!(result.status.success(), "{command:?}: {result:?}");
    String::from_utf8(result.stdout).unwrap()
}

fn prepare(dir: &Path) -> String {
    prepared_pin(setup(command().arg("prepare-member").arg(dir)))
}

fn prepared_pin(output: String) -> String {
    let pin = output.strip_suffix('\n').expect("prepared member pin");
    assert_eq!(pin.len(), 64);
    assert!(
        pin.bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    );
    pin.to_owned()
}

fn member_list(ports: [u16; 2], pins: &[String; 2]) -> String {
    format!("{}={},{}={}", ports[0], pins[0], ports[1], pins[1])
}

fn owner(root: &TestRoot, dir: &Path, port: u16) -> Service {
    start_owner(root, dir, port, false)
}

fn start_owner(root: &TestRoot, dir: &Path, port: u16, inventory: bool) -> Service {
    let mut command = root.owner(dir, port);
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_PREFILL_SOURCE", "1");
    if inventory {
        command.env("FORGE_INVENTORY_PORT", "0");
    }
    let service = root.start(command, START).expect("strict CAS owner");
    assert_eq!(service.ready.address.port(), port);
    service
}

fn authority(root: &TestRoot, layout: &Path, port: u16, dir: &Path) -> Service {
    let mut start = command();
    start
        .arg("disposable-actions")
        .arg(layout)
        .arg(port.to_string())
        .arg(dir);
    let service = root.start(start, START).expect("bound action shard");
    assert_eq!(service.ready.address.port(), port);
    service
}

fn edge(root: &TestRoot, layout: &Path) -> Service {
    let mut start = command();
    start
        .arg("disposable-edge")
        .arg(layout)
        .arg("0")
        .env("FORGE_DIRECTORY_OUTPUTS", "1");
    root.start(start, START).expect("disposable edge")
}

async fn lose(mut service: Service) {
    let addr = service.ready.address;
    let exit = service.crash(START).expect("kill and reap member");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    let error = timeout(RPC, TcpStream::connect(addr))
        .await
        .expect("fresh dial deadline")
        .unwrap_err();
    assert_eq!(
        error.kind(),
        ErrorKind::ConnectionRefused,
        "{addr}: {error}"
    );
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).expect("stop and reap service");
    assert!(exit.status.success(), "{exit:?}");
}

fn on_slot(slot: u16, bytes: impl Fn(u32) -> Vec<u8>) -> Vec<u8> {
    for nonce in 0..128 {
        let data = bytes(nonce);
        let hash = digest(&data).hash;
        let prefix = [0, 2].map(|index| u8::from_str_radix(&hash[index..index + 2], 16).unwrap());
        if u16::from_le_bytes(prefix) % 2 == slot {
            return data;
        }
    }
    panic!("no fixture digest for slot {slot}");
}

fn tree(leaf: &Blob) -> Blob {
    let child = api::Directory {
        files: vec![api::FileNode {
            name: "leaf.bin".into(),
            digest: Some(digest(&leaf.data)),
            ..Default::default()
        }],
        ..Default::default()
    };
    let bytes = on_slot(0, |nonce| {
        api::Tree {
            root: Some(api::Directory {
                directories: vec![api::DirectoryNode {
                    name: format!("nested-{nonce}"),
                    digest: Some(digest(&child.encode_to_vec())),
                }],
                ..Default::default()
            }),
            children: vec![child.clone()],
        }
        .encode_to_vec()
    });
    Blob::new(&bytes)
}

async fn miss(client: &Client, key: &api::Digest) {
    assert_eq!(
        client.action(key).await.unwrap_err().code(),
        Code::NotFound,
        "{key:?}"
    );
}

#[path = "disposable_edges/disk_loss.rs"]
mod disk_loss;
#[path = "disposable_edges/rolling_expand.rs"]
mod rolling_expand;
#[path = "disposable_edges/rolling_failures.rs"]
mod rolling_failures;
#[path = "disposable_edges/rolling_fenced.rs"]
mod rolling_fenced;
#[path = "disposable_edges/rolling_growth.rs"]
mod rolling_growth;
#[path = "disposable_edges/rolling_guard.rs"]
mod rolling_guard;
#[path = "disposable_edges/rolling_hot.rs"]
mod rolling_hot;
#[path = "disposable_edges/rolling_loss.rs"]
mod rolling_loss;
#[path = "disposable_edges/rolling_proof.rs"]
mod rolling_proof;
#[path = "disposable_edges/rolling_scale.rs"]
mod rolling_scale;
#[path = "disposable_edges/rolling_stages.rs"]
mod rolling_stages;
#[path = "disposable_edges/rolling_support.rs"]
mod rolling_support;
#[path = "disposable_edges/rolling_turnover.rs"]
mod rolling_turnover;
#[path = "disposable_edges/rolling_upload.rs"]
mod rolling_upload;

struct Shards {
    cas_pins: [String; 2],
    action_pins: [String; 2],
    root: TestRoot,
    layout: PathBuf,
    cas_dirs: [PathBuf; 2],
    action_dirs: [PathBuf; 2],
    cas_ports: [u16; 2],
    action_ports: [u16; 2],
    cas: [Service; 2],
    actions: [Service; 2],
}

fn start_shards() -> Shards {
    let root = TestRoot::new().unwrap();
    let layout = root.path().join("layout");
    let cas_dirs = ["cas-a", "cas-b"].map(|name| root.store(name).unwrap());
    let action_dirs = ["ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let cas_pins = cas_dirs.each_ref().map(|dir| prepare(dir));
    let action_pins = action_dirs.each_ref().map(|dir| prepare(dir));

    // Hold all four sockets through layout and bind, then release each just
    // before starting the process that owns its port.
    let [cas_left, cas_right, ac_left, ac_right] = restart_ports::reserve().unwrap();
    let port = |socket: &TcpListener| socket.local_addr().unwrap().port();
    let cas_ports = [&cas_left, &cas_right].map(port);
    let action_ports = [&ac_left, &ac_right].map(port);
    setup(
        command()
            .arg("disposable-layout")
            .arg(&layout)
            .arg(member_list(cas_ports, &cas_pins))
            .arg(member_list(action_ports, &action_pins)),
    );
    for (port, dir) in action_ports.into_iter().zip(&action_dirs) {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&layout)
                .arg(port.to_string())
                .arg(dir),
        );
    }

    assert_eq!(restart_ports::release(cas_left), cas_ports[0]);
    let cas_left = owner(&root, &cas_dirs[0], cas_ports[0]);
    assert_eq!(restart_ports::release(cas_right), cas_ports[1]);
    let cas_right = owner(&root, &cas_dirs[1], cas_ports[1]);
    assert_eq!(restart_ports::release(ac_left), action_ports[0]);
    let ac_left = authority(&root, &layout, action_ports[0], &action_dirs[0]);
    assert_eq!(restart_ports::release(ac_right), action_ports[1]);
    let ac_right = authority(&root, &layout, action_ports[1], &action_dirs[1]);
    Shards {
        cas_pins,
        action_pins,
        root,
        layout,
        cas_dirs,
        action_dirs,
        cas_ports,
        action_ports,
        cas: [cas_left, cas_right],
        actions: [ac_left, ac_right],
    }
}

async fn exercise() {
    let Shards {
        root,
        layout,
        cas_dirs,
        action_dirs,
        cas_ports,
        action_ports,
        cas: [cas_left, cas_right],
        actions: [ac_left, ac_right],
        ..
    } = start_shards();
    let left = edge(&root, &layout);
    let right = edge(&root, &layout);
    let a = Client::new(&left);
    let b = Client::new(&right);

    let file = Blob::new(&on_slot(0, |n| format!("ordinary output {n}").into_bytes()));
    let leaf = Blob::new(&on_slot(1, |n| format!("nested leaf {n}").into_bytes()));
    let descriptor = tree(&leaf);
    let nested_key = digest(&on_slot(0, |n| format!("tree action {n}").into_bytes()));
    let simple_key = digest(&on_slot(1, |n| format!("simple action {n}").into_bytes()));
    let rejected_key = digest(&on_slot(0, |n| {
        format!("new unavailable action {n}").into_bytes()
    }));
    let survivor_key = digest(&on_slot(1, |n| {
        format!("new surviving action {n}").into_bytes()
    }));
    let simple = action_result(&[&file], None);
    let fresh_file = Blob::new(&on_slot(0, |n| {
        format!("output during AC loss {n}").into_bytes()
    }));
    let surviving = action_result(&[&fresh_file], None);
    let nested = api::ActionResult {
        output_directories: vec![api::OutputDirectory {
            path: "out".into(),
            tree_digest: Some(digest(&descriptor.data)),
            is_topologically_sorted: true,
            ..Default::default()
        }],
        ..simple.clone()
    };

    a.put(&[&file, &descriptor]).await;
    assert!(a.update(&nested_key, &nested).await.is_err());
    miss(&b, &nested_key).await;
    b.put(&[&leaf]).await;
    assert_eq!(a.update(&nested_key, &nested).await.unwrap(), nested);
    assert_eq!(b.update(&simple_key, &simple).await.unwrap(), simple);
    assert_eq!(b.action(&nested_key).await.unwrap(), nested);
    assert_eq!(a.action(&simple_key).await.unwrap(), simple);

    lose(ac_left).await;
    // Force an opening connection refusal, rather than relying on when a
    // cached transport notices the old process has closed its connection.
    drop(b);
    stop(right);
    let right = edge(&root, &layout);
    let b = Client::new(&right);
    miss(&b, &nested_key).await;
    assert!(b.update(&nested_key, &simple).await.is_err());
    assert!(b.update(&rejected_key, &simple).await.is_err());
    assert_eq!(b.action(&simple_key).await.unwrap(), simple);
    b.put(&[&fresh_file]).await;
    assert_eq!(
        b.update(&survivor_key, &surviving).await.unwrap(),
        surviving
    );
    assert_eq!(a.action(&survivor_key).await.unwrap(), surviving);
    b.read(&[&file, &descriptor, &leaf], &[Code::Ok; 3]).await;

    let ac_left = authority(&root, &layout, action_ports[0], &action_dirs[0]);
    drop(b);
    stop(right);
    let right = edge(&root, &layout);
    let b = Client::new(&right);
    assert_eq!(b.action(&nested_key).await.unwrap(), nested);
    miss(&b, &rejected_key).await;

    lose(cas_right).await;
    drop(a);
    stop(left);
    let left = edge(&root, &layout);
    let a = Client::new(&left);
    // The bound action shard and Tree descriptor are alive. Only the
    // transitive leaf is gone, so the metadata record alone cannot hit.
    a.read(&[&file, &descriptor], &[Code::Ok; 2]).await;
    assert_eq!(a.find(&[&leaf]).await.unwrap(), [digest(&leaf.data)]);
    miss(&a, &nested_key).await;
    assert!(a.update(&simple_key, &nested).await.is_err());
    assert_eq!(a.action(&simple_key).await.unwrap(), simple);
    assert_eq!(a.action(&survivor_key).await.unwrap(), surviving);

    let cas_right = owner(&root, &cas_dirs[1], cas_ports[1]);
    drop(a);
    stop(left);
    let left = edge(&root, &layout);
    let a = Client::new(&left);
    a.read(&[&file, &descriptor, &leaf], &[Code::Ok; 3]).await;
    assert_eq!(a.action(&nested_key).await.unwrap(), nested);
    assert_eq!(b.action(&simple_key).await.unwrap(), simple);
    assert_eq!(a.action(&survivor_key).await.unwrap(), surviving);
    miss(&a, &rejected_key).await;

    drop((a, b));
    for service in [left, right, ac_left, ac_right, cas_left, cas_right] {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_edges_isolate_action_and_cas_loss() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("disposable edge fixture deadline");
}

fn replace_leaf(dir: &Path, previous: &[u8], next: &[u8]) {
    assert_eq!(previous.len(), next.len());
    let mut segment = OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("payload.v1.seg"))
        .expect("stopped fixture owner segment");
    assert_eq!(segment.metadata().unwrap().len(), previous.len() as u64);
    let mut actual = vec![0; previous.len()];
    segment.read_exact(&mut actual).unwrap();
    assert_eq!(actual, previous, "the leaf is the entire segment");
    segment.write_all_at(next, 0).unwrap();
    segment.sync_all().unwrap();
}

async fn exercise_missing_tree_with_corrupt_leaf() {
    let Shards {
        root,
        layout,
        cas_dirs,
        action_dirs,
        cas_ports,
        action_ports,
        cas: [descriptor_owner, leaf_owner],
        actions: [records, other_records],
        ..
    } = start_shards();

    let leaf = Blob::new(&on_slot(1, |n| format!("surviving leaf {n}").into_bytes()));
    let descriptor = tree(&leaf);
    let key = digest(&on_slot(0, |n| {
        format!("saved tree action {n}").into_bytes()
    }));
    // Keep a graph-free record on the same action shard to witness its
    // original index after reopen, even while closure checks fail.
    let control_key = digest(&on_slot(0, |n| {
        format!("saved control action {n}").into_bytes()
    }));
    let action = api::ActionResult {
        output_directories: vec![api::OutputDirectory {
            path: "out".into(),
            tree_digest: Some(digest(&descriptor.data)),
            is_topologically_sorted: true,
            ..Default::default()
        }],
        ..Default::default()
    };
    let control = api::ActionResult {
        exit_code: 19,
        ..Default::default()
    };
    let seed = edge(&root, &layout);
    let client = Client::new(&seed);
    client.put(&[&descriptor, &leaf]).await;
    assert_eq!(client.update(&key, &action).await.unwrap(), action);
    assert_eq!(
        client.update(&control_key, &control).await.unwrap(),
        control
    );
    assert_eq!(client.action(&key).await.unwrap(), action);
    drop(client);
    stop(seed);
    stop(records);
    lose(descriptor_owner).await;

    let records = authority(&root, &layout, action_ports[0], &action_dirs[0]);
    let cold = edge(&root, &layout);
    let client = Client::new(&cold);
    assert_eq!(client.action(&control_key).await.unwrap(), control);
    client.stream(&descriptor, 0, 0, Code::NotFound).await;
    client.stream(&leaf, 0, 0, Code::Ok).await;
    miss(&client, &key).await;
    drop(client);
    stop(cold);
    stop(leaf_owner);

    // Preserve the pin and index. Damage exactly one stored payload byte,
    // then start a fresh process so no previous integrity proof can survive.
    let mut damaged = leaf.data.clone();
    damaged[0] ^= 1;
    replace_leaf(&cas_dirs[1], &leaf.data, &damaged);
    let leaf_owner = owner(&root, &cas_dirs[1], cas_ports[1]);
    let cold = edge(&root, &layout);
    let client = Client::new(&cold);
    assert_eq!(client.action(&control_key).await.unwrap(), control);
    client.stream(&descriptor, 0, 0, Code::NotFound).await;
    client.stream(&leaf, 0, 0, Code::DataLoss).await;
    assert_eq!(
        client.action(&key).await.unwrap_err().code(),
        Code::DataLoss
    );
    drop(client);
    stop(cold);
    stop(leaf_owner);

    replace_leaf(&cas_dirs[1], &damaged, &leaf.data);
    let leaf_owner = owner(&root, &cas_dirs[1], cas_ports[1]);
    let descriptor_owner = owner(&root, &cas_dirs[0], cas_ports[0]);
    let recovered = edge(&root, &layout);
    let client = Client::new(&recovered);
    // No publication after the initial seed. This is the durable row with
    // its original closure, now independently verified again.
    assert_eq!(client.action(&key).await.unwrap(), action);
    client.stream(&descriptor, 0, 0, Code::Ok).await;
    client.stream(&leaf, 0, 0, Code::Ok).await;
    drop(client);
    for service in [
        recovered,
        records,
        other_records,
        descriptor_owner,
        leaf_owner,
    ] {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_edges_missing_tree_preserves_saved_leaf_integrity_error() {
    timeout(
        Duration::from_secs(120),
        exercise_missing_tree_with_corrupt_leaf(),
    )
    .await
    .expect("missing Tree fixture deadline");
}

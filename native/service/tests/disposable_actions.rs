//! A disposable action hit must verify the complete closure on its sole owners.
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

use prost::Message as _;
use std::{path::Path, process::Command, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::Code;
use wire::build::bazel::remote::execution::v2 as api;
use wire_client::{Blob, Client, action_result, digest};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(6);

fn command(verb: &str, dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(verb)
        .arg(dir);
    command
}

fn run(command: &mut Command) {
    let output = process::output(command, START, 4096).expect("bounded setup command");
    assert!(output.status.success(), "{output:?}");
}

fn owner(root: &TestRoot, dir: &Path, port: u16) -> Service {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_PREFILL_SOURCE", "1");
    let service = root
        .start(command, START)
        .expect("prepared owner readiness");
    if port != 0 {
        assert_eq!(service.ready.address.port(), port);
    }
    service
}

fn router(root: &TestRoot, dir: &Path, directory_outputs: bool) -> Service {
    let mut command = command("disposable-router", dir);
    command.arg("0").env(
        "FORGE_DIRECTORY_OUTPUTS",
        if directory_outputs { "1" } else { "0" },
    );
    root.start(command, START)
        .expect("disposable router readiness")
}

fn stop(mut service: Service) {
    let exit = service
        .terminate(START)
        .expect("stop and reap test service");
    assert!(exit.status.success(), "{exit:?}");
}

fn on_slot(slot: u16, bytes: impl Fn(u32) -> Vec<u8>) -> Blob {
    for nonce in 0..128 {
        let data = bytes(nonce);
        let hash = digest(&data).hash;
        let leading = [0, 2].map(|i| u8::from_str_radix(&hash[i..i + 2], 16).unwrap());
        if u16::from_le_bytes(leading) % 2 == slot {
            return Blob::new(&data);
        }
    }
    panic!("fixture found no digest for slot {slot}");
}

fn nested_tree(leaf: &Blob) -> Blob {
    fn parent(name: String, child: &api::Directory) -> api::Directory {
        api::Directory {
            directories: vec![api::DirectoryNode {
                name,
                digest: Some(digest(&child.encode_to_vec())),
            }],
            ..Default::default()
        }
    }
    let deep = api::Directory {
        files: vec![api::FileNode {
            name: "leaf.bin".into(),
            digest: Some(digest(&leaf.data)),
            ..Default::default()
        }],
        ..Default::default()
    };
    let nested = parent("deep".into(), &deep);
    on_slot(0, |nonce| {
        api::Tree {
            root: Some(parent(format!("nested-{nonce}"), &nested)),
            children: vec![nested.clone(), deep.clone()],
        }
        .encode_to_vec()
    })
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let state = root.store("router").unwrap();
    let stores = ["left", "right"].map(|name| root.store(name).unwrap());
    for dir in &stores {
        run(&mut command("prepare-member", dir));
    }
    let [left, right] = stores.each_ref().map(|dir| owner(&root, dir, 0));
    let ports = [&left, &right].map(|node| node.ready.address.port());
    run(command("disposable-init", &state).args(ports.map(|port| port.to_string())));
    let live = router(&root, &state, true);
    let routed = Client::new(&live);

    let shared = on_slot(0, |n| format!("shared file {n}").into_bytes());
    let stdout = on_slot(0, |n| format!("stdout {n}").into_bytes());
    let stderr = on_slot(1, |n| format!("stderr {n}").into_bytes());
    let leaf = on_slot(1, |n| format!("deep tree leaf {n}").into_bytes());
    let descriptor = nested_tree(&leaf);
    let healthy = action_result(&[&shared], Some(&stdout));
    let files = action_result(&[&shared, &leaf], Some(&stdout));
    let logs = api::ActionResult {
        stderr_digest: Some(digest(&stderr.data)),
        ..healthy.clone()
    };
    let tree = api::ActionResult {
        output_directories: vec![api::OutputDirectory {
            path: "out".into(),
            tree_digest: Some(digest(&descriptor.data)),
            is_topologically_sorted: true,
            ..Default::default()
        }],
        ..healthy.clone()
    };
    let affected = [
        (digest(b"cross-shard files"), &files),
        (digest(b"cross-shard logs"), &logs),
        (digest(b"cross-shard nested tree"), &tree),
    ];
    let healthy_keys: [_; 8] =
        std::array::from_fn(|i| digest(format!("healthy borrower {i}").as_bytes()));
    let rejected = digest(b"unpublished while owner is stopped");
    let during_outage = digest(b"healthy borrower published during outage");

    routed.put(&[&shared, &stdout, &stderr, &descriptor]).await;
    // The Tree and both direct dependencies exist. Publication still needs
    // the file referenced only by the nested directory.
    assert!(routed.update(&affected[2].0, &tree).await.is_err());
    assert_eq!(
        routed.action(&affected[2].0).await.unwrap_err().code(),
        Code::NotFound
    );
    routed.put(&[&leaf]).await;
    let closure = [&shared, &stdout, &descriptor, &stderr, &leaf];
    use Code::{NotFound, Ok};
    Client::new(&left)
        .read(&closure, &[Ok, Ok, Ok, NotFound, NotFound])
        .await;
    Client::new(&right)
        .read(&closure, &[NotFound, NotFound, NotFound, Ok, Ok])
        .await;

    for (key, result) in &affected {
        assert_eq!(routed.update(key, result).await.unwrap(), **result);
        assert_eq!(routed.action(key).await.unwrap(), **result);
    }
    for key in &healthy_keys {
        assert_eq!(routed.update(key, &healthy).await.unwrap(), healthy);
    }

    stop(right);
    for (key, _) in &affected {
        assert_eq!(routed.action(key).await.unwrap_err().code(), NotFound);
    }
    assert!(routed.update(&rejected, &files).await.is_err());
    assert_eq!(routed.action(&rejected).await.unwrap_err().code(), NotFound);
    assert!(routed.update(&healthy_keys[0], &logs).await.is_err());
    for key in &healthy_keys {
        assert_eq!(routed.action(key).await.unwrap(), healthy);
    }

    assert_eq!(
        routed.update(&during_outage, &healthy).await.unwrap(),
        healthy
    );

    // Reopen with the original slot still absent. Cold startup and healthy
    // actions must not depend on that owner responding.
    drop(routed);
    stop(live);
    let cold = router(&root, &state, false);
    let routed = Client::new(&cold);
    assert_eq!(
        routed.action(&affected[2].0).await.unwrap_err().code(),
        NotFound
    );
    assert_eq!(routed.action(&during_outage).await.unwrap(), healthy);
    drop(routed);
    stop(cold);

    let right = owner(&root, &stores[1], ports[1]);
    let reopened = router(&root, &state, false);
    let routed = Client::new(&reopened);
    for (key, result) in &affected {
        assert_eq!(routed.action(key).await.unwrap(), **result);
    }
    for key in &healthy_keys {
        assert_eq!(routed.action(key).await.unwrap(), healthy);
    }
    assert_eq!(routed.action(&rejected).await.unwrap_err().code(), NotFound);
    assert_eq!(routed.action(&during_outage).await.unwrap(), healthy);
    Client::new(&right)
        .read(&closure, &[NotFound, NotFound, NotFound, Ok, Ok])
        .await;
    drop(routed);
    for service in [reopened, left, right] {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_actions_require_live_closure_and_survive_original_owner_reopen() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("disposable action fixture deadline");
}

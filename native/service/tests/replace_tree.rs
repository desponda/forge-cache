//! Verify an acknowledged directory closure across same-port replacement.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "replace_live/fixture.rs"]
mod fixture;
#[path = "replace_recovery/gate.rs"]
mod gate;
#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[path = "replace_live/retirement.rs"]
mod retirement;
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

use fixture::{Inspect, Operation, open, owner, reserve, stop};
use prost::Message as _;
use std::{path::Path, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::Code;
use wire::build::bazel::remote::execution::v2 as api;
use wire_client::{Blob, Client, digest};

const RPC: Duration = Duration::from_secs(8);
const START: Duration = Duration::from_secs(10);
const RETIRED: usize = 1;

fn directory(name: &str, child: &api::Directory) -> api::Directory {
    api::Directory {
        directories: vec![api::DirectoryNode {
            name: name.into(),
            digest: Some(digest(&child.encode_to_vec())),
        }],
        ..Default::default()
    }
}

fn tree(common: &Blob, leaf: &Blob) -> (Blob, api::ActionResult) {
    let deep = api::Directory {
        files: [("common.txt", common), ("output.bin", leaf)]
            .into_iter()
            .map(|(name, blob)| api::FileNode {
                name: name.into(),
                digest: Some(digest(&blob.data)),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let nested = directory("deep", &deep);
    let descriptor = Blob::new(
        &api::Tree {
            root: Some(directory("nested", &nested)),
            children: vec![nested, deep],
        }
        .encode_to_vec(),
    );
    let result = api::ActionResult {
        output_directories: vec![api::OutputDirectory {
            path: "out".into(),
            tree_digest: Some(digest(&descriptor.data)),
            is_topologically_sorted: true,
            ..Default::default()
        }],
        ..Default::default()
    };
    (descriptor, result)
}

fn authority(
    root: &TestRoot,
    path: &Path,
    port: u16,
    ports: [u16; 3],
    strict: bool,
    publish_directories: bool,
) -> Service {
    let mut command = root.router(path, port, &[ports]);
    command
        .env("FORGE_MIRROR_ACKS", "2")
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if strict { "1" } else { "0" },
        )
        .env(
            "FORGE_DIRECTORY_OUTPUTS",
            if publish_directories { "1" } else { "0" },
        );
    let router = root
        .start(command, START)
        .expect("start directory authority");
    if port != 0 {
        assert_eq!(router.ready.address.port(), port);
    }
    router
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("actions").unwrap();
    let paths = ["left", "retired", "right"].map(|name| root.store(name).unwrap());
    let candidate_path = root.store("candidate").unwrap();
    let [left, retired, right] = paths.each_ref().map(|path| owner(&root, path, 0, false));
    let ports = [&left, &retired, &right].map(|node| node.ready.address.port());
    let router = authority(&root, &actions, 0, ports, false, true);
    let router_port = router.ready.address.port();
    let routed = Client::new(&router);

    let common = Blob::new(b"common deep dependency");
    let good = Blob::new(b"original acknowledged deep output");
    let mut copy = [Blob::new(&[1; 4096]), Blob::new(&[2; 4096])];
    copy.sort_by_key(|blob| fixture::hash(&blob.data));
    let [first, held] = &copy;
    let (tree_ok, accepted) = tree(&common, &good);
    let (tree_incomplete, incomplete) = tree(&common, held);
    let original = digest(b"acknowledged nested action before replacement");
    let during_copy = digest(b"acknowledged nested action during replacement");
    let ready = [&tree_ok, &tree_incomplete, &common, &good];
    let closure = [&tree_ok, &common, &good];
    let all = [&tree_ok, &tree_incomplete, &common, &good, first, held];
    routed.put(&all).await;
    assert_eq!(routed.update(&original, &accepted).await.unwrap(), accepted);
    let predecessor = Inspect::load(&actions);
    assert_eq!(predecessor.generation, 1);

    // Both descriptors exist on the candidate. Only the two copy sentinels
    // are absent, so the second gated write is for the incomplete deep leaf.
    let backing = owner(&root, &candidate_path, 0, false);
    let direct = Client::new(&backing);
    direct.put(&ready).await;
    direct.read(&ready, &[Code::Ok; 4]).await;
    direct.read(&[first, held], &[Code::NotFound; 2]).await;
    stop(backing);
    let candidate = open(&candidate_path).member_id().unwrap().unwrap();
    assert!(!predecessor.pins.contains(&candidate));
    let operation = Operation {
        path: &actions,
        generation: 1,
        attempt: 1,
        port: ports[RETIRED],
        candidate,
    };

    drop(routed);
    stop(router);
    let router = authority(&root, &actions, router_port, ports, true, true);
    let routed = Client::new(&router);
    assert_eq!(routed.action(&original).await.unwrap(), accepted);
    stop(retired);
    let vacancy = reserve(ports[RETIRED]);
    operation.succeed("begin");
    assert_eq!(routed.action(&original).await.unwrap(), accepted);
    let backing = owner(&root, &candidate_path, 0, true);
    let direct = Client::new(&backing);
    vacancy.set_reuseaddr(true).unwrap();
    let mut gate = gate::hold_second_write(vacancy.listen(16).unwrap(), backing.ready.address);
    let control_path = actions.clone();
    let port = operation.port;
    let resume = tokio::task::spawn_blocking(move || {
        Operation {
            path: &control_path,
            generation: 1,
            attempt: 1,
            port,
            candidate,
        }
        .run("resume")
    });

    let release = timeout(START, &mut gate.arrived)
        .await
        .expect("second candidate write deadline")
        .expect("replacement is copying with the bridge active");
    // Leave time for the held copy's own peer deadline after these checks.
    timeout(Duration::from_secs(3), async {
        direct
            .read(&[first, held], &[Code::Ok, Code::NotFound])
            .await;
        for blob in closure {
            assert_eq!(routed.query(blob).await.unwrap_err().code(), Code::NotFound);
        }
        let refusal = routed.update(&original, &incomplete).await.unwrap_err();
        assert_eq!(refusal.code(), Code::FailedPrecondition, "{refusal}");
        assert_eq!(routed.action(&original).await.unwrap(), accepted);
        assert_eq!(
            routed.update(&during_copy, &accepted).await.unwrap(),
            accepted
        );
        // A masked source can confirm completion only with a durable
        // ticket for the exact digest and length. Verify all dependencies,
        // including the descriptor, before the copy gate can open.
        for blob in closure {
            routed.complete(blob).await;
        }
        for blob in [&tree_incomplete, held] {
            assert_eq!(routed.query(blob).await.unwrap_err().code(), Code::NotFound);
        }
        assert_eq!(routed.action(&during_copy).await.unwrap(), accepted);
    })
    .await
    .expect("action admission while the deep leaf is missing on the candidate");
    release.send(()).expect("release the deep leaf copy");
    let reply = resume.await.expect("replacement control task");
    assert!(reply.status.success(), "{reply:?}");
    let successor = Inspect::load(&actions);
    successor.assert_successor(&predecessor, candidate);
    retirement::proof(
        std::str::from_utf8(&reply.stdout).unwrap(),
        1,
        successor.generation,
        closure.len(),
    );
    for client in [&routed, &direct, &Client::new(&left), &Client::new(&right)] {
        client.read(&all, &[Code::Ok; 6]).await;
    }
    assert_eq!(routed.action(&original).await.unwrap(), accepted);
    assert_eq!(routed.action(&during_copy).await.unwrap(), accepted);

    retirement::wait_for_retirement(&actions, successor.generation, &closure).await;
    drop((routed, direct));
    stop(router);
    gate.close().await;
    stop(backing);
    let commit = open(&actions);
    let state = commit.replacement_state().unwrap();
    let intent = state.last.expect("committed replacement").intent;
    operation.check_plan(intent.plan, &predecessor);
    assert!(commit.pending_repairs(None).unwrap().is_empty());
    drop(commit);
    fixture::assert_committed(&actions, &successor, intent);

    // Reopen the same candidate directly on the retired port. Directory
    // publication is disabled on the reopened authority so the read also
    // exercises the existing-record compatibility contract.
    let replacement = owner(&root, &candidate_path, ports[RETIRED], true);
    let router = authority(&root, &actions, router_port, ports, true, false);
    let routed = Client::new(&router);
    assert_eq!(routed.action(&original).await.unwrap(), accepted);
    assert_eq!(routed.action(&during_copy).await.unwrap(), accepted);
    routed.read(&all, &[Code::Ok; 6]).await;
    Client::new(&replacement).read(&all, &[Code::Ok; 6]).await;
    drop(routed);
    stop(router);
    for node in [left, replacement, right] {
        stop(node);
    }
    fixture::assert_committed(&actions, &successor, intent);
    assert!(open(&actions).pending_repairs(None).unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual Linux same-port replacement, held copy and strict reopen"]
async fn nested_tree_requires_candidate_leaf_and_survives_same_port_replacement() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("same-port directory replacement fixture deadline");
}

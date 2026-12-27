//! One real appended triple for a large leaf referenced only through a Tree.
use super::{growth::WEIGHT, *};
use crate::restart_ports::{release, reserve};
use prost::Message;
use std::{io::Read as _, net::TcpListener, path::PathBuf, process::Command};

#[allow(dead_code)]
#[path = "../../examples/forge-verify/operator/rpc.rs"]
mod rpc;

use rpc::{Blob, Client};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Actions = api::action_cache_client::ActionCacheClient<Channel>;

fn stationary_tree(leaf: &api::Digest) -> (Blob, Blob) {
    let expanded = oracle::Placement::initial(1)
        .unwrap()
        .append(WEIGHT)
        .unwrap();
    let child = api::Directory {
        files: vec![api::FileNode {
            name: "large-artifact.bin".into(),
            digest: Some(leaf.clone()),
            is_executable: true,
            ..Default::default()
        }],
        ..Default::default()
    };
    let child_digest = rpc::digest(&child.encode_to_vec());
    for nonce in 0..128 {
        let manifest = Blob::new(format!("large tree fixture manifest {nonce}\n").into_bytes());
        let tree = Blob::new(
            api::Tree {
                root: Some(api::Directory {
                    files: vec![api::FileNode {
                        name: "manifest.txt".into(),
                        digest: Some(manifest.digest.clone()),
                        ..Default::default()
                    }],
                    directories: vec![api::DirectoryNode {
                        name: "nested".into(),
                        digest: Some(child_digest.clone()),
                    }],
                    ..Default::default()
                }),
                children: vec![child.clone()],
            }
            .encode_to_vec(),
        );
        if [&tree, &manifest]
            .into_iter()
            .all(|blob| expanded.route(&Sha256::digest(&blob.bytes).into()) == 0)
        {
            return (tree, manifest);
        }
    }
    panic!("could not keep the descriptor and manifest on the original triple");
}

fn start_group(
    root: &TestRoot,
    dirs: &[PathBuf; 3],
    ports: [u16; 3],
    reopen: bool,
) -> [Service; 3] {
    std::array::from_fn(|i| start_owner(root, &dirs[i], ports[i], reopen))
}

fn start_reserved_group(
    root: &TestRoot,
    dirs: &[PathBuf; 3],
    listeners: [TcpListener; 3],
    reopen: bool,
) -> [Service; 3] {
    let mut listeners = listeners.into_iter();
    std::array::from_fn(|i| {
        let port = release(listeners.next().expect("one reserved listener per owner"));
        start_owner(root, &dirs[i], port, reopen)
    })
}

fn start_owner(root: &TestRoot, dir: &PathBuf, port: u16, reopen: bool) -> Service {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if reopen { "1" } else { "0" },
        );
    root.start(command, START)
        .expect("start pinned large owner")
}

fn start_authority(
    root: &TestRoot,
    dir: &Path,
    spool: &Path,
    port: u16,
    groups: &[[u16; 3]],
    reopen: bool,
) -> Service {
    let mut command = root.router(dir, port, groups);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_CLUSTER_SPOOL_DIR", spool)
        .env("FORGE_MIRROR_ACKS", "3")
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if reopen { "1" } else { "0" },
        )
        .env("FORGE_DIRECTORY_OUTPUTS", if reopen { "0" } else { "1" });
    root.start(command, START)
        .expect("start large tree authority")
}

async fn append(root: &TestRoot, dir: &Path, [a, b, c]: [u16; 3], moving_bytes: usize) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg("grow-live")
        .arg(dir)
        .arg("1")
        .arg(WEIGHT.to_string())
        .arg(format!("{a},{b},{c}"));
    let (reader, writer) = std::io::pipe().unwrap();
    let process = root.start_report(command, writer).unwrap();
    let (exit, stdout) = tokio::task::spawn_blocking(move || {
        let exit = process
            .wait(Duration::from_secs(90))
            .expect("grow-live deadline");
        let mut stdout = String::new();
        reader.take(2049).read_to_string(&mut stdout).unwrap();
        (exit, stdout)
    })
    .await
    .unwrap();
    assert!(exit.status.success(), "{exit:?} {stdout}");
    assert_eq!(
        stdout.trim(),
        format!("generation=2 scanned=3 moved=1 bytes={moving_bytes} writes=3 actions=1"),
    );
}

async fn stop_group(group: [Service; 3]) {
    tokio::task::spawn_blocking(move || group.into_iter().for_each(stop))
        .await
        .unwrap();
}

async fn lookup(
    actions: &mut Actions,
    key: &api::Digest,
) -> std::result::Result<api::ActionResult, tonic::Status> {
    actions
        .get_action_result(request(
            api::GetActionResultRequest {
                action_digest: Some(key.clone()),
                digest_function: 1,
                ..Default::default()
            },
            None,
        ))
        .await
        .map(tonic::Response::into_inner)
}

async fn publish(
    actions: &mut Actions,
    key: &api::Digest,
    result: &api::ActionResult,
) -> std::result::Result<api::ActionResult, tonic::Status> {
    actions
        .update_action_result(request(
            api::UpdateActionResultRequest {
                action_digest: Some(key.clone()),
                action_result: Some(result.clone()),
                digest_function: 1,
                ..Default::default()
            },
            None,
        ))
        .await
        .map(tonic::Response::into_inner)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual Linux drill with six persistent large owners and live copy"]
async fn nested_large_tree_leaf_uses_new_placement_after_live_growth_and_reopen() {
    timeout(Duration::from_secs(240), exercise())
        .await
        .expect("large directory action drill deadline");
}

async fn exercise() {
    // overlap_digests uses the independent placement oracle to choose
    // above-envelope blobs that move to group 1 at this weight.
    let [leaf, _, _] = growth::overlap_digests();
    let size = leaf.size_bytes as usize;
    assert!(size > BOUNDARY);
    let (tree, manifest) = stationary_tree(&leaf);
    let stationary = [&tree, &manifest];
    let key = rpc::digest(b"large directory action with an independently routed leaf");
    let action = api::ActionResult {
        output_directories: vec![api::OutputDirectory {
            path: "out".into(),
            tree_digest: Some(tree.digest.clone()),
            is_topologically_sorted: true,
            ..Default::default()
        }],
        ..Default::default()
    };
    let blob = format!("blobs/{}/{}", leaf.hash, leaf.size_bytes);

    let root = TestRoot::new().unwrap();
    let dir = root.store("authority").unwrap();
    let spool = root.store("scratch").unwrap().canonicalize().unwrap();
    let [
        router_listener,
        source_0,
        source_1,
        source_2,
        target_0,
        target_1,
        target_2,
    ] = reserve::<7>().unwrap();
    let paths = [[0, 1, 2], [3, 4, 5]]
        .map(|group| group.map(|i| root.store(&format!("owner-{i}")).unwrap()));
    let source = start_reserved_group(&root, &paths[0], [source_0, source_1, source_2], false);
    let target = start_reserved_group(&root, &paths[1], [target_0, target_1, target_2], false);
    let addresses =
        [&source, &target].map(|group| group.each_ref().map(|owner| owner.ready.address));
    let ports = addresses.map(|group| group.map(|address| address.port()));
    let router_port = release(router_listener);
    let authority = start_authority(&root, &dir, &spool, router_port, &ports[..1], false);
    let address = authority.ready.address;
    let base = fs::read(dir.join("placement.v1")).unwrap();
    let before_members = fs::read(dir.join("members.v1")).unwrap();

    let mut pins = Vec::with_capacity(6);
    for group in addresses {
        for peer in group {
            let pin = owner_pin(connect(peer).await, None).await;
            assert!(!pins.contains(&pin), "six independent owner identities");
            pins.push(pin);
        }
    }
    let channel = connect(address).await;
    let mut actions = Actions::new(channel.clone());
    let small = Client::connect(&authority).await.unwrap();
    small.put(&stationary).await.unwrap();
    small.verify(&stationary, &[]).await.unwrap();

    let refused = publish(&mut actions, &key, &action).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");
    let mut stream = Streams::new(channel.clone()).max_decoding_message_size(READ_FRAME + 16);
    let write = stream
        .write(request(
            upload_frames(format!("uploads/tree-move/{blob}"), size),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(write.into_inner().committed_size, leaf.size_bytes);
    // Once the missing leaf exists, an incorrectly published first attempt
    // would become a readable action before this fixture publishes it again.
    let missed = lookup(&mut actions, &key).await.unwrap_err();
    assert_eq!(
        (missed.code(), missed.message()),
        (Code::NotFound, "missing action")
    );
    assert_eq!(publish(&mut actions, &key, &action).await.unwrap(), action);
    assert_eq!(lookup(&mut actions, &key).await.unwrap(), action);
    for (slot, backend) in target.iter().enumerate() {
        check_presence(
            connect(backend.ready.address).await,
            Some(&pins[3 + slot]),
            &leaf,
            false,
        )
        .await;
        Client::connect(backend)
            .await
            .unwrap()
            .verify(&[], &stationary)
            .await
            .unwrap();
    }

    append(&root, &dir, ports[1], size).await;
    assert_eq!(fs::read(dir.join("placement.v1")).unwrap(), base);
    let committed = fs::read(dir.join("members.v1")).unwrap();
    assert_ne!(committed, before_members);
    // Reuse the original channels across publication.
    assert_eq!(lookup(&mut actions, &key).await.unwrap(), action);
    small.verify(&stationary, &[]).await.unwrap();
    read_exact(&mut stream, None, &blob, BOUNDARY - 7, 19, size).await;
    for (slot, backend) in target.iter().enumerate() {
        check_presence(
            connect(backend.ready.address).await,
            Some(&pins[3 + slot]),
            &leaf,
            true,
        )
        .await;
    }
    drop((small, stream, actions, channel));
    tokio::task::spawn_blocking(move || stop(authority))
        .await
        .unwrap();
    tokio::join!(stop_group(source), stop_group(target));
    assert_empty_spool(&spool);
    let receipt = forge_service::store::Store::open_existing(&dir, 16 << 20, 1024, 4096)
        .unwrap()
        .placement_receipt()
        .unwrap()
        .expect("published authority receipt");
    assert_eq!(receipt.0, 2);

    let source = start_group(&root, &paths[0], ports[0], true);
    let target = start_group(&root, &paths[1], ports[1], true);
    let reopened = start_authority(&root, &dir, &spool, router_port, &ports, true);
    assert_eq!(reopened.ready.address, address);
    assert_eq!(fs::read(dir.join("placement.v1")).unwrap(), base);
    assert_eq!(fs::read(dir.join("members.v1")).unwrap(), committed);
    let mut actions = Actions::new(connect(address).await);
    assert_eq!(lookup(&mut actions, &key).await.unwrap(), action);
    Client::connect(&reopened)
        .await
        .unwrap()
        .verify(&stationary, &[])
        .await
        .unwrap();

    for (slot, backend) in source.iter().chain(&target).enumerate() {
        assert_eq!(backend.ready.address, addresses[slot / 3][slot % 3]);
        let peer = connect(backend.ready.address).await;
        owner_pin(peer.clone(), Some(&pins[slot])).await;
        let small = Client::connect(backend).await.unwrap();
        if slot < 3 {
            small.verify(&stationary, &[]).await.unwrap();
            check_presence(peer.clone(), Some(&pins[slot]), &leaf, true).await;
        } else {
            small.verify(&[], &stationary).await.unwrap();
            let mut direct = Streams::new(peer).max_decoding_message_size(READ_FRAME + 16);
            read_exact(&mut direct, Some(&pins[slot]), &blob, 0, 0, size).await;
        }
    }

    // Keep all old owners and their historical leaf copies online. Only the
    // appended group goes dark. A stale leaf route could now issue a false hit.
    stop_group(target).await;
    let mut historical = Streams::new(connect(source[0].ready.address).await)
        .max_decoding_message_size(READ_FRAME + 16);
    read_exact(&mut historical, Some(&pins[0]), &blob, 0, 0, size).await;
    drop(historical);
    Client::connect(&reopened)
        .await
        .unwrap()
        .verify(&stationary, &[])
        .await
        .unwrap();
    let error = lookup(&mut actions, &key)
        .await
        .expect_err("action served with the entire assigned leaf group offline");
    assert!(
        matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded),
        "{error}"
    );
    drop(actions);
    tokio::task::spawn_blocking(move || stop(reopened))
        .await
        .unwrap();
    stop_group(source).await;
    assert_empty_spool(&spool);
}

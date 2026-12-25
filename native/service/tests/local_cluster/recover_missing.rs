//! Keep serving when an owner volume disappears without initializing a replacement.
use super::recover_owner::children;
use super::restart_budget::{
    FAILED, OFFLINE, assert_durable_debt, assert_survivors, degraded_write, wait_offline,
};
use super::{
    Launch, PAYLOAD, PORT_FIXTURE, START, STOP, TestRoot, api, closed, connect, exact, owner_id,
    put, reserve,
};
use rustix::{
    io::Errno,
    process::{PidfdFlags, Signal, pidfd_open, pidfd_send_signal},
};
use sha2::{Digest as _, Sha256};
use std::{fs, io, os::unix::fs::MetadataExt, path::Path};

#[tokio::test]
async fn owner_reopen_rejects_same_member_on_copied_files_after_parent_check() {
    let _ports = PORT_FIXTURE.lock().await;
    let root = TestRoot::new().unwrap();
    let dir = root.store("original").unwrap();
    let (held, ports) = reserve();
    let port = ports[1];
    drop(held);
    let mut original = root.start(root.owner(&dir, port), START).unwrap();
    let id = owner_id(&connect(port).await).await;
    tokio::task::spawn_blocking(move || original.terminate(STOP))
        .await
        .unwrap()
        .unwrap();

    let original_files = store_identity(&dir)
        .map(|(device, number)| format!("{device}:{number}"))
        .join(",");
    let command = || {
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_forge-service"));
        cmd.env_clear()
            .env("FORGE_REQUIRE_EXISTING_STORE", "1")
            .arg("local-cluster-child")
            .arg(std::process::id().to_string())
            .arg("owner")
            .arg(&dir)
            .arg(port.to_string())
            .arg(&id)
            .arg(&original_files);
        cmd
    };
    let mut first = root.start(command(), START).unwrap();
    assert_eq!(owner_id(&connect(port).await).await, id);
    tokio::task::spawn_blocking(move || first.terminate(STOP))
        .await
        .unwrap()
        .unwrap();

    // Exchange just the files between the parent's final check and exec.
    // The replacement retains the directory, bytes and persisted member ID.
    let attempt = command();
    for name in ["payload.v1.seg", "index.v1.redb"] {
        let path = dir.join(name);
        let saved = root.path().join(name);
        fs::rename(&path, &saved).unwrap();
        fs::copy(&saved, &path).unwrap();
        assert_ne!(inode(&path), inode(&saved));
    }
    let diagnostic = super::refused(root.start(attempt, START));
    assert!(
        diagnostic.contains("owner volume identity changed"),
        "{diagnostic}"
    );
    closed(port);
}

#[tokio::test]
async fn two_ack_supervisor_keeps_serving_when_owner_volume_disappears_or_is_replaced() {
    let _ports = PORT_FIXTURE.lock().await;
    for replacement in ["missing", "empty"] {
        exercise(replacement).await;
    }
}

async fn exercise(replacement: &str) {
    let root = TestRoot::new().unwrap();
    let dir = root.store("cluster").unwrap();
    let (held, ports) = reserve();
    drop(held);
    let mut launch = Launch::new(&root, replacement);
    let mut command = launch.command(&dir, ports, false);
    command.env("FORGE_MIRROR_ACKS", "2");
    let (service, offline) = root
        .start_watching_stderr(command, START, OFFLINE)
        .expect("two-ack launcher readiness");
    assert_eq!(service.ready.address, super::address(ports[0]));
    let parent = launch.group().unwrap();
    let before = children(parent, ports).map(|role| role.expect("four original serving children"));
    let roles = before.map(|pid| pidfd_open(pid, PidfdFlags::empty()).unwrap());
    let digest = api::Digest {
        hash: format!("{:x}", Sha256::digest(PAYLOAD)),
        size_bytes: PAYLOAD.len() as i64,
    };
    let client = connect(ports[0]).await;
    put(&client, &digest, PAYLOAD).await;
    exact(&client, &digest, PAYLOAD).await;

    let victim_path = dir.join("owner-3");
    let victim_port = ports[3];
    let moved = root.path().join("retained-owner-3");
    let owner = connect(victim_port).await;
    let pin = owner_id(&owner).await;
    exact(&owner, &digest, PAYLOAD).await;
    drop(owner);
    let identity = store_identity(&victim_path);
    let actions = dir.join("actions");
    let layout =
        || ["placement.v1", "members.v1"].map(|name| fs::read(actions.join(name)).unwrap());
    let committed = layout();

    // Rename while the old owner is still alive. Its process cannot exit
    // from this fixture until after the replacement path state is final.
    fs::rename(&victim_path, &moved).unwrap();
    let placeholder = if replacement == "empty" {
        fs::create_dir(&victim_path).unwrap();
        Some(inode(&victim_path))
    } else {
        None
    };
    pidfd_send_signal(&roles[FAILED], Signal::KILL).unwrap();
    wait_offline(offline).await;
    assert_eq!(
        pidfd_send_signal(&roles[FAILED], Signal::CONT),
        Err(Errno::SRCH)
    );
    assert_survivors(parent, ports, before);
    exact(&client, &digest, PAYLOAD).await;
    degraded_write(&client, ports).await;
    assert_survivors(parent, ports, before);
    assert_unprovisioned(&victim_path, placeholder);

    drop(client);
    launch.stop(service).await;
    for role in &roles {
        assert_eq!(
            pidfd_send_signal(role, Signal::CONT),
            Err(Errno::SRCH),
            "launcher left a role process behind"
        );
    }
    ports.into_iter().for_each(closed);
    assert_durable_debt(&actions);

    assert_unprovisioned(&victim_path, placeholder);
    assert_eq!(layout(), committed);
    assert_eq!(store_identity(&moved), identity);

    let mut command = root.owner(&moved, victim_port);
    command
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("TOKIO_WORKER_THREADS", "2");
    let mut retained = root
        .start(command, START)
        .expect("strictly reopen the original moved store");
    let client = connect(victim_port).await;
    assert_eq!(owner_id(&client).await, pin);
    exact(&client, &digest, PAYLOAD).await;
    assert_eq!(store_identity(&moved), identity);
    drop(client);
    let exit = tokio::task::spawn_blocking(move || retained.terminate(STOP))
        .await
        .unwrap()
        .expect("stop the reopened original owner");
    assert!(exit.status.success(), "{exit:?}");
    closed(victim_port);
}

fn assert_unprovisioned(victim_path: &Path, placeholder: Option<(u64, u64)>) {
    if let Some(placeholder) = placeholder {
        assert_eq!(inode(victim_path), placeholder);
        assert!(fs::read_dir(victim_path).unwrap().next().is_none());
    } else {
        assert_eq!(
            victim_path.symlink_metadata().unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }
}

fn inode(path: &Path) -> (u64, u64) {
    let meta = path.symlink_metadata().unwrap();
    (meta.dev(), meta.ino())
}

fn store_identity(path: &Path) -> [(u64, u64); 3] {
    [
        inode(path),
        inode(&path.join("payload.v1.seg")),
        inode(&path.join("index.v1.redb")),
    ]
}

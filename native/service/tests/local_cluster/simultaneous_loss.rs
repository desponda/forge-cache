//! Stop the supervised group when its authority or write quorum is lost.
use super::recover_owner::{PausedController, children, wait_state};
use super::{
    Launch, PAYLOAD, PORT_FIXTURE, Service, TestRoot, closed, persistent_files, ready, reserve,
};
use forge_service::store::Store;
use rustix::{
    io::Errno,
    process::{PidfdFlags, Signal, pidfd_open, pidfd_send_signal},
};
use sha2::{Digest as _, Sha256};
use std::{fs, os::fd::OwnedFd, path::Path, time::Duration};
use tonic::Code;

use super::wire_client::{Blob, Client};

const EXIT: Duration = Duration::from_secs(15);

#[tokio::test]
async fn two_ack_supervisor_ends_and_reaps_every_owner_after_router_death() {
    let _ports = PORT_FIXTURE.lock().await;
    let root = TestRoot::new().unwrap();
    let dir = root.store("router-death").unwrap();
    let (launch, service, ports) = launch_two_ack(&root, &dir, "router-death");
    let parent = launch.group().unwrap();
    let roles =
        children(parent, ports).map(|pid| pidfd_open(pid.unwrap(), PidfdFlags::empty()).unwrap());
    let client = Client::new(&service);
    let seed = Blob::new(PAYLOAD);
    client.put(&[&seed]).await;
    client.read(&[&seed], &[Code::Ok]).await;
    let files = persistent_files(&dir);
    let layout = placement(&dir);
    drop(client);

    pidfd_send_signal(&roles[0], Signal::KILL).unwrap();
    await_failure(launch, service, ports, &roles, "router").await;

    assert_eq!(persistent_files(&dir), files);
    assert_eq!(placement(&dir), layout);
    for role in &super::ROLES[1..] {
        assert_stopped_copy(&dir.join(role), &seed);
    }
    let actions = open_existing(&dir.join("actions"));
    assert!(actions.pending_repairs(None).unwrap().is_empty());
}

#[tokio::test]
async fn two_ack_refuses_new_writes_when_two_managed_owners_are_lost() {
    let _ports = PORT_FIXTURE.lock().await;
    let root = TestRoot::new().unwrap();
    let dir = root.store("two-loss").unwrap();
    let (launch, service, ports) = launch_two_ack(&root, &dir, "two-loss");
    let parent = launch.group().unwrap();
    let original = children(parent, ports).map(|pid| pid.expect("four original serving children"));
    let roles = original.map(|pid| pidfd_open(pid, PidfdFlags::empty()).unwrap());
    let client = Client::new(&service);
    let seed = Blob::new(PAYLOAD);
    let admitted = Blob::new(b"two-copy acknowledgement before the second owner died");
    let refused = Blob::new(b"new upload after two owner processes are dead");
    client.put(&[&seed]).await;
    let files = persistent_files(&dir);
    let layout = placement(&dir);

    let controller = PausedController::pause(parent).await;
    pidfd_send_signal(&roles[3], Signal::KILL).unwrap();
    wait_state(original[3], b'Z').await;
    closed(ports[3]);
    assert_eq!(
        client.upload(&admitted).await.unwrap(),
        admitted.data.len() as i64
    );

    pidfd_send_signal(&roles[2], Signal::KILL).unwrap();
    wait_state(original[2], b'Z').await;
    closed(ports[2]);
    assert_eq!(
        children(parent, ports),
        [Some(original[0]), Some(original[1]), None, None]
    );
    client.read(&[&seed, &admitted], &[Code::Ok; 2]).await;

    let error = client
        .upload(&refused)
        .await
        .expect_err("one surviving owner cannot acknowledge a write");
    assert!(
        matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded),
        "{error}"
    );
    assert_eq!(
        children(parent, ports),
        [Some(original[0]), Some(original[1]), None, None]
    );
    for port in &ports[2..] {
        closed(*port);
    }

    drop(client);
    drop(controller);
    await_failure(launch, service, ports, &roles, "owner").await;

    assert_eq!(persistent_files(&dir), files);
    assert_eq!(placement(&dir), layout);
    for role in &super::ROLES[1..3] {
        assert_stopped_copy(&dir.join(role), &admitted);
    }
    // A failed upload may have left a partial copy. Only the acknowledged
    // degraded upload is entitled to a durable repair obligation.
    let actions = open_existing(&dir.join("actions"));
    let key: [u8; 32] = Sha256::digest(&admitted.data).into();
    assert_eq!(
        actions.pending_repairs(None).unwrap(),
        [(key, admitted.data.len() as u64)]
    );
}

fn launch_two_ack(root: &TestRoot, dir: &Path, label: &str) -> (Launch, Service, [u16; 4]) {
    let (held, ports) = reserve();
    drop(held);
    let launch = Launch::new(root, label);
    let mut command = launch.command(dir, ports, false);
    command.env("FORGE_MIRROR_ACKS", "2");
    let service = ready(root, command, ports);
    (launch, service, ports)
}

async fn await_failure(
    mut launch: Launch,
    mut service: Service,
    ports: [u16; 4],
    roles: &[OwnedFd; 4],
    failure: &str,
) {
    // Even a dropped client still needs a live runtime for HTTP/2 shutdown.
    let exit = tokio::task::spawn_blocking(move || service.wait(EXIT))
        .await
        .unwrap()
        .expect("launcher must exit after loss of critical roles");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    let error = exit.stderr.to_ascii_lowercase();
    assert!(
        error.contains(failure)
            && error.contains("exited unexpectedly")
            && !error.contains("shutdown deadline"),
        "{exit:?}"
    );
    launch.assert_reaped();
    for role in roles {
        assert_eq!(
            pidfd_send_signal(role, Signal::CONT),
            Err(Errno::SRCH),
            "managed role survived shutdown"
        );
    }
    ports.into_iter().for_each(closed);
}

fn placement(dir: &Path) -> [Vec<u8>; 2] {
    ["placement.v1", "members.v1"].map(|name| fs::read(dir.join("actions").join(name)).unwrap())
}

fn open_existing(dir: &Path) -> Store {
    Store::open_existing(dir, 16 << 20, 1024, 4096).expect("strictly reopen stopped fixture store")
}

fn assert_stopped_copy(dir: &Path, blob: &Blob) {
    let store = open_existing(dir);
    let key = Sha256::digest(&blob.data).into();
    let bytes = store
        .get_range(key, blob.data.len() as u64, 0..blob.data.len())
        .unwrap();
    assert_eq!(bytes.as_deref(), Some(blob.data.as_slice()), "{dir:?}");
}

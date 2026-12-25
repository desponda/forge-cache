//! Explicit guest acceptance drill for the supervisor's real-time retry.
use super::recover_owner::{PausedController, children, debt, expected_debt, wait_state};
use super::restart_budget::{FAILED, OFFLINE, assert_survivors, wait_offline};
use super::{
    Launch, PAYLOAD, PORT_FIXTURE, START, TestRoot, address, api, closed, connect, exact, owner_id,
    persistent_files, put, reserve,
};
use rustix::{
    io::Errno,
    process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal},
};
use sha2::{Digest as _, Sha256};
use std::{fs, time::Duration};
use tokio::time::{Instant, MissedTickBehavior, interval, timeout};
use tonic::transport::Channel;

const RETRY: Duration = Duration::from_secs(60);
const FRESH: &[u8] = b"new bytes while the original volume was detached";

#[tokio::test]
#[ignore = "guest acceptance drill waits for the real 60-second owner retry"]
async fn restored_owner_rejoins_after_delayed_retry_and_drains_debt() {
    let _ports = PORT_FIXTURE.lock().await;
    timeout(Duration::from_secs(110), exercise())
        .await
        .expect("delayed owner recovery fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("delayed-return").unwrap();
    let actions = dir.join("actions");
    let volume = dir.join(super::ROLES[FAILED]);
    let moved = root.path().join("original-volume");
    let (held, ports) = reserve();
    drop(held);

    let mut launch = Launch::new(&root, "delayed-return");
    let mut command = launch.command(&dir, ports, false);
    command.env("FORGE_MIRROR_ACKS", "2");
    let (service, offline) = root
        .start_watching_stderr(command, START, OFFLINE)
        .expect("two-ack launcher readiness");
    assert_eq!(service.ready.address, address(ports[0]));
    let parent = launch.group().unwrap();
    let before = children(parent, ports).map(|pid| pid.expect("four original serving children"));
    let victim = pidfd_open(before[FAILED], PidfdFlags::empty()).unwrap();
    let files = persistent_files(&dir);
    let router = connect(ports[0]).await;
    let seed = digest(PAYLOAD);
    put(&router, &seed, PAYLOAD).await;
    let owner = connect(ports[FAILED]).await;
    let pin = owner_id(&owner).await;
    exact(&owner, &seed, PAYLOAD).await;
    drop(owner);

    let controller = PausedController::pause(parent).await;
    fs::rename(&volume, &moved).unwrap();
    pidfd_send_signal(&victim, Signal::KILL).unwrap();
    wait_state(before[FAILED], b'Z').await;

    let resume = Instant::now();
    drop(controller);
    wait_offline(offline).await;
    assert_eq!(pidfd_send_signal(&victim, Signal::CONT), Err(Errno::SRCH));
    assert_survivors(parent, ports, before);

    let fresh = digest(FRESH);
    put(&router, &fresh, FRESH).await;
    exact(&router, &fresh, FRESH).await;
    for port in &ports[1..FAILED] {
        exact(&connect(*port).await, &fresh, FRESH).await;
    }
    let pending = expected_debt(1, FRESH.len());
    debt(&root, &actions, pending.clone(), None).await;
    assert_survivors(parent, ports, before);
    assert_eq!(
        volume.symlink_metadata().unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
    fs::rename(moved, &volume).unwrap();
    assert_eq!(persistent_files(&dir), files);

    let replacement = await_retry(parent, ports, before, &router, &seed).await;
    // The retry timer cannot have started before the supervisor was resumed.
    assert!(
        resume.elapsed() >= RETRY,
        "owner relaunched before the retry delay"
    );
    debt(&root, &actions, expected_debt(0, 0), Some(&pending)).await;

    let owner = connect(ports[FAILED]).await;
    assert_eq!(owner_id(&owner).await, pin);
    exact(&owner, &seed, PAYLOAD).await;
    exact(&owner, &fresh, FRESH).await;
    exact(&router, &fresh, FRESH).await;
    assert_eq!(persistent_files(&dir), files);
    let mut expected = before.map(Some);
    expected[FAILED] = Some(replacement);
    assert_eq!(children(parent, ports), expected);
    assert_eq!(launch.group(), Some(parent));
    drop((owner, router));
    launch.stop(service).await;
    ports.into_iter().for_each(closed);
}

async fn await_retry(
    parent: Pid,
    ports: [u16; 4],
    before: [Pid; 4],
    router: &Channel,
    seed: &api::Digest,
) -> Pid {
    let mut observations = interval(Duration::from_millis(100));
    observations.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut reads = interval(Duration::from_secs(5));
    reads.set_missed_tick_behavior(MissedTickBehavior::Skip);
    // The enclosing acceptance deadline covers the real timer and cleanup.
    loop {
        tokio::select! {
            _ = reads.tick() => exact(router, seed, PAYLOAD).await,
            _ = observations.tick() => {
                let now = children(parent, ports);
                for slot in 0..FAILED {
                    assert_eq!(now[slot], Some(before[slot]), "healthy role changed during retry delay");
                }
                if let Some(pid) = now[FAILED] {
                    assert_ne!(pid, before[FAILED], "owner was not replaced");
                    return pid;
                }
            }
        }
    }
}

fn digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

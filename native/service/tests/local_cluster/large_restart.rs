//! The managed large-owner restart preserves the pinned volume and repairs
//! an acknowledged sealed write made while the original owner was dead.
use super::{
    Launch, PORT_FIXTURE, ROLES, START, TestRoot, address, closed, ready,
    recover_owner::{PausedController, children, debt, expected_debt, replacement_pid, wait_state},
    reserve, timeout, wire,
};
use forge_service::store::{LARGE_INDEX_FILE, STANDARD_INDEX_FILE, STORE_SEGMENT_FILE};
use rustix::{
    io::Errno,
    process::{PidfdFlags, Signal, pidfd_open, pidfd_send_signal},
};
use std::{
    fs::{self, File},
    io::Read,
    os::unix::fs::MetadataExt,
    path::Path,
    time::Duration,
};

#[path = "../large_two_ack/protocol.rs"]
mod protocol;

const FAILED: usize = 3;
const SIZE: usize = (16 << 20) + 37;

fn volume_ids(root: &Path) -> [[(u64, u64); 3]; 4] {
    std::array::from_fn(|slot| {
        let dir = root.join(ROLES[slot]);
        let index = if slot == 0 {
            STANDARD_INDEX_FILE
        } else {
            LARGE_INDEX_FILE
        };
        [dir.clone(), dir.join(STORE_SEGMENT_FILE), dir.join(index)]
            .each_ref()
            .map(|path| {
                let metadata = path.symlink_metadata().unwrap();
                assert!(
                    if path == &dir {
                        metadata.is_dir()
                    } else {
                        metadata.is_file() && metadata.nlink() == 1
                    },
                    "unexpected role volume at {path:?}"
                );
                (metadata.dev(), metadata.ino())
            })
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_large_owner_restarts_with_its_pin_and_repairs_a_sealed_write() {
    let _ports = PORT_FIXTURE.lock().await;
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("managed large owner recovery deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let cache = root.path().join("managed-large");
    let scratch = root.store("scratch").unwrap().canonicalize().unwrap();
    let actions = cache.join("actions");
    let (held, ports) = reserve();
    drop(held);

    let mut launch = Launch::new(&root, "managed-large");
    let mut command = launch.command(&cache, ports, false);
    command
        .env("FORGE_LOCAL_CREATE_NEW", "1")
        .env("FORGE_CLUSTER_SPOOL_DIR", &scratch)
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env("FORGE_MIRROR_ACKS", "2");
    let service = ready(&root, command, ports);
    let parent = launch.group().unwrap();
    let before = children(parent, ports).map(|slot| slot.expect("four serving roles at readiness"));
    let originals = before.map(|pid| pidfd_open(pid, PidfdFlags::empty()).unwrap());
    let volumes = volume_ids(&cache);

    let mut routed = protocol::client(protocol::connect(service.ready.address).await);
    let kept = protocol::Blob::new(7, 53);
    let fresh = protocol::Blob::new(8, SIZE);
    protocol::write(&mut routed, &kept).await;
    protocol::status(&mut routed, None, &kept, true).await;
    let mut pins = Vec::with_capacity(3);
    for &port in &ports[1..] {
        let channel = protocol::connect(address(port)).await;
        let pin = protocol::owner_pin(channel.clone(), None).await;
        assert!(!pins.contains(&pin));
        protocol::read(&mut protocol::client(channel), Some(&pin), &kept).await;
        pins.push(pin);
    }

    // Stop only the supervisor. The router and two owner siblings continue
    // serving, while the victim cannot be replaced until we release the gate.
    let controller = PausedController::pause(parent).await;
    pidfd_send_signal(&originals[FAILED], Signal::KILL).unwrap();
    wait_state(before[FAILED], b'Z').await;
    closed(ports[FAILED]);
    protocol::read(&mut routed, None, &kept).await;
    protocol::write(&mut routed, &fresh).await;
    protocol::status(&mut routed, None, &fresh, true).await;
    protocol::read(&mut routed, None, &fresh).await;
    for (&port, pin) in ports[1..FAILED].iter().zip(&pins) {
        let mut direct = protocol::client(protocol::connect(address(port)).await);
        protocol::read(&mut direct, Some(pin), &fresh).await;
    }
    let pending = expected_debt(1, SIZE);
    debt(&root, &actions, pending.clone(), None).await;
    wait_state(parent, b'T').await;
    wait_state(before[FAILED], b'Z').await;
    closed(ports[FAILED]);
    drop(controller);

    let replacement = replacement_pid(parent, ports, before, FAILED).await;
    let replacement_handle = pidfd_open(replacement, PidfdFlags::empty()).unwrap();
    assert_eq!(
        pidfd_send_signal(&originals[FAILED], Signal::CONT),
        Err(Errno::SRCH)
    );
    debt(&root, &actions, expected_debt(0, 0), Some(&pending)).await;

    let mut env = Vec::new();
    File::open(format!("/proc/{}/environ", replacement.as_raw_nonzero()))
        .unwrap()
        .take(4097)
        .read_to_end(&mut env)
        .unwrap();
    assert!(env.len() <= 4096, "unexpected child environment size");
    for flag in [
        b"FORGE_REQUIRE_EXISTING_STORE=1".as_slice(),
        b"FORGE_LARGE_BLOBS=1",
        b"FORGE_LARGE_INVENTORY=1",
    ] {
        assert!(env.split(|&byte| byte == 0).any(|entry| entry == flag));
    }

    for (&port, pin) in ports[1..].iter().zip(&pins) {
        let channel = protocol::connect(address(port)).await;
        protocol::owner_pin(channel.clone(), Some(pin)).await;
        let mut direct = protocol::client(channel);
        protocol::read(&mut direct, Some(pin), &kept).await;
        protocol::read(&mut direct, Some(pin), &fresh).await;
    }
    protocol::status(&mut routed, None, &fresh, true).await;
    protocol::read(&mut routed, None, &fresh).await;
    let mut expected = before.map(Some);
    expected[FAILED] = Some(replacement);
    assert_eq!(children(parent, ports), expected);
    assert_eq!(volume_ids(&cache), volumes);
    assert_eq!(launch.group(), Some(parent));

    drop(routed);
    launch.stop(service).await;
    for handle in originals.iter().chain([&replacement_handle]) {
        assert_eq!(pidfd_send_signal(handle, Signal::CONT), Err(Errno::SRCH));
    }
    ports.into_iter().for_each(closed);
    assert!(fs::read_dir(scratch).unwrap().next().is_none());
}

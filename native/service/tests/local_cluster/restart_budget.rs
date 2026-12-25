//! An exhausted owner restart budget must leave the surviving service available.
use super::recover_owner::{children, replacement_pid};
use super::{
    Launch, PAYLOAD, PORT_FIXTURE, RPC, TestRoot, address, api, closed, connect, exact, owner_id,
    put, request, reserve,
};
use crate::wire::build::bazel::remote::execution::v2::capabilities_client::CapabilitiesClient;
use forge_service::store::Store;
use rustix::{
    io::Errno,
    process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal},
};
use sha2::{Digest as _, Sha256};
use std::{
    path::Path,
    sync::mpsc::Receiver,
    time::{Duration, Instant},
};
use tokio::time::{MissedTickBehavior, interval, timeout};
use tonic::{
    Code,
    transport::{Channel, Endpoint},
};

pub(super) const FAILED: usize = 3;
const WINDOW: Duration = Duration::from_secs(60);
pub(super) const OFFLINE: &[u8] = b"local-cluster: owner remains offline, retry in 60 seconds";
const DEGRADED: &[u8] = b"fresh bytes acknowledged after the supervisor reported an offline owner";

#[tokio::test]
async fn two_ack_supervisor_refuses_second_restart_in_the_same_owner_window() {
    let _ports = PORT_FIXTURE.lock().await;
    let root = TestRoot::new().unwrap();
    let dir = root.store("restart-budget").unwrap();
    let (held, ports) = reserve();
    drop(held);
    let mut launch = Launch::new(&root, "restart-budget");
    let mut command = launch.command(&dir, ports, false);
    command.env("FORGE_MIRROR_ACKS", "2");
    let (service, offline) = root
        .start_watching_stderr(command, super::START, OFFLINE)
        .expect("two-ack launcher readiness");
    assert_eq!(service.ready.address, address(ports[0]));
    let parent = launch.group().unwrap();
    let before = children(parent, ports).map(|role| role.expect("four original serving children"));
    let originals = before.map(|pid| pidfd_open(pid, PidfdFlags::empty()).unwrap());

    let client = connect(ports[0]).await;
    let digest = api::Digest {
        hash: format!("{:x}", Sha256::digest(PAYLOAD)),
        size_bytes: PAYLOAD.len() as i64,
    };
    put(&client, &digest, PAYLOAD).await;
    let owner_port = ports[FAILED];
    let initial = connect(owner_port).await;
    let pin = owner_id(&initial).await;
    exact(&initial, &digest, PAYLOAD).await;
    drop(initial);

    let first_loss = Instant::now();
    pidfd_send_signal(&originals[FAILED], Signal::KILL).unwrap();
    let replacement = replacement_pid(parent, ports, before, FAILED).await;
    let restarted = pidfd_open(replacement, PidfdFlags::empty()).unwrap();
    assert_eq!(
        pidfd_send_signal(&originals[FAILED], Signal::CONT),
        Err(Errno::SRCH)
    );

    // A spawned process ID alone cannot prove the replacement became
    // usable. Wait for the owner's RPC, then read through it and the router.
    let owner = usable_owner(owner_port).await;
    assert_eq!(owner_id(&owner).await, pin);
    exact(&owner, &digest, PAYLOAD).await;
    exact(&client, &digest, PAYLOAD).await;
    let mut expected = before.map(Some);
    expected[FAILED] = Some(replacement);
    assert_eq!(launch.group(), Some(parent));
    assert_eq!(children(parent, ports), expected);
    drop(owner);

    assert!(
        first_loss.elapsed() < WINDOW,
        "second loss missed the 60-second restart window"
    );
    pidfd_send_signal(&restarted, Signal::KILL).unwrap();
    wait_offline(offline).await;
    assert_eq!(
        pidfd_send_signal(&restarted, Signal::CONT),
        Err(Errno::SRCH)
    );
    assert_survivors(parent, ports, before);
    exact(&client, &digest, PAYLOAD).await;
    degraded_write(&client, ports).await;
    assert_survivors(parent, ports, before);

    drop(client);
    launch.stop(service).await;
    for pidfd in originals.iter().chain([&restarted]) {
        assert_eq!(
            pidfd_send_signal(pidfd, Signal::CONT),
            Err(Errno::SRCH),
            "managed role survived shutdown"
        );
    }
    ports.into_iter().for_each(closed);
    assert_durable_debt(&dir.join("actions"));
}

pub(super) async fn wait_offline(watch: Receiver<()>) {
    tokio::task::spawn_blocking(move || watch.recv_timeout(Duration::from_secs(15)))
        .await
        .unwrap()
        .expect("launcher reported the owner offline");
}

pub(super) fn assert_survivors(parent: Pid, ports: [u16; 4], before: [Pid; 4]) {
    let mut expected = before.map(Some);
    expected[FAILED] = None;
    assert_eq!(children(parent, ports), expected, "surviving roles changed");
    closed(ports[FAILED]);
}

pub(super) async fn degraded_write(client: &Channel, ports: [u16; 4]) {
    let digest = api::Digest {
        hash: format!("{:x}", Sha256::digest(DEGRADED)),
        size_bytes: DEGRADED.len() as i64,
    };
    put(client, &digest, DEGRADED).await;
    exact(client, &digest, DEGRADED).await;
    for port in &ports[1..FAILED] {
        exact(&connect(*port).await, &digest, DEGRADED).await;
    }
}

pub(super) fn assert_durable_debt(actions: &Path) {
    let store =
        Store::open_existing(actions, 16 << 20, 1024, 4096).expect("read closed action store");
    let key: [u8; 32] = Sha256::digest(DEGRADED).into();
    assert_eq!(
        store.pending_repairs(None).unwrap(),
        [(key, DEGRADED.len() as u64)]
    );
}

async fn usable_owner(port: u16) -> Channel {
    let endpoint = Endpoint::from_shared(format!("http://{}", address(port))).unwrap();
    timeout(Duration::from_secs(12), async {
        let mut probes = interval(Duration::from_millis(25));
        probes.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            probes.tick().await;
            let channel = endpoint.clone().connect_lazy();
            let mut client = CapabilitiesClient::new(channel.clone());
            match timeout(
                RPC,
                client.get_capabilities(request(api::GetCapabilitiesRequest::default())),
            )
            .await
            {
                Ok(Ok(_)) => return channel,
                Ok(Err(error))
                    if matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded) => {}
                Err(_) => {}
                Ok(Err(error)) => panic!("replacement owner capability probe: {error}"),
            }
        }
    })
    .await
    .expect("replacement owner did not become usable within its deadline")
}

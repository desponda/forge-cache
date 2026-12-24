#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
//! Edge startup fences and its lifetime placement lock against online traffic.

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

#[path = "support/mod.rs"]
mod support;

use sha2::{Digest as _, Sha256};
use std::{
    fs,
    net::{Ipv4Addr, SocketAddrV4, TcpListener},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::{sleep, timeout};
use tonic::{
    Code,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    ActionResult, BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest,
    action_cache_client::ActionCacheClient, batch_update_blobs_request,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

type Cas = ContentAddressableStorageClient<Channel>;
type Actions = ActionCacheClient<Channel>;

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(5);
const WAIT: Duration = Duration::from_secs(30);
const MAX_BYTES: u64 = 16 << 20;
const MAX_OBJECTS: u64 = 1024;
const MAX_PARTS: u64 = 4096;

fn endpoint(address: SocketAddrV4) -> Endpoint {
    Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(Duration::from_secs(2))
        .timeout(RPC)
}

async fn cas(address: SocketAddrV4) -> Cas {
    Cas::new(endpoint(address).connect().await.unwrap())
}

async fn actions(address: SocketAddrV4) -> Actions {
    Actions::new(endpoint(address).connect().await.unwrap())
}

fn digest(bytes: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn triple(ports: [u16; 3]) -> String {
    format!("{},{},{}", ports[0], ports[1], ports[2])
}

fn new_service() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("FORGE_MAX_BYTES", MAX_BYTES.to_string())
        .env("FORGE_MAX_OBJECTS", MAX_OBJECTS.to_string())
        .env("FORGE_MAX_PARTS", MAX_PARTS.to_string());
    command
}

fn edge(dir: &Path, port: u16, authority: u16) -> Command {
    let mut command = new_service();
    command
        .arg("cluster-edge")
        .arg(dir)
        .arg(port.to_string())
        .arg(authority.to_string());
    command
}

fn start_router(root: &TestRoot, dir: &Path, port: u16, groups: &[[u16; 3]]) -> Service {
    root.start(root.router(dir, port, groups), START)
        .expect("start authority router")
}

fn grow_command(actions: &Path, new_group: [u16; 3], dirs: &[PathBuf]) -> Command {
    let mut command = new_service();
    command
        .arg("grow")
        .arg(actions)
        .arg("2")
        .arg(triple(new_group));
    command.args(dirs);
    command.stdout(Stdio::null()).stderr(Stdio::null());
    command
}

fn reserve_ports() -> [TcpListener; 3] {
    std::array::from_fn(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap())
}

fn ports(reservations: &[TcpListener; 3]) -> [u16; 3] {
    reservations
        .each_ref()
        .map(|socket| socket.local_addr().unwrap().port())
}

async fn put(address: SocketAddrV4, blob: &[u8]) {
    let digest = digest(blob);
    let reply = cas(address)
        .await
        .batch_update_blobs(BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(digest.clone()),
                data: blob.to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .expect("edge CAS write")
        .into_inner();
    let [item] = reply.responses.as_slice() else {
        panic!("unexpected write reply: {reply:?}")
    };
    assert_eq!(item.digest.as_ref(), Some(&digest));
    assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);
}

async fn verify(address: SocketAddrV4, blob: &[u8]) {
    let expected = digest(blob);
    let reply = cas(address)
        .await
        .batch_read_blobs(BatchReadBlobsRequest {
            digest_function: 1,
            digests: vec![expected.clone()],
            ..Default::default()
        })
        .await
        .expect("edge CAS read")
        .into_inner();
    let [item] = reply.responses.as_slice() else {
        panic!("unexpected read reply: {reply:?}")
    };
    assert_eq!(item.digest.as_ref(), Some(&expected));
    assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);
    assert_eq!(item.data, blob);
}

fn failed_start(root: &TestRoot, command: Command, label: &str) {
    match root.start(command, START) {
        Err(error) => assert!(error.exit.is_some(), "{label} did not exit: {error}"),
        Ok(mut service) => {
            let exit = service.crash(RPC).expect("reap unexpected edge");
            panic!("{label} unexpectedly served: {exit:?}");
        }
    }
}

async fn wait_child(child: &mut std::process::Child) -> std::process::ExitStatus {
    timeout(WAIT, async {
        loop {
            if let Some(status) = child.try_wait().expect("poll growth process") {
                return status;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("growth process deadline")
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn edge_startup_fails_closed_and_its_lifetime_fences_growth() {
    timeout(Duration::from_secs(100), exercise())
        .await
        .expect("edge lifecycle deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let owner_dirs = ["owner-a", "owner-b", "owner-c"].map(|name| root.store(name).unwrap());
    let target_dirs = ["target-a", "target-b", "target-c"].map(|name| root.store(name).unwrap());
    let actions_dir = root.store("actions").unwrap();
    let empty_dir = root.store("empty-actions").unwrap();
    let mut owners: Vec<_> = owner_dirs
        .iter()
        .map(|dir| root.start(root.owner(dir, 0), START).expect("start owner"))
        .collect();
    let owner_ports: [u16; 3] = owners
        .iter()
        .map(|owner| owner.ready.address.port())
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let mut authority = start_router(&root, &actions_dir, 0, &[owner_ports]);
    let authority_port = authority.ready.address.port();

    // A missing authority, missing membership and two-ack configuration must
    // fail startup without manufacturing placement or membership files.
    let missing_authority_dir = root.store("missing-authority-actions").unwrap();
    let reused_authority_dir = root.store("reused-authority").unwrap();
    let unavailable_authority = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let unavailable_authority_port = unavailable_authority.local_addr().unwrap().port();
    drop(unavailable_authority);
    failed_start(
        &root,
        edge(&missing_authority_dir, 0, unavailable_authority_port),
        "missing authority must reject edge startup",
    );
    assert_eq!(fs::read_dir(&missing_authority_dir).unwrap().count(), 0);
    failed_start(
        &root,
        edge(&empty_dir, 0, authority_port),
        "missing membership must reject edge startup",
    );
    assert_eq!(fs::read_dir(&empty_dir).unwrap().count(), 0);
    let membership_before = fs::read(actions_dir.join("members.v1")).unwrap();
    let mut degraded = edge(&actions_dir, 0, authority_port);
    degraded.env("FORGE_MIRROR_ACKS", "2");
    failed_start(
        &root,
        degraded,
        "degraded edge must opt into durable repair",
    );
    let mut unpaired = edge(&actions_dir, 0, authority_port);
    unpaired
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_EDGE_REPAIR", "1");
    failed_start(&root, unpaired, "authority must enable edge repair first");
    assert_eq!(
        fs::read(actions_dir.join("members.v1")).unwrap(),
        membership_before
    );

    // Binding an owner port is rejected and leaves the owner serving.
    failed_start(
        &root,
        edge(&actions_dir, owner_ports[0], authority_port),
        "edge must reject owner-port overlap",
    );
    let owner_probe = cas(owners[0].ready.address).await;
    drop(owner_probe);

    let mut parallel_edge = edge(&actions_dir, 0, authority_port);
    parallel_edge
        .env("FORGE_CLUSTER_PARALLEL", "1")
        .env("FORGE_CLUSTER_READ_FALLBACK", "1");
    let mut first_edge = root.start(parallel_edge, START).expect("start first edge");
    let mut second_edge = root
        .start(edge(&actions_dir, 0, authority_port), START)
        .expect("start second edge");
    let edge_address = first_edge.ready.address;
    owners[2]
        .crash(RPC)
        .expect("stop one owner for strict-only check");
    let strict_bytes = b"edge must not acknowledge two copies";
    let strict_digest = digest(strict_bytes);
    let strict_reply = cas(edge_address)
        .await
        .batch_update_blobs(BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(strict_digest),
                data: strict_bytes.to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(strict_reply.code(), Code::Unavailable);
    owners[2] = root
        .start(root.owner(&owner_dirs[2], owner_ports[2]), START)
        .expect("restart strict mirror owner");
    // Full sort of v1 ranks for the 1:2 expansion places this bucket
    // at zero-based rank 41,839, outside the retained 21,845.
    let moved = b"gamma";
    assert_eq!(
        u16::from_le_bytes(Sha256::digest(moved)[..2].try_into().unwrap()),
        40382
    );
    put(edge_address, moved).await;
    let action_key = digest(b"edge action key");
    let action_result = ActionResult {
        stdout_digest: Some(digest(moved)),
        ..Default::default()
    };
    assert_eq!(
        actions(edge_address)
            .await
            .update_action_result(
                wire::build::bazel::remote::execution::v2::UpdateActionResultRequest {
                    action_digest: Some(action_key.clone()),
                    action_result: Some(action_result.clone()),
                    digest_function: 1,
                    ..Default::default()
                }
            )
            .await
            .expect("action forwards to authority")
            .into_inner(),
        action_result
    );

    // Reserve the new triple while every old listener still owns its port.
    let reservations = reserve_ports();
    let added_ports = ports(&reservations);

    // Stop the authority. Strict CAS remains available through the edge;
    // mutable actions fail unavailable until the same authority returns.
    authority.crash(RPC).expect("stop authority");
    verify(edge_address, moved).await;
    let unavailable = actions(edge_address)
        .await
        .get_action_result(
            wire::build::bazel::remote::execution::v2::GetActionResultRequest {
                action_digest: Some(action_key.clone()),
                digest_function: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(unavailable.code(), Code::Unavailable);

    // A different service taking the authority's old port cannot become the
    // action authority just because the TCP endpoint is reachable again.
    let mut reused = root
        .start(root.owner(&reused_authority_dir, authority_port), START)
        .expect("bind unrelated service to retired authority port");
    let reused_error = actions(edge_address)
        .await
        .get_action_result(
            wire::build::bazel::remote::execution::v2::GetActionResultRequest {
                action_digest: Some(action_key.clone()),
                digest_function: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(reused_error.code(), Code::Unavailable);
    reused.crash(RPC).expect("stop unrelated port reuse");

    for owner in &mut owners {
        owner.crash(RPC).expect("stop owner for offline growth");
    }

    let all_dirs: Vec<_> = owner_dirs.iter().chain(&target_dirs).cloned().collect();
    let mut grow = grow_command(&actions_dir, added_ports, &all_dirs);
    grow.current_dir(actions_dir.parent().unwrap());
    // Growth uses a nonblocking exclusive lock. A failed attempt must
    // exit before creating any targets or publishing a generation.
    let membership = fs::read(actions_dir.join("members.v1")).unwrap();
    for instance in [&mut first_edge, &mut second_edge] {
        let placement = fs::File::open(actions_dir.join("placement.v1")).unwrap();
        assert!(matches!(
            placement.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        let mut attempt = ChildGuard(grow.spawn().expect("try growth with live edge"));
        let status = wait_child(&mut attempt.0).await;
        assert_eq!(status.code(), Some(1), "expected lock refusal");
        assert_eq!(
            fs::read(actions_dir.join("members.v1")).unwrap(),
            membership
        );
        for target in &target_dirs {
            assert_eq!(fs::read_dir(target).unwrap().count(), 0);
        }
        instance.terminate(RPC).expect("stop edge");
    }
    let mut growth = ChildGuard(grow.spawn().expect("start offline growth"));
    let status = wait_child(&mut growth.0).await;
    assert!(status.success(), "growth failed: {status}");

    // Restart the enrolled owners and start the new generation on the same
    // authority port. The edge must read the expanded map and route to the
    // newly added owners, where the migrated bytes are checked directly.
    drop(reservations);
    owners = owner_dirs
        .iter()
        .zip(owner_ports)
        .map(|(dir, port)| {
            root.start(root.owner(dir, port), START)
                .expect("restart owner")
        })
        .collect();
    let mut targets: Vec<_> = target_dirs
        .iter()
        .zip(added_ports)
        .map(|(dir, port)| {
            root.start(root.owner(dir, port), START)
                .expect("start target owner")
        })
        .collect();
    let grown_groups = [owner_ports, added_ports];
    authority = start_router(&root, &actions_dir, authority_port, &grown_groups);
    let mut grown_edge = root
        .start(edge(&actions_dir, 0, authority_port), START)
        .expect("restart edge with grown placement");
    // Retained historical copies must not mask stale routing.
    for owner in &mut owners {
        owner.crash(RPC).expect("stop original owner");
    }
    verify(grown_edge.ready.address, moved).await;
    let restored = actions(grown_edge.ready.address)
        .await
        .get_action_result(
            wire::build::bazel::remote::execution::v2::GetActionResultRequest {
                action_digest: Some(action_key),
                digest_function: 1,
                ..Default::default()
            },
        )
        .await
        .expect("authority restart restores action forwarding")
        .into_inner();
    assert_eq!(restored, action_result);
    for target in &targets {
        verify(target.ready.address, moved).await;
    }
    grown_edge.terminate(RPC).expect("stop grown edge");
    authority.crash(RPC).expect("stop grown authority");
    for owner in &mut targets {
        owner.crash(RPC).expect("stop owner");
    }
}

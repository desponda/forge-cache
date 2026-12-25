//! Verify live and partial capacity reports against real pinned owners.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "../examples/forge-verify/operator/rpc.rs"]
#[allow(dead_code)]
mod rpc;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use rpc::{Blob, Client};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, Read},
    net::{Ipv4Addr, SocketAddrV4},
    path::Path,
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    sync::watch,
    task::{JoinHandle, JoinSet},
    time::timeout,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const START: Duration = Duration::from_secs(8);
const CALL: Duration = Duration::from_secs(6);
const EXIT: Duration = Duration::from_secs(4);
const LIMITS: [[u64; 3]; 3] = [[1000, 8, 8], [1000, 4, 8], [1000, 8, 3]];
const MANIFESTS: [&str; 2] = ["placement.v1", "members.v1"];

// The enrolled port never enters the ephemeral pool during replacement.
// The relay forwards bytes unchanged and accepts no more than four calls.
// With no owner it holds the handshake until the CLI's network deadline.
struct OwnerLink {
    port: u16,
    target: watch::Sender<Option<SocketAddrV4>>,
    task: JoinHandle<()>,
}

impl OwnerLink {
    async fn start(address: SocketAddrV4) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (target, route) = watch::channel(Some(address));
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept(), if connections.len() < 4 => {
                        let (mut client, _) = accepted.expect("fixture relay accept");
                        let mut route = route.clone();
                        let target = *route.borrow_and_update();
                        connections.spawn(async move {
                            let forward = async {
                                if let Some(target) = target {
                                    let mut owner = TcpStream::connect(target).await?;
                                    copy_bidirectional(&mut client, &mut owner).await?;
                                } else {
                                    // No handshake reply. Close when the timed-out
                                    // caller closes its side, or when retargeted.
                                    tokio::io::copy(&mut client, &mut tokio::io::sink()).await?;
                                }
                                Ok::<_, io::Error>(())
                            };
                            tokio::select! {
                                _ = timeout(CALL, forward) => {},
                                _ = route.changed() => {},
                            }
                        });
                    }
                    joined = connections.join_next(), if !connections.is_empty() => {
                        joined.unwrap().unwrap();
                    }
                }
            }
        });
        Self { port, target, task }
    }

    fn aim(&self, address: Option<SocketAddrV4>) {
        self.target.send(address).expect("fixture relay is live");
    }
}

impl Drop for OwnerLink {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn owner(root: &TestRoot, dir: &Path, slot: usize, strict: bool) -> Service {
    let [bytes, objects, parts] = LIMITS[slot];
    let mut command = root.owner(dir, 0);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MAX_BYTES", bytes.to_string())
        .env("FORGE_MAX_OBJECTS", objects.to_string())
        .env("FORGE_MAX_PARTS", parts.to_string())
        .env("FORGE_PREFILL_SOURCE", "1");
    if slot != 1 {
        command.env("FORGE_INVENTORY_PORT", "0");
    }
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START).expect("ready pinned owner")
}

fn stop(service: &mut Service) {
    let exit = service
        .terminate(EXIT)
        .expect("stop and reap fixture child");
    assert!(exit.status.success(), "{exit:?}");
}

async fn report(root: &TestRoot, config: &Path, complete: bool) -> Value {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .current_dir(root.path())
        .arg("cluster-capacity")
        .arg(config);
    let (reader, writer) = io::pipe().unwrap();
    let child = root.start_report(command, writer).unwrap();
    let stdout = tokio::task::spawn_blocking(move || {
        let mut buf = Vec::new();
        reader.take((32 << 10) + 1).read_to_end(&mut buf).unwrap();
        assert!(buf.len() <= 32 << 10);
        buf
    });
    let output = tokio::task::spawn_blocking(move || child.wait(CALL))
        .await
        .unwrap()
        .expect("bounded cluster-capacity invocation");
    assert_eq!(
        output.status.code(),
        Some(i32::from(!complete)),
        "{output:?}"
    );
    let json: Value =
        serde_json::from_slice(&stdout.await.unwrap()).expect("one JSON capacity report");
    assert_eq!(json["generation"], 1);
    assert_eq!(json["complete"], complete);
    assert_eq!(json["groups"].as_array().unwrap().len(), 1);
    json
}

fn check_report(
    report: &Value,
    order: [usize; 3],
    ports: [u16; 3],
    usage: [[u64; 3]; 3],
    last_status: &str,
    headroom: Value,
) {
    let group = &report["groups"][0];
    assert_eq!(group["group"], 0);
    assert_eq!(group["ports"], json!(order.map(|slot| ports[slot])));
    assert_eq!(group.get("quota_headroom"), Some(&headroom));
    let rows = group["owners"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    for (row, slot) in rows.iter().zip(order) {
        assert_eq!(row["port"], ports[slot]);
        let status = if slot == 2 { last_status } else { "ok" };
        assert_eq!(row["status"], status, "{row}");
        let capacity = &row["capacity"];
        if status != "ok" {
            assert_eq!(row.get("capacity"), Some(&Value::Null), "{row}");
            continue;
        }
        for (i, field) in ["bytes", "objects", "parts"].into_iter().enumerate() {
            let limit = LIMITS[slot][i];
            let used = usage[slot][i];
            assert_eq!(
                capacity[field],
                json!({
                    "limit": limit.to_string(), "used": used.to_string(), "remaining": (limit-used).to_string()
                })
            );
        }
        let bytes = usage[slot][0].to_string();
        assert_eq!(capacity["committed_end_bytes"], bytes);
        assert_eq!(capacity["payload_file_bytes"], bytes);
        assert_eq!(capacity["reserved_tail_bytes"], "0");
        assert_eq!(capacity["action_result_bytes"], "0");
        assert_eq!(capacity["segment_writable"], true);
        let indexed = if slot == 1 { Value::Null } else { json!(bytes) };
        assert_eq!(capacity.get("indexed_chunk_bytes"), Some(&indexed));
    }
}

fn stored(dir: &Path) -> [[u8; 32]; 2] {
    ["payload.v1.seg", "index.v1.redb"].map(|name| {
        let file = File::open(dir.join(name)).unwrap();
        const LIMIT: u64 = 8 << 20;
        let mut digest = Sha256::new();
        let read = io::copy(&mut file.take(LIMIT + 1), &mut digest).unwrap();
        assert!(read <= LIMIT, "fixture file unexpectedly large: {name}");
        digest.finalize().into()
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cluster_capacity_observes_cold_unequal_and_changed_owners() {
    timeout(Duration::from_secs(45), exercise())
        .await
        .expect("cluster capacity fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let dirs = ["owner-a", "owner-b", "owner-c"].map(|name| root.store(name).unwrap());
    let mut owners = std::array::from_fn::<_, 3, _>(|slot| owner(&root, &dirs[slot], slot, false));
    let third = OwnerLink::start(owners[2].ready.address).await;
    let ports = [
        owners[0].ready.address.port(),
        owners[1].ready.address.port(),
        third.port,
    ];

    // Descending ports discriminate committed ordering from sorting by port.
    let mut order = [0, 1, 2];
    order.sort_unstable_by_key(|&slot| std::cmp::Reverse(ports[slot]));
    let actions = root.store("actions").unwrap();
    let mut command = root.router(&actions, 0, &[order.map(|slot| ports[slot])]);
    command.env("TOKIO_WORKER_THREADS", "2");
    let mut router = root.start(command, START).expect("enrolled cluster ready");
    stop(&mut router);
    let manifests = MANIFESTS.map(|name| fs::read(actions.join(name)).unwrap());

    let cold = dirs.each_ref().map(|dir| stored(dir));
    let empty = report(&root, &actions, true).await;
    check_report(
        &empty,
        order,
        ports,
        [[0; 3]; 3],
        "ok",
        json!({ "bytes": "1000", "objects": "4", "parts": "3" }),
    );
    assert_eq!(dirs.each_ref().map(|dir| stored(dir)), cold);

    // These distinct small blobs each occupy one part. Each type of minimum
    // comes from a different owner after the direct writes.
    let blobs = [(1, 97), (2, 37), (3, 17), (4, 53)].map(|(tag, size)| Blob::new(vec![tag; size]));
    let assigned: [&[&Blob]; 3] = [&[&blobs[0], &blobs[1]], &[&blobs[2]], &[&blobs[3]]];
    for (owner, blobs) in owners.iter().zip(assigned) {
        Client::connect(owner)
            .await
            .unwrap()
            .put(blobs)
            .await
            .unwrap();
    }
    let used = [[134, 2, 2], [17, 1, 1], [53, 1, 1]];
    let minimum = json!({ "bytes": "866", "objects": "3", "parts": "2" });
    let seeded = dirs.each_ref().map(|dir| stored(dir));
    let warm = report(&root, &actions, true).await;
    check_report(&warm, order, ports, used, "ok", minimum.clone());
    assert_eq!(dirs.each_ref().map(|dir| stored(dir)), seeded);

    stop(&mut owners[2]);
    third.aim(None);
    let offline = report(&root, &actions, false).await;
    check_report(&offline, order, ports, used, "timeout", Value::Null);
    for slot in 0..2 {
        assert_eq!(stored(&dirs[slot]), seeded[slot]);
    }

    let foreign_dir = root.store("foreign-owner").unwrap();
    let mut foreign = owner(&root, &foreign_dir, 2, false);
    let foreign_before = stored(&foreign_dir);
    third.aim(Some(foreign.ready.address));
    let changed = report(&root, &actions, false).await;
    check_report(
        &changed,
        order,
        ports,
        used,
        "identity_mismatch",
        Value::Null,
    );
    assert_eq!(stored(&foreign_dir), foreign_before);
    Client::connect(&foreign)
        .await
        .unwrap()
        .read(&[], &assigned.concat())
        .await
        .unwrap();
    stop(&mut foreign);

    owners[2] = owner(&root, &dirs[2], 2, true);
    third.aim(Some(owners[2].ready.address));
    let reopened = stored(&dirs[2]);
    let recovered = report(&root, &actions, true).await;
    check_report(&recovered, order, ports, used, "ok", minimum);
    assert_eq!(stored(&dirs[2]), reopened);

    for (slot, owner) in owners.iter().enumerate() {
        let absent: Vec<_> = assigned
            .iter()
            .enumerate()
            .filter(|&(i, _)| i != slot)
            .flat_map(|(_, blobs)| blobs.iter().copied())
            .collect();
        Client::connect(owner)
            .await
            .unwrap()
            .read(assigned[slot], &absent)
            .await
            .unwrap();
    }
    for slot in 0..2 {
        assert_eq!(stored(&dirs[slot]), seeded[slot]);
    }
    assert_eq!(
        MANIFESTS.map(|name| fs::read(actions.join(name)).unwrap()),
        manifests
    );
    for owner in &mut owners {
        stop(owner);
    }
}

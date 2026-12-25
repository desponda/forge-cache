//! The digest lookup follows committed placement even if old copies survive.

use super::*;
use std::io::{self, Read as _};

const GROW: Duration = Duration::from_secs(15);

fn owners(root: &TestRoot, prefix: &str) -> [Service; 3] {
    std::array::from_fn(|slot| {
        let dir = root.store(&format!("{prefix}-{slot}")).unwrap();
        let mut command = root.owner(&dir, 0);
        command
            .env("FORGE_PREFILL_SOURCE", "1")
            .env("TOKIO_WORKER_THREADS", "2");
        root.start(command, START).expect("start inventory owner")
    })
}

fn append(root: &TestRoot, actions: &std::path::Path, ports: [u16; 3], size: i64) {
    let [a, b, c] = ports;
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .arg("grow-live")
        .arg(actions)
        .args(["1", "1", &format!("{a},{b},{c}")]);
    let (reader, writer) = io::pipe().unwrap();
    let report = root.start_report(command, writer).unwrap();
    let exit = report.wait(GROW).expect("wait for live append");
    assert_eq!(exit.status.code(), Some(0), "{exit:?}");
    let mut text = String::new();
    reader.take(1024).read_to_string(&mut text).unwrap();
    assert_eq!(
        text.trim(),
        format!("generation=2 scanned=2 moved=1 bytes={size} writes=3 actions=0")
    );
}

async fn expect_lookup(
    address: SocketAddrV4,
    blob: &Blob,
    generation: u64,
    group: usize,
    groups: usize,
    available: [bool; 3],
) {
    let path = format!("/api/lookup?hash={}", blob.digest.hash);
    let reply = http::request(address, Method::GET, &path, &[]).await;
    assert_eq!(reply.status, 200, "{path}: {}", reply.body);
    assert!(
        reply.headers["content-type"]
            .to_str()
            .unwrap()
            .starts_with("application/json")
    );
    assert_eq!(
        serde_json::from_str::<Value>(&reply.body).expect("lookup JSON"),
        json!({
            "generation": generation,
            "group": group,
            "groups": groups,
            "hash": blob.digest.hash,
            "size": blob.digest.size_bytes,
            "copies": available.map(|answers| answers.then_some(true)),
            "available": available,
            "complete": available.iter().all(|&answers| answers),
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn digest_lookup_tracks_the_active_group_after_live_append() {
    timeout(Duration::from_secs(45), exercise())
        .await
        .expect("digest growth fixture deadline");
}

async fn exercise() {
    // Fixed vectors from sorting the placement-v1 ranks of all 65,536
    // buckets with the two-group salt. In a 1:1 append the old group keeps
    // ranks 0..32768. The moving blob ranks 45919 and the stationary one 6570.
    let moving = Blob::new(1);
    let stationary = Blob::new(7);
    assert_eq!(
        moving.digest.hash,
        "48341d92e2c078cb4203d231be6402df6794f7114ff465e51174b293caba2438"
    );
    assert_eq!(
        stationary.digest.hash,
        "bb7a0e284885bdc424db0ab2d59277a2f82735c0f2066e0ce55e7325252e76d9"
    );

    let root = TestRoot::new().unwrap();
    let mut source = owners(&root, "source");
    let mut target = owners(&root, "target");
    let source_ports = source.each_ref().map(|owner| owner.ready.address.port());
    let target_ports = target.each_ref().map(|owner| owner.ready.address.port());
    let actions = root.store("actions").unwrap();
    let mut command = root.router(&actions, 0, &[source_ports]);
    command
        .env("FORGE_CLUSTER_DASHBOARD", "1")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("TOKIO_WORKER_THREADS", "2");
    let mut router = root.start(command, START).expect("start dashboard router");
    let address = router.ready.inventory.unwrap();

    let client = Client::connect(router.ready.address).await;
    timeout(CALL, client.put_batch(&[&moving, &stationary]))
        .await
        .unwrap()
        .unwrap();
    expect_lookup(address, &moving, 1, 0, 1, [true; 3]).await;
    expect_lookup(address, &stationary, 1, 0, 1, [true; 3]).await;
    for owner in &target {
        Client::connect(owner.ready.address)
            .await
            .verify_batch(&[(&moving, false), (&stationary, false)])
            .await;
    }

    append(&root, &actions, target_ports, moving.digest.size_bytes);
    expect_lookup(address, &moving, 2, 1, 2, [true; 3]).await;
    expect_lookup(address, &stationary, 2, 0, 2, [true; 3]).await;
    client
        .verify_batch(&[(&moving, true), (&stationary, true)])
        .await;
    for owner in &target {
        Client::connect(owner.ready.address)
            .await
            .verify_batch(&[(&moving, true), (&stationary, false)])
            .await;
    }

    // Make the new group's middle slot distinguishable from the intact
    // old triple. A lookup of the moved key must ignore historical copies.
    stop(&mut target[1]);
    let closed = tokio::net::TcpSocket::new_v4().unwrap();
    closed.set_reuseaddr(true).unwrap();
    closed
        .bind((std::net::Ipv4Addr::LOCALHOST, target_ports[1]).into())
        .unwrap();
    // Allow rebinding after close, then reserve the offline port exclusively.
    closed.set_reuseaddr(false).unwrap();
    expect_lookup(address, &moving, 2, 1, 2, [true, false, true]).await;
    expect_lookup(address, &stationary, 2, 0, 2, [true; 3]).await;
    for owner in &source {
        Client::connect(owner.ready.address)
            .await
            .verify_batch(&[(&moving, true), (&stationary, true)])
            .await;
    }

    stop(&mut router);
    for owner in &mut source {
        stop(owner);
    }
    stop(&mut target[0]);
    stop(&mut target[2]);
}

//! The persistent local profile admits a blob on its second verified read.
//! Router restart must clear RAM without losing the three durable copies.
use super::{
    Launch, PAYLOAD, PORT_FIXTURE, START, TestRoot, address, api, closed, connect, exact, http,
    persistent_files, put, reserve, verify_owners,
};
use hyper::Method;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{net::SocketAddrV4, path::Path};

#[derive(Debug, Default, PartialEq, Eq)]
struct Counters {
    resident_bytes: u64,
    resident_keys: u64,
    hits: u64,
    misses: u64,
    verified_fills: u64,
    owner_reads: u64,
}

fn metric(text: &str, name: &str) -> u64 {
    let mut values = text.lines().filter_map(|line| {
        let (key, value) = line.split_once(' ')?;
        (key == name).then_some(value)
    });
    let value = values.next().unwrap_or_else(|| panic!("missing {name}"));
    assert!(values.next().is_none(), "duplicate {name}");
    value.parse().unwrap()
}

async fn counters(inventory: SocketAddrV4) -> Counters {
    let report = http::scrape(inventory).await;
    let ram = |suffix| metric(&report, &format!("forge_cache_frontend_ram_{suffix}"));
    Counters {
        resident_bytes: ram("resident_bytes"),
        resident_keys: ram("resident_keys"),
        hits: ram("hits_total"),
        misses: ram("misses_total"),
        verified_fills: ram("verified_fills_total"),
        owner_reads: (0..3)
            .map(|peer| {
                metric(
                    &report,
                    &format!("forge_mirror_read_attempts_total{{group=\"0\",peer=\"{peer}\"}}"),
                )
            })
            .sum(),
    }
}

async fn verify_admission(router: u16, inventory: SocketAddrV4, digest: &api::Digest) {
    let reader = connect(router).await;
    exact(&reader, digest, PAYLOAD).await;
    assert_eq!(
        counters(inventory).await,
        Counters {
            misses: 1,
            verified_fills: 1,
            owner_reads: 1,
            ..Counters::default()
        },
        "the first verified fetch must leave the blob on probation"
    );
    exact(&reader, digest, PAYLOAD).await;
    let admitted = Counters {
        resident_bytes: PAYLOAD.len() as u64,
        resident_keys: 1,
        misses: 2,
        verified_fills: 2,
        owner_reads: 2,
        ..Counters::default()
    };
    assert_eq!(counters(inventory).await, admitted);
    drop(reader);

    // A fresh connection must use the same admitted bytes without making
    // another owner request. Exact bytes alone cannot distinguish a hit
    // from an owner-backed read.
    exact(&connect(router).await, digest, PAYLOAD).await;
    assert_eq!(
        counters(inventory).await,
        Counters {
            hits: 1,
            ..admitted
        }
    );
}

async fn verify_dashboard(inventory: SocketAddrV4, digest: &api::Digest) {
    let reply = http::request(inventory, Method::GET, "/api/cluster", &[]).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    let page: Value = serde_json::from_str(&reply.body).expect("cluster inventory JSON");
    assert_eq!(page["generation"], 1);
    assert_eq!(page["available"], json!([true, true, true]));
    assert_eq!(page["complete"], true);
    assert_eq!(
        page["rows"],
        json!([{
            "hash": digest.hash,
            "size": digest.size_bytes,
            "assigned_group": 0,
            "copies": [true, true, true]
        }])
    );
}

fn launch_profile(
    root: &TestRoot,
    launch: &Launch,
    dir: &Path,
    ports: [u16; 4],
    strict: bool,
) -> (super::Service, SocketAddrV4) {
    let mut command = launch.command(dir, ports, strict);
    command
        .env("FORGE_CLUSTER_DASHBOARD", "1")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_FRONTEND_RAM_BYTES", "33554432")
        .env("FORGE_FRONTEND_RAM_ADMISSION", "second-hit")
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if strict { "1" } else { "0" },
        );
    let service = root
        .start(command, START)
        .expect("RAM-enabled cluster readiness");
    assert_eq!(service.ready.address, address(ports[0]));
    let inventory = service
        .ready
        .inventory
        .expect("ephemeral dashboard listener");
    assert!(inventory.ip().is_loopback());
    assert!(!ports.contains(&inventory.port()));
    (service, inventory)
}

#[tokio::test]
async fn two_ack_second_hit_ram_starts_cold_after_strict_reopen() {
    let _ports = PORT_FIXTURE.lock().await;
    let root = TestRoot::new().unwrap();
    let dir = root.store("second hit").unwrap();
    let (held, ports) = reserve();
    let [router, a, b, c] = ports;
    drop(held);
    let owners = [a, b, c];
    let digest = api::Digest {
        hash: format!("{:x}", Sha256::digest(PAYLOAD)),
        size_bytes: PAYLOAD.len() as i64,
    };

    let mut fresh = Launch::new(&root, "ram-fresh");
    let (service, inventory) = launch_profile(&root, &fresh, &dir, ports, false);
    let writer = connect(router).await;
    put(&writer, &digest, PAYLOAD).await;
    drop(writer);
    assert_eq!(counters(inventory).await, Counters::default());
    verify_admission(router, inventory, &digest).await;
    verify_dashboard(inventory, &digest).await;
    let pins = verify_owners(owners, &digest).await;
    let files = persistent_files(&dir);
    fresh.stop(service).await;
    ports.into_iter().chain([inventory.port()]).for_each(closed);

    let mut reopen = Launch::new(&root, "ram-strict-reopen");
    let (service, inventory) = launch_profile(&root, &reopen, &dir, ports, true);
    assert_eq!(persistent_files(&dir), files);
    assert_eq!(counters(inventory).await, Counters::default());
    // No upload on reopen. Both cold reads must get the original bytes from
    // durable owners and qualify the digest again before the first RAM hit.
    verify_admission(router, inventory, &digest).await;
    verify_dashboard(inventory, &digest).await;
    assert_eq!(verify_owners(owners, &digest).await, pins);
    reopen.stop(service).await;
    ports.into_iter().chain([inventory.port()]).for_each(closed);
}

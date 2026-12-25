//! Dashboard policy at the supervised local-cluster command boundary.
use super::{
    Launch, PAYLOAD, PORT_FIXTURE, START, TestRoot, api, closed, connect, exact, put, refused,
    reserve,
};
use hyper::Method;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{fs, net::SocketAddrV4};

#[allow(dead_code)]
#[path = "../telemetry/http.rs"]
mod http;

const DASHBOARD: &str = "FORGE_CLUSTER_DASHBOARD";
const INVENTORY: &str = "FORGE_INVENTORY_PORT";
const PREFILL: &str = "FORGE_PREFILL_SOURCE";
const CAS_PAGE: &str = "/api/cluster";

#[tokio::test]
async fn dashboard_preflight_requires_inventory_and_refuses_owner_only_override() {
    let _ports = PORT_FIXTURE.lock().await;
    let root = TestRoot::new().unwrap();
    // If preflight were skipped, these reservations would produce the wrong
    // error before any of our filesystem assertions could distinguish it.
    let (_held, ports) = reserve();
    for (label, expected) in [("no-inventory", INVENTORY), ("prefill-override", PREFILL)] {
        let dir = root.store(label).unwrap();
        let mut launch = Launch::new(&root, label);
        let mut command = launch.command(&dir, ports, false);
        command.env(DASHBOARD, "1");
        if expected == PREFILL {
            command.env(INVENTORY, "0").env(PREFILL, "1");
        }
        let error = refused(root.start(command, START));
        assert!(error.contains(&expected.to_ascii_lowercase()), "{error}");
        launch.assert_reaped();
        assert!(fs::read_dir(dir).unwrap().next().is_none());
    }
}

#[tokio::test]
async fn dashboard_opt_in_reports_all_routed_copies_after_strict_reopen() {
    let _ports = PORT_FIXTURE.lock().await;
    let root = TestRoot::new().unwrap();
    let dir = root.store("dashboard").unwrap();
    let (held, ports) = reserve();
    drop(held);

    let mut metrics_only = Launch::new(&root, "metrics-only");
    let mut command = metrics_only.command(&dir, ports, false);
    command.env(INVENTORY, "0");
    let service = root
        .start(command, START)
        .expect("metrics-only launcher readiness");
    assert_eq!(service.ready.address, super::address(ports[0]));
    let address = service.ready.inventory.expect("metrics-only listener");
    assert!(address.ip().is_loopback());
    assert!(!ports.contains(&address.port()));
    let metrics = http::scrape(address).await;
    assert!(metrics.contains("forge_mirror_read_attempts_total"));
    for path in ["/", CAS_PAGE] {
        let reply = get(address, path).await;
        assert_eq!(reply.status, 404, "{path}: {}", reply.body);
    }
    metrics_only.stop(service).await;
    ports.into_iter().chain([address.port()]).for_each(closed);

    let mut dashboard = Launch::new(&root, "dashboard");
    let mut command = dashboard.command(&dir, ports, true);
    command.env(INVENTORY, "0").env(DASHBOARD, "1");
    let service = root
        .start(command, START)
        .expect("dashboard launcher readiness");
    assert_eq!(service.ready.address, super::address(ports[0]));
    let address = service.ready.inventory.expect("dashboard listener");
    assert!(address.ip().is_loopback());
    assert!(!ports.contains(&address.port()));

    let digest = api::Digest {
        hash: format!("{:x}", Sha256::digest(PAYLOAD)),
        size_bytes: PAYLOAD.len() as i64,
    };
    assert_eq!(page(address).await, expected(json!([])));
    let client = connect(ports[0]).await;
    put(&client, &digest, PAYLOAD).await;
    assert_eq!(
        page(address).await,
        expected(json!([{
            "hash": digest.hash, "size": digest.size_bytes,
            "assigned_group": 0, "copies": [true, true, true]
        }]))
    );

    let html = get(address, "/").await;
    assert_eq!(html.status, 200, "{}", html.body);
    assert!(
        html.headers["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/html")
    );
    assert_eq!(html.headers["cache-control"], "no-store");
    assert!(html.body.contains(&digest.hash));
    assert_eq!(html.body.matches("class=\"state present\"").count(), 3);

    // Inventory metadata is a placement observation. Read every owner
    // directly to establish that the payload behind each row is intact.
    for port in &ports[1..] {
        exact(&connect(*port).await, &digest, PAYLOAD).await;
    }
    drop(client);
    dashboard.stop(service).await;
    ports.into_iter().chain([address.port()]).for_each(closed);
}

async fn get(address: SocketAddrV4, path: &str) -> http::Reply {
    http::request(address, Method::GET, path, &[]).await
}

async fn page(address: SocketAddrV4) -> Value {
    let reply = get(address, CAS_PAGE).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.headers["content-type"], "application/json");
    assert_eq!(reply.headers["cache-control"], "no-store");
    serde_json::from_str(&reply.body).expect("cluster inventory JSON")
}

fn expected(rows: Value) -> Value {
    json!({
        "generation": 1, "group": 0, "groups": 1, "available": [true, true, true],
        "complete": true, "rows": rows, "next": null
    })
}

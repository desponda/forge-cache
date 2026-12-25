//! Read-only dashboard evidence against independently seeded loopback owners.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "cluster_dashboard/capacity.rs"]
mod capacity;
#[allow(dead_code)]
#[path = "router_recovery/client.rs"]
mod client;
#[allow(dead_code)]
#[path = "telemetry/http.rs"]
mod http;
#[path = "cluster_dashboard/lookup.rs"]
mod lookup;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use client::Client;
use hyper::Method;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{future::Future, net::SocketAddrV4, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{Code, Status};
use wire::build::bazel::remote::execution::v2::{ActionResult, Digest};

const START: Duration = Duration::from_secs(6);
const CONNECT: Duration = Duration::from_secs(3);
const CALL: Duration = Duration::from_secs(5);

struct Blob {
    label: &'static str,
    digest: Digest,
    data: Vec<u8>,
}

impl Blob {
    fn new(label: &'static str, data: &[u8]) -> Self {
        Self {
            label,
            digest: digest(data),
            data: data.to_vec(),
        }
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes)
    }
}

fn digest(bytes: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

async fn rpc<T>(call: impl Future<Output = Result<T, Status>>) -> Result<T, Status> {
    timeout(CALL, call)
        .await
        .expect("dashboard fixture RPC deadline")
}

fn stop(service: &mut Service) {
    let exit = service.terminate(CONNECT).expect("stop and reap service");
    assert!(exit.status.success(), "{exit:?}");
}

async fn get_json(address: SocketAddrV4, path: &str) -> Value {
    let reply = http::request(address, Method::GET, path, &[]).await;
    assert_eq!(reply.status, 200, "{path}: {}", reply.body);
    assert!(
        reply.headers["content-type"]
            .to_str()
            .unwrap()
            .starts_with("application/json"),
        "{path}"
    );
    serde_json::from_str(&reply.body).unwrap_or_else(|error| panic!("{path}: {error}"))
}

async fn html(address: SocketAddrV4, path: &str, hash: Option<&str>) {
    let reply = http::request(address, Method::GET, path, &[]).await;
    assert_eq!(reply.status, 200, "{path}: {}", reply.body);
    assert!(
        reply.headers["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/html"),
        "{path}"
    );
    assert!(reply.body.contains('<'), "{path}: empty or non-HTML body");
    if let Some(hash) = hash {
        assert!(
            reply.body.contains(&hash[..12]),
            "{path}: expected digest in HTML"
        );
    }
}

fn identity(row: &Value, digest: &Digest) {
    assert_eq!(row.get("hash"), Some(&json!(digest.hash)));
    assert_eq!(row.get("size"), Some(&json!(digest.size_bytes)));
}

fn rows(page: &Value) -> &[Value] {
    assert_eq!(page.get("next"), Some(&Value::Null), "short page {page}");
    page["rows"].as_array().expect("dashboard rows array")
}

fn contents(page: &Value, available: [bool; 3], expected: &[(&Blob, [Option<bool>; 3])]) {
    assert_eq!(page["generation"], 1);
    assert_eq!(page["group"], 0);
    assert_eq!(page["groups"], 1);
    assert_eq!(page["available"], json!(available));
    assert_eq!(page["complete"], available.into_iter().all(|member| member));
    let rows = rows(page);
    assert_eq!(rows.len(), expected.len(), "{page}");
    for (row, &(blob, copies)) in rows.iter().zip(expected) {
        identity(row, &blob.digest);
        assert_eq!(row["assigned_group"], 0);
        assert_eq!(row["copies"], json!(copies), "{}", blob.label);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cluster_dashboard_keeps_reachability_contents_ram_and_actions_distinct() {
    timeout(Duration::from_secs(55), exercise())
        .await
        .expect("dashboard topology deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dashboard_outage_page_links_to_the_healthy_group() {
    timeout(Duration::from_secs(45), outage_navigation())
        .await
        .expect("dashboard outage topology deadline");
}

async fn outage_navigation() {
    let root = TestRoot::new().unwrap();
    let mut owners: [[Service; 3]; 2] = std::array::from_fn(|group| {
        std::array::from_fn(|slot| {
            let path = root.store(&format!("owner-{group}-{slot}")).unwrap();
            let mut command = root.owner(&path, 0);
            command
                .env("FORGE_PREFILL_SOURCE", "1")
                .env("TOKIO_WORKER_THREADS", "2");
            root.start(command, START).expect("start inventory owner")
        })
    });
    let ports = owners
        .each_ref()
        .map(|group| group.each_ref().map(|owner| owner.ready.address.port()));
    let path = root.store("outage-dashboard").unwrap();
    let mut command = root.router(&path, 0, &ports);
    command
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_CLUSTER_DASHBOARD", "1")
        .env("TOKIO_WORKER_THREADS", "2");
    let mut router = root.start(command, START).expect("start dashboard router");
    let address = router.ready.inventory.unwrap();

    let blob = Blob::new("healthy inventory record", b"group one fixture 1");
    let client = Client::connect_once(router.ready.address).await;
    rpc(client.put_batch(&[&blob])).await.unwrap();
    html(address, "/", None).await;
    for owner in &mut owners[0] {
        stop(owner);
    }

    let response = http::request(address, Method::GET, "/", &[]).await;
    assert_eq!(response.status, 503);
    assert_eq!(response.headers["content-type"], "text/html; charset=utf-8");
    assert_eq!(response.headers["cache-control"], "no-store");
    assert!(response.body.contains("Inventory unavailable"));
    assert!(response.body.len() < 8 << 10);
    assert!(!response.body.contains("<table"));
    assert!(!response.body.contains(&blob.digest.hash));
    for link in ["/?group=1", "/hot", "/actions"] {
        assert!(response.body.contains(&format!("href=\"{link}\"")));
        html(
            address,
            link,
            (link == "/?group=1").then_some(blob.digest.hash.as_str()),
        )
        .await;
    }

    let healthy = get_json(address, "/api/cluster?group=1").await;
    assert_eq!(healthy["group"], 1);
    assert_eq!(healthy["groups"], 2);
    assert_eq!(healthy["available"], json!([true, true, true]));
    assert_eq!(healthy["complete"], true);
    assert_eq!(rows(&healthy).len(), 1);
    identity(&rows(&healthy)[0], &blob.digest);
    assert_eq!(rows(&healthy)[0]["assigned_group"], 1);
    assert_eq!(rows(&healthy)[0]["copies"], json!([true, true, true]));

    for (method, target, status) in [
        (Method::GET, "/api/cluster", 503),
        (Method::HEAD, "/", 405),
        (Method::GET, "/unknown", 404),
        (Method::GET, "/?group=2", 400),
    ] {
        let response = http::request(address, method, target, &[]).await;
        assert_eq!(response.status, status, "{target}");
        assert_eq!(response.headers["content-type"], "text/plain");
        assert!(response.body.is_empty(), "{target}");
    }

    drop(client);
    stop(&mut router);
    for owner in &mut owners[1] {
        stop(owner);
    }
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let mut owners: [Service; 3] = std::array::from_fn(|index| {
        let path = root.store(&format!("owner-{index}")).unwrap();
        let mut command = root.owner(&path, 0);
        command.env("FORGE_PREFILL_SOURCE", "1");
        root.start(command, START).expect("start inventory owner")
    });
    let ports = [owners.each_ref().map(|owner| owner.ready.address.port())];
    let off_path = root.store("metrics-only").unwrap();
    let mut off = root.router(&off_path, 0, &ports);
    off.env("FORGE_INVENTORY_PORT", "0");
    let mut metrics_only = root.start(off, START).expect("start metrics-only router");
    let metrics = metrics_only.ready.inventory.unwrap();
    http::scrape(metrics).await;
    let reply = http::request(metrics, Method::GET, "/api/cluster", &[]).await;
    assert_eq!(reply.status, 404, "cluster contents must be opt-in");
    stop(&mut metrics_only);

    let path = root.store("dashboard").unwrap();
    let mut command = root.router(&path, 0, &ports);
    command
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_CLUSTER_DASHBOARD", "1")
        .env("FORGE_FRONTEND_RAM_BYTES", "4096");
    let mut router = root.start(command, START).expect("start dashboard router");
    let address = router.ready.inventory.expect("dashboard listening address");
    let client = Client::connect_once(router.ready.address).await;

    let all = Blob::new("mirrored", b"all three owners");
    let split = Blob::new("partial replication", b"only first and middle owners");
    let single = Blob::new(
        "only on the owner that will stop",
        b"single offline replica",
    );
    rpc(client.put_batch(&[&all])).await.unwrap();
    for (index, owner) in owners.iter().enumerate() {
        let direct = Client::connect(owner.ready.address).await;
        match index {
            0 => rpc(direct.put_batch(&[&split])).await.unwrap(),
            1 => rpc(direct.put_batch(&[&split, &single])).await.unwrap(),
            _ => (),
        }
        direct
            .verify_batch(&[(&all, true), (&split, index != 2), (&single, index == 1)])
            .await;
    }
    let action = digest(b"dashboard-action");
    rpc(client.update(
        &action,
        &ActionResult {
            exit_code: 11,
            stdout_digest: Some(all.digest.clone()),
            ..Default::default()
        },
    ))
    .await
    .unwrap();

    let actions = get_json(address, "/api/actions").await;
    assert_eq!(rows(&actions).len(), 1);
    identity(&rows(&actions)[0], &action);
    assert!(rows(&get_json(address, "/api/hot").await).is_empty());
    rpc(client.stream(&single, 0, 0)).await.unwrap();
    let hot = get_json(address, "/api/hot").await;
    assert_eq!(rows(&hot).len(), 1);
    identity(&rows(&hot)[0], &single.digest);

    let mut initial = [
        (&all, [Some(true); 3]),
        (&split, [Some(true), Some(true), Some(false)]),
        (&single, [Some(false), Some(true), Some(false)]),
    ];
    initial.sort_by(|(a, _), (b, _)| a.digest.hash.cmp(&b.digest.hash));
    let endpoint = "/api/cluster?group=0";
    contents(&get_json(address, endpoint).await, [true; 3], &initial);
    let resume = format!("{endpoint}&after={}", initial[0].0.digest.hash);
    contents(&get_json(address, &resume).await, [true; 3], &initial[1..]);
    html(address, "/", None).await;
    html(address, "/?group=0", Some(&all.digest.hash)).await;
    html(address, "/hot", Some(&single.digest.hash)).await;
    html(address, "/actions", Some(&action.hash)).await;

    stop(&mut owners[1]);
    let partial: Vec<_> = initial
        .into_iter()
        .filter(|(blob, _)| blob.digest != single.digest)
        .map(|(blob, [a, _, c])| (blob, [a, None, c]))
        .collect();
    let outage = get_json(address, endpoint).await;
    contents(&outage, [true, false, true], &partial);

    rpc(client.stream(&single, 0, 0)).await.unwrap();
    let presence = rpc(client.missing(&single)).await;
    assert_eq!(
        presence.expect_err("RAM hit cannot prove presence").code(),
        Code::Unavailable
    );
    contents(
        &get_json(address, endpoint).await,
        [true, false, true],
        &partial,
    );
    let hot = get_json(address, "/api/hot").await;
    assert_eq!(rows(&hot).len(), 1);
    identity(&rows(&hot)[0], &single.digest);
    let actions = get_json(address, "/api/actions").await;
    assert_eq!(rows(&actions).len(), 1);
    identity(&rows(&actions)[0], &action);
    http::scrape(address).await;

    stop(&mut router);
    stop(&mut owners[0]);
    stop(&mut owners[2]);
}

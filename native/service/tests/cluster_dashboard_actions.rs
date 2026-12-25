//! Action inventory pages reveal keys without reading or publishing results.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "router_recovery/client.rs"]
mod client;
#[allow(dead_code)]
#[path = "telemetry/http.rs"]
mod http;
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
use forge_service::store::Store;
use hyper::Method;
use prost::Message;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{future::Future, net::SocketAddrV4, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{Code, Status};
use wire::build::bazel::remote::execution::v2::{ActionResult, Digest, OutputFile};

const START: Duration = Duration::from_secs(6);
const CONNECT: Duration = Duration::from_secs(3);
const CALL: Duration = Duration::from_secs(5);
const PAGE: usize = 32;
const ENDPOINT: &str = "/api/actions";
const PAYLOAD: &str = "private-cas-body-dashboard-fixture";
const LIVE_PATH: &str = "private-live-output-dashboard-fixture";
const STALE_PATH: &str = "private-stale-output-dashboard-fixture";

struct Blob {
    label: &'static str,
    digest: Digest,
    data: Vec<u8>,
}

impl Blob {
    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes)
    }
}

fn digest(data: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

fn cursor(key: &Digest) -> String {
    format!("{}-{}", key.hash, key.size_bytes)
}

fn with_output(path: &str, output: &Digest) -> ActionResult {
    ActionResult {
        exit_code: 73,
        output_files: vec![OutputFile {
            path: path.into(),
            digest: Some(output.clone()),
            ..Default::default()
        }],
        ..Default::default()
    }
}

async fn rpc<T>(call: impl Future<Output = Result<T, Status>>) -> Result<T, Status> {
    timeout(CALL, call)
        .await
        .expect("dashboard action fixture RPC deadline")
}

fn stop(service: &mut Service) {
    let exit = service.terminate(CONNECT).expect("stop and reap fixture");
    assert!(exit.status.success(), "{exit:?}");
}

async fn page(address: SocketAddrV4, after: Option<&str>, keys: &[Digest], next: Option<&str>) {
    let path = after.map_or_else(
        || ENDPOINT.to_string(),
        |after| format!("{ENDPOINT}?after={after}"),
    );
    let reply = http::request(address, Method::GET, &path, &[]).await;
    assert_eq!(reply.status, 200, "{path}: {}", reply.body);
    assert!(
        reply.headers["content-type"]
            .to_str()
            .unwrap()
            .starts_with("application/json")
    );
    let body: Value = serde_json::from_str(&reply.body).expect("valid action inventory JSON");
    let rows: Vec<_> = keys
        .iter()
        .map(|key| json!({ "hash": key.hash, "size": key.size_bytes }))
        .collect();
    assert_eq!(body["rows"], json!(rows), "{path}");
    assert_eq!(body.get("next"), Some(&json!(next)), "{path}");
    for (field, value) in body.as_object().unwrap() {
        match field.as_str() {
            "rows" | "next" => (),
            "generation" => assert_eq!(*value, 1),
            _ => panic!("unexpected action inventory field {field}"),
        }
    }
    assert_no_result(&reply.body);
}

fn assert_no_result(body: &str) {
    for secret in [
        PAYLOAD,
        LIVE_PATH,
        STALE_PATH,
        "output_files",
        "stdout_raw",
        "exit_code",
    ] {
        assert!(!body.contains(secret), "dashboard exposed {secret}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dashboard_actions_page_same_hash_keys_and_list_stale_metadata_without_contents() {
    timeout(Duration::from_secs(40), exercise())
        .await
        .expect("action dashboard fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("actions").unwrap();
    let mut hashes: Vec<[u8; 32]> = (0..34u8)
        .map(|id| Sha256::digest([b'a', id]).into())
        .collect();
    hashes.sort_unstable();
    let stale_hash = hashes[PAGE - 1];
    let mut keys: Vec<_> = hashes
        .into_iter()
        .map(|hash| Digest {
            hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(hash)),
            size_bytes: 2,
        })
        .collect();
    let live = keys[PAGE - 1].clone(); // Size 2, the last row in the first page.
    let stale = Digest {
        size_bytes: 10,
        ..live.clone()
    };
    keys.insert(PAGE, stale.clone());

    let missing = Blob {
        label: "absent action output",
        digest: digest(b"never published"),
        data: b"never published".to_vec(),
    };
    let stale_result = with_output(STALE_PATH, &missing.digest);
    let open = || Store::open_existing(&actions, 16 << 20, 1024, 4096).unwrap();
    let mut owners: [_; 3] = std::array::from_fn(|slot| {
        let dir = root.store(&format!("owner-{slot}")).unwrap();
        let mut command = root.owner(&dir, 0);
        command
            .env("FORGE_PREFILL_SOURCE", "1")
            .env("TOKIO_WORKER_THREADS", "2");
        root.start(command, START).expect("start owner")
    });
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let start_router = |reopen: bool| {
        let mut command = root.router(&actions, 0, &[ports]);
        command
            .env("FORGE_INVENTORY_PORT", "0")
            .env("FORGE_CLUSTER_DASHBOARD", "1")
            .env("TOKIO_WORKER_THREADS", "2");
        if reopen {
            command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        }
        root.start(command, START).expect("start dashboard router")
    };
    stop(&mut start_router(false));
    // Seed a stale persisted action only after stopping the enrolled router.
    // The public ActionCache path below must still reject this result.
    open()
        .put_action(
            stale_hash,
            stale.size_bytes as u64,
            &stale_result.encode_to_vec(),
        )
        .unwrap();
    let mut router = start_router(true);
    let address = router.ready.inventory.unwrap();
    let client = Client::connect_once(router.ready.address).await;

    let output = Blob {
        label: "real action output",
        digest: digest(PAYLOAD.as_bytes()),
        data: PAYLOAD.as_bytes().to_vec(),
    };
    rpc(client.put_batch(&[&output])).await.unwrap();
    let live_result = with_output(LIVE_PATH, &output.digest);
    rpc(client.update(&live, &live_result)).await.unwrap();
    for key in keys.iter().filter(|key| **key != live && **key != stale) {
        rpc(client.update(key, &ActionResult::default()))
            .await
            .unwrap();
    }
    assert_eq!(rpc(client.action(&live)).await.unwrap(), live_result);
    assert_eq!(
        rpc(client.missing(&missing)).await.unwrap(),
        std::slice::from_ref(&missing.digest)
    );
    assert_eq!(
        rpc(client.action(&stale))
            .await
            .expect_err("stale action cannot be served")
            .code(),
        Code::NotFound
    );

    let first_cursor = cursor(&live);
    page(address, None, &keys[..PAGE], Some(&first_cursor)).await;
    page(address, Some(&first_cursor), &keys[PAGE..], None).await;
    let stale_cursor = cursor(&stale);
    page(address, Some(&stale_cursor), &keys[PAGE + 1..], None).await;
    page(address, Some(&cursor(keys.last().unwrap())), &[], None).await;
    let html = http::request(
        address,
        Method::GET,
        &format!("/actions?after={first_cursor}"),
        &[],
    )
    .await;
    assert_eq!(html.status, 200);
    assert_no_result(&html.body);
    assert_eq!(rpc(client.action(&live)).await.unwrap(), live_result);
    assert_eq!(
        rpc(client.action(&stale)).await.unwrap_err().code(),
        Code::NotFound
    );

    stop(&mut router);
    assert_eq!(
        open()
            .get_action(stale_hash, stale.size_bytes as u64)
            .unwrap(),
        Some(stale_result.encode_to_vec())
    );
    for owner in &mut owners {
        stop(owner);
    }
}

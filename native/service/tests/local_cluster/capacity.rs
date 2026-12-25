//! A managed owner at its byte limit stays full across a fault and strict rejoin.
use super::{
    Cas, Launch, PORT_FIXTURE, RPC, START, TestRoot, address, api, closed, connect, exact,
    owner_id, persistent_files, put,
    recover_owner::{PausedController, children, replacement_pid, wait_state},
    request, reserve,
    wire_client::digest,
};
use hyper::Method;
use rustix::process::{PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use serde_json::{Value, json};
use std::{net::SocketAddrV4, path::Path, process::Command, time::Duration};
use tokio::time::{interval, timeout};
use tonic::{Code, transport::Channel};

#[path = "../../examples/forge-verify/process.rs"]
#[allow(dead_code)]
mod cli;
#[path = "../telemetry/http.rs"]
#[allow(dead_code)]
mod http;

const BYTES: u64 = 96;
const OBJECTS: u64 = 4;
const PARTS: u64 = 5;
const FAILED: usize = 3;
const CAPACITY: &str = "/api/capacity";
const SEED: [u8; 64] = [11; 64];
const VICTIM_ONLY: [u8; 32] = [23; 32];
const FULL_HEADROOM: Option<[u64; 3]> = Some([0, 2, 3]);

#[tokio::test]
async fn supervised_capacity_preserves_pressure_through_owner_loss_and_return() {
    let _ports = PORT_FIXTURE.lock().await;
    timeout(Duration::from_secs(65), exercise())
        .await
        .expect("supervised capacity fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("capacity-supervisor").unwrap();
    let actions = dir.join("actions");
    let (held, ports) = reserve();
    let [router, a, b, victim_port] = ports;
    let owner_ports = [a, b, victim_port];
    let mut launch = Launch::new(&root, "capacity-supervisor");
    let mut command = launch.command(&dir, ports, false);
    command
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_CLUSTER_DASHBOARD", "1")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_MAX_BYTES", BYTES.to_string())
        .env("FORGE_MAX_OBJECTS", OBJECTS.to_string())
        .env("FORGE_MAX_PARTS", PARTS.to_string());
    drop(held);
    let service = root
        .start(command, START)
        .expect("managed dashboard readiness");
    assert_eq!(service.ready.address, address(router));
    let inventory = service.ready.inventory.expect("dashboard address");
    assert!(inventory.ip().is_loopback() && !ports.contains(&inventory.port()));
    let parent = launch.group().unwrap();
    let before = children(parent, ports).map(|pid| pid.expect("all four managed roles"));
    let files = persistent_files(&dir);

    let empty = dashboard(inventory).await;
    check(&empty, None, [Some((0, 0)); 3], Some([96, 4, 5]));

    let seed = digest(&SEED);
    let victim_only = digest(&VICTIM_ONLY);
    let client = connect(router).await;
    put(&client, &seed, &SEED).await;
    for port in owner_ports {
        exact(&connect(port).await, &seed, &SEED).await;
    }
    let victim = connect(victim_port).await;
    let original_pin = owner_id(&victim).await;
    put(&victim, &victim_only, &VICTIM_ONLY).await;
    refuse_extra_byte(&victim).await;
    drop(victim);

    let full = [Some((64, 1)), Some((64, 1)), Some((96, 2))];
    check(&dashboard(inventory).await, None, full, FULL_HEADROOM);
    check(
        &operator(&root, &actions, true).await,
        Some(owner_ports),
        full,
        FULL_HEADROOM,
    );
    let html = http::request(inventory, Method::GET, "/capacity", &[]).await;
    assert_eq!(html.status, 200);
    assert!(
        html.body
            .contains("Group quota headroom: 0 bytes, 2 objects, 3 parts.")
    );
    assert!(html.body.contains("96 / 96"));

    let controller = PausedController::pause(parent).await;
    let pid = pidfd_open(before[FAILED], PidfdFlags::empty()).unwrap();
    pidfd_send_signal(&pid, Signal::KILL).unwrap();
    wait_state(before[FAILED], b'Z').await;
    closed(victim_port);
    let partial = [Some((64, 1)), Some((64, 1)), None];
    check(&dashboard(inventory).await, None, partial, None);
    check(
        &operator(&root, &actions, false).await,
        Some(owner_ports),
        partial,
        None,
    );
    let html = http::request(inventory, Method::GET, "/capacity", &[]).await;
    assert_eq!(html.status, 200);
    assert!(html.body.contains("Partial observation"));
    assert!(html.body.contains("Group quota headroom is unknown."));
    exact(&client, &seed, &SEED).await;
    wait_state(before[FAILED], b'Z').await;
    drop(controller);

    let replacement = replacement_pid(parent, ports, before, FAILED).await;
    let recovered = timeout(RPC, async {
        let mut attempts = interval(Duration::from_millis(100));
        loop {
            attempts.tick().await;
            let reply = http::request(inventory, Method::GET, CAPACITY, &[]).await;
            if reply.status == 503 {
                assert!(reply.body.is_empty());
                continue;
            }
            let report = capacity_json(reply);
            if report["complete"] == true {
                break report;
            }
            check(&report, None, partial, None);
        }
    })
    .await
    .expect("replacement did not answer pinned capacity probes");
    check(&recovered, None, full, FULL_HEADROOM);
    check(
        &operator(&root, &actions, true).await,
        Some(owner_ports),
        full,
        FULL_HEADROOM,
    );

    let victim = connect(victim_port).await;
    assert_eq!(owner_id(&victim).await, original_pin);
    exact(&victim, &seed, &SEED).await;
    exact(&victim, &victim_only, &VICTIM_ONLY).await;
    refuse_extra_byte(&victim).await;
    assert_eq!(persistent_files(&dir), files);
    let mut expected_roles = before.map(Some);
    expected_roles[FAILED] = Some(replacement);
    assert_eq!(children(parent, ports), expected_roles);
    drop((victim, client));
    launch.stop(service).await;
    ports.into_iter().chain([inventory.port()]).for_each(closed);
}

async fn dashboard(address: SocketAddrV4) -> Value {
    capacity_json(http::request(address, Method::GET, CAPACITY, &[]).await)
}

fn capacity_json(reply: http::Reply) -> Value {
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.headers["content-type"], "application/json");
    assert_eq!(reply.headers["cache-control"], "no-store");
    serde_json::from_str(&reply.body).expect("capacity JSON")
}

async fn operator(root: &TestRoot, actions: &Path, complete: bool) -> Value {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .current_dir(root.path())
        .arg("cluster-capacity")
        .arg(actions);
    let output = tokio::task::spawn_blocking(move || cli::output(&mut command, RPC, 8192))
        .await
        .unwrap()
        .expect("bounded cluster-capacity command");
    assert_eq!(
        output.status.code(),
        Some(i32::from(!complete)),
        "{output:?}"
    );
    serde_json::from_slice(&output.stdout).expect("one report, including on probe failure")
}

fn quota(limit: u64, used: u64) -> Value {
    json!({"limit": limit.to_string(), "used": used.to_string(), "remaining": (limit-used).to_string()})
}

fn check(
    report: &Value,
    ports: Option<[u16; 3]>,
    expected: [Option<(u64, u64)>; 3],
    headroom: Option<[u64; 3]>,
) {
    assert_eq!(report["generation"], 1);
    assert_eq!(report["complete"], expected.iter().all(Option::is_some));
    let groups = report["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 1);
    let group = &groups[0];
    assert_eq!(group["group"], 0);
    if let Some(ports) = ports {
        assert_eq!(group["ports"], json!(ports));
    }
    let rows = group["owners"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    for (slot, (row, expected)) in rows.iter().zip(expected).enumerate() {
        match ports {
            Some(ports) => assert_eq!(row["port"], ports[slot]),
            None => assert_eq!(row["slot"], slot),
        }
        let Some((bytes, objects)) = expected else {
            assert!(
                matches!(
                    row["status"].as_str(),
                    Some("transport_error" | "rpc_error" | "timeout")
                ),
                "{row}"
            );
            assert_eq!(row.get("capacity"), Some(&Value::Null));
            continue;
        };
        assert_eq!(row["status"], "ok", "{row}");
        let capacity = &row["capacity"];
        assert_eq!(capacity["bytes"], quota(BYTES, bytes));
        assert_eq!(capacity["objects"], quota(OBJECTS, objects));
        // Each fixture blob is one part and there are no owner actions.
        assert_eq!(capacity["parts"], quota(PARTS, objects));
        assert_eq!(capacity["payload_file_bytes"], bytes.to_string());
        assert_eq!(capacity.get("indexed_chunk_bytes"), Some(&Value::Null));
        assert_eq!(capacity["segment_writable"], true);
    }
    assert_eq!(
        group.get("quota_headroom"),
        Some(&json!(headroom.map(|[bytes, objects, parts]| json!({
            "bytes": bytes.to_string(), "objects": objects.to_string(), "parts": parts.to_string()
        }))))
    );
}

async fn refuse_extra_byte(channel: &Channel) {
    let byte = [45];
    let key = digest(&byte);
    let result = timeout(
        RPC,
        Cas::new(channel.clone()).batch_update_blobs(request(api::BatchUpdateBlobsRequest {
            requests: vec![api::batch_update_blobs_request::Request {
                digest: Some(key.clone()),
                data: byte.to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        })),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner();
    let [item] = result.responses.as_slice() else {
        panic!("expected one refusal")
    };
    assert_eq!(item.digest.as_ref(), Some(&key));
    assert_eq!(
        item.status.as_ref().unwrap().code,
        Code::ResourceExhausted as i32
    );
    let read = timeout(
        RPC,
        Cas::new(channel.clone()).batch_read_blobs(request(api::BatchReadBlobsRequest {
            digests: vec![key.clone()],
            ..Default::default()
        })),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner();
    let [item] = read.responses.as_slice() else {
        panic!("expected one absence")
    };
    assert_eq!(item.digest.as_ref(), Some(&key));
    assert_eq!(item.status.as_ref().unwrap().code, Code::NotFound as i32);
    assert!(item.data.is_empty());
}

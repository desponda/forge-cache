//! The fixed large layout reports only its enrolled CAS owners.
use super::*;
use crate::restart_ports::{release, reserve};
use std::{
    io::ErrorKind,
    net::{Ipv4Addr, TcpListener},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::task::JoinSet;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status, transport::Server};
use wire::forge::migration::v1::{
    CapacityQuota, CapacityRequest, CapacityResponse,
    migration_server::{Migration, MigrationServer},
};

const PIN: &str = "x-forge-static-replica-v1";
const INVENTORY: &str = "x-forge-large-inventory-v1";

fn large_owner(root: &TestRoot, dir: &Path, port: u16, quota: u64, inventory: bool) -> Service {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_MAX_BYTES", (129 << 20).to_string())
        .env("FORGE_MAX_OBJECTS", quota.to_string());
    if inventory {
        command.env("FORGE_LARGE_INVENTORY", "1");
    }
    let owner = root.start(command, WAIT).expect("strict large owner ready");
    assert_eq!(owner.ready.address.port(), port);
    owner
}

fn inspect(layout: &Path, strict: bool, observed: usize) -> Value {
    let mut command = cli("disposable-edge-capacity", layout);
    if strict {
        command.arg("--require-writable");
    }
    let result = run(&mut command);
    let complete = observed == 2;
    let expected_exit = if strict && !complete { 1 } else { 0 };
    assert_eq!(result.status.code(), Some(expected_exit), "{result:?}");
    assert_eq!(result.stderr.is_empty(), expected_exit == 0, "{result:?}");
    let report: Value = serde_json::from_slice(&result.stdout).expect("one capacity report");
    assert_eq!(report["schema"], "forge-disposable-capacity-v1");
    assert_eq!(report["copies"], 1);
    assert_eq!(report["complete"], complete);
    assert_eq!(report["observed_owners"], observed);
    let rows = report["owners"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    for (slot, row) in rows.iter().enumerate() {
        assert_eq!(row["slot"], slot);
    }
    for field in [
        "indexed_chunk_bytes",
        "payload_allocated_bytes",
        "index_allocated_bytes",
    ] {
        let sample = |row: &Value| {
            row["capacity"][field]
                .as_str()
                .map(|raw| raw.parse::<u128>().unwrap())
        };
        let total = sample(&rows[0])
            .zip(sample(&rows[1]))
            .map(|(a, b)| (a + b).to_string());
        assert_eq!(report["totals"][field], json!(total));
    }
    report
}

fn writable(report: &Value, slot: usize) {
    let row = &report["owners"][slot];
    let limit = QUOTAS[slot].to_string();
    assert_eq!(row["status"], "ok");
    assert_eq!(row["capacity"]["segment_writable"], true);
    assert_eq!(row["capacity"]["committed_end_bytes"], "0");
    assert_eq!(
        row["capacity"]["objects"],
        json!({"used": "0", "limit": limit, "remaining": limit})
    );
}

fn partial(layout: &Path, reason: &str) {
    for strict in [false, true] {
        let report = inspect(layout, strict, 1);
        writable(&report, 0);
        assert_eq!(
            report["owners"][1],
            json!({"slot": 1, "status": reason, "capacity": null})
        );
    }
}

struct BrokenCapacity {
    pin: String,
    calls: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl Migration for BrokenCapacity {
    async fn get_capacity(
        &self,
        request: Request<CapacityRequest>,
    ) -> Result<Response<CapacityResponse>, Status> {
        let call = self.calls.fetch_add(1, Ordering::Relaxed);
        assert_eq!(
            request.metadata().get(PIN).unwrap().to_str().unwrap(),
            self.pin
        );
        assert_eq!(request.metadata().get(INVENTORY).unwrap(), "1");
        let quota = CapacityQuota {
            used: 0,
            limit: 63,
            remaining: 63,
        };
        let mut reply = Response::new(CapacityResponse {
            bytes: Some(quota),
            objects: Some(CapacityQuota {
                remaining: if call == 0 { 63 } else { 62 },
                ..quota
            }),
            parts: Some(quota),
            segment_writable: true,
            ..CapacityResponse::default()
        });
        reply.metadata_mut().insert(PIN, self.pin.parse().unwrap());
        reply.metadata_mut().insert(INVENTORY, "1".parse().unwrap());
        Ok(reply)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_layout_capacity_requires_pinned_inventory_in_map_order() {
    let root = TestRoot::new().unwrap();
    let dirs = ["large-0", "large-1"].map(|name| root.store(name).unwrap());
    let pins = dirs.each_ref().map(|dir| {
        let mut cmd = cli("prepare-member", Path::new("--large"));
        prepared_pin(run(cmd.arg(dir)))
    });
    assert_ne!(pins[0], pins[1]);

    // Use descending ports so sorting by address cannot satisfy the slot oracle.
    let mut sockets = reserve::<2>().unwrap();
    sockets
        .sort_unstable_by_key(|listener| std::cmp::Reverse(listener.local_addr().unwrap().port()));
    let [left, right] = sockets;
    let port0 = release(left);
    let mut owner0 = large_owner(&root, &dirs[0], port0, QUOTAS[0], true);
    let port1 = release(right);
    let mut owner1 = large_owner(&root, &dirs[1], port1, QUOTAS[1], false);
    let actions: [_; 2] = std::array::from_fn(|_| {
        let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        socket.set_nonblocking(true).unwrap();
        socket
    });
    let [action0, action1] = actions
        .each_ref()
        .map(|socket| socket.local_addr().unwrap().port());
    let layout = root.path().join("layout");
    let [pin0, pin1] = pins;
    let output = run(cli("disposable-large-layout", &layout).args([
        format!("{port0}={pin0},{port1}={pin1}"),
        format!("{action0}={:064x},{action1}={:064x}", 1, 2),
    ]));
    assert!(output.status.success(), "{output:?}");
    let original = fs::read(&layout).unwrap();

    partial(&layout, "unsupported");
    assert!(owner1.terminate(WAIT).unwrap().status.success());
    owner1 = large_owner(&root, &dirs[1], port1, QUOTAS[1], true);
    for strict in [false, true] {
        let complete = inspect(&layout, strict, 2);
        writable(&complete, 0);
        writable(&complete, 1);
    }

    let exit = owner1.crash(WAIT).expect("kill and reap large owner");
    assert_eq!(
        exit.status.signal(),
        Some(rustix::process::Signal::KILL.as_raw())
    );
    for strict in [false, true] {
        let offline = inspect(&layout, strict, 1);
        writable(&offline, 0);
        let row = &offline["owners"][1];
        assert!(matches!(
            row["status"].as_str(),
            Some("transport_error" | "timeout")
        ));
        assert_eq!(row["capacity"], Value::Null);
    }

    // First accept the pinned fixture, then reject the same reply with one bad quota.
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port1))
        .await
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let broken = BrokenCapacity {
        pin: format!("large-v1.{pin1}"),
        calls: calls.clone(),
    };
    let mut fake = JoinSet::new();
    fake.spawn(async move {
        Server::builder()
            .add_service(MigrationServer::new(broken))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
    });
    writable(&inspect(&layout, true, 2), 1);
    partial(&layout, "invalid_response");
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    fake.shutdown().await;

    for socket in actions {
        assert_eq!(socket.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    }
    assert_eq!(fs::read(&layout).unwrap(), original);
    assert!(owner0.terminate(WAIT).unwrap().status.success());
}

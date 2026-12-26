//! Black-box acceptance for the fenced shared-catalog capacity observation.
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[path = "quorum_router_ram/voters.rs"]
mod voters;

use prost::Message;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    fs,
    net::{Ipv4Addr, SocketAddrV4},
    path::PathBuf,
    process::{Command, Output},
    sync::Arc,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};
use tonic::{Request, Response, Status};

const START: Duration = Duration::from_secs(10);
const EXIT: Duration = Duration::from_secs(4);
const ACTION: &[u8] = b"capacity fixture action";
const WARM_BATCH: &[u8] = b"capacity fixture batch";
const WARM_STREAM: &[u8] = b"capacity fixture stream";
const PARTIAL: &[u8] = b"capacity fixture partial";

fn digest(data: &[u8]) -> wire::build::bazel::remote::execution::v2::Digest {
    wire::build::bazel::remote::execution::v2::Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

fn action() -> wire::build::bazel::remote::execution::v2::ActionResult {
    wire::build::bazel::remote::execution::v2::ActionResult {
        exit_code: 0,
        stdout_digest: Some(digest(WARM_STREAM)),
        ..Default::default()
    }
}

struct Owner {
    port: u16,
    pin: [u8; 32],
    service: Service,
}

fn start_owner(root: &TestRoot, slot: usize, bytes: u64) -> Owner {
    let dir = root.store(&format!("owner-{slot}")).unwrap();
    let mut store = forge_service::store::Store::open(&dir, bytes, 7, 11).unwrap();
    let pin = store.ensure_member_id().unwrap();
    drop(store);

    let mut command = root.owner(&dir, 0);
    command
        .env("FORGE_PREFILL_SOURCE", "1")
        .env("FORGE_MAX_BYTES", bytes.to_string())
        .env("FORGE_MAX_OBJECTS", "7")
        .env("FORGE_MAX_PARTS", "11");
    let service = root
        .start(command, START)
        .expect("capacity-enabled owner ready");
    Owner {
        port: service.ready.address.port(),
        pin,
        service,
    }
}

fn command(config: &std::path::Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("FORGE_MIRROR_ACKS", "2")
        .arg("quorum-capacity")
        .arg(config);
    command
}

fn run(config: &std::path::Path) -> Output {
    command(config).output().expect("run quorum-capacity")
}

fn stop(owners: &mut [Owner; 3]) {
    for owner in owners {
        let exit = owner.service.terminate(EXIT).expect("stop and reap owner");
        assert!(exit.status.success(), "{exit:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_capacity_reports_one_fenced_catalog_cut_and_real_owner_headroom() {
    timeout(Duration::from_secs(35), async {
        let root = TestRoot::new().unwrap();
        let mut owners = std::array::from_fn(|slot| start_owner(&root, slot, 1_000 + slot as u64));
        let lab = voters::Lab::start(
            &root,
            owners.each_ref().map(|owner| (owner.port, owner.pin)),
        )
        .await;

        let result = run(&lab.config);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(report["schema"], "forge-quorum-capacity-v1");
        assert_eq!(report["state"], "active");
        assert_eq!(report["revision"], 1);
        assert_eq!(report["generation"], 1);
        assert_eq!(report["acks"], 2);
        assert_eq!(report["complete"], true);
        assert_eq!(report["repair_admission"], true);
        assert_eq!(
            report["replacement_history"],
            json!({"used": "0", "limit": "32", "remaining": "32"})
        );
        assert_eq!(report["destination"], serde_json::Value::Null);
        let action_bytes = action().encoded_len() as u64;
        assert_eq!(
            report["catalog"]["receipts"],
            json!({"used": "3", "limit": "65536", "remaining": "65533"})
        );
        assert_eq!(
            report["catalog"]["actions"],
            json!({"used": "1", "limit": "16384", "remaining": "16383"})
        );
        assert_eq!(
            report["catalog"]["action_bytes"],
            json!({
                "used": action_bytes.to_string(),
                "limit": "67108864",
                "remaining": (67108864 - action_bytes).to_string()
            })
        );
        assert_eq!(
            report["catalog"]["repairs"],
            json!({
                "used": "0", "limit": "4096", "remaining": "4096"
            })
        );
        let group = &report["groups"][0];
        assert_eq!(group["group"], 0);
        assert_eq!(group["weight"], 1);
        assert_eq!(group["buckets"], 65536);
        assert_eq!(
            group["ports"],
            serde_json::json!(owners.each_ref().map(|owner| owner.port))
        );
        assert_eq!(
            group["quota_headroom"],
            json!({
                "bytes": "1000", "objects": "7", "parts": "11"
            })
        );
        for (slot, owner) in owners.iter().enumerate() {
            let row = &group["owners"][slot];
            assert_eq!(row["port"], owner.port);
            assert_eq!(row["status"], "ok");
            assert_eq!(
                row["capacity"]["bytes"],
                json!({
                    "used": "0", "limit": (1000 + slot as u64).to_string(),
                    "remaining": (1000 + slot as u64).to_string()
                })
            );
            assert_eq!(row["capacity"]["objects"]["limit"], "7");
            assert_eq!(row["capacity"]["parts"]["limit"], "11");
            assert_eq!(row["capacity"]["segment_writable"], true);
            assert!(
                row["capacity"]["payload_filesystem_available_bytes"]
                    .as_str()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap()
                    > 0
            );
            assert!(
                row["capacity"]["index_filesystem_available_bytes"]
                    .as_str()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap()
                    > 0
            );
        }
        // Only catalog accounting changes. The same physical headroom must
        // still be reported after retiring a receipt and recording a repair.
        lab.remove_receipt(PARTIAL);
        lab.repair_ticket(WARM_BATCH);
        let changed = run(&lab.config);
        assert!(
            changed.status.success(),
            "{}",
            String::from_utf8_lossy(&changed.stderr)
        );
        let updated: serde_json::Value = serde_json::from_slice(&changed.stdout).unwrap();
        assert_eq!(
            updated["catalog"]["receipts"],
            json!({"used": "2", "limit": "65536", "remaining": "65534"})
        );
        assert_eq!(
            updated["catalog"]["repairs"],
            json!({"used": "1", "limit": "4096", "remaining": "4095"})
        );
        assert_eq!(
            updated["groups"][0]["quota_headroom"],
            group["quota_headroom"]
        );
        stop(&mut owners);
        lab.shutdown().await;
    })
    .await
    .expect("quorum capacity test deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_capacity_keeps_partial_owner_failure_and_fails_closed_on_metadata_loss() {
    let root = TestRoot::new().unwrap();
    let mut owners = std::array::from_fn(|slot| start_owner(&root, slot, 2048));
    let dead_port = owners[2].port;
    let lab = voters::Lab::start(
        &root,
        owners.each_ref().map(|owner| (owner.port, owner.pin)),
    )
    .await;
    let exit = owners[2].service.terminate(EXIT).unwrap();
    assert!(exit.status.success());

    let partial = run(&lab.config);
    assert_eq!(partial.status.code(), Some(1));
    let report: serde_json::Value = serde_json::from_slice(&partial.stdout)
        .expect("owner loss retains a machine-readable partial report");
    assert_eq!(report["schema"], "forge-quorum-capacity-v1");
    assert_eq!(report["complete"], false);
    let group = &report["groups"][0];
    assert_eq!(group["owners"][2]["port"], dead_port);
    assert_eq!(group["owners"][2]["status"], "transport_error");
    assert_eq!(group["owners"][2]["capacity"], serde_json::Value::Null);
    assert_eq!(group["quota_headroom"], serde_json::Value::Null);
    assert_eq!(group["filesystem_available_bytes"], serde_json::Value::Null);

    lab.offline(true);
    let unavailable = run(&lab.config);
    assert_eq!(unavailable.status.code(), Some(1));
    assert!(
        unavailable.stdout.is_empty(),
        "unexpected report: {}",
        String::from_utf8_lossy(&unavailable.stdout)
    );
    assert!(!unavailable.stderr.is_empty());

    for owner in &mut owners[..2] {
        let exit = owner.service.terminate(EXIT).expect("stop and reap owner");
        assert!(exit.status.success(), "{exit:?}");
    }
    lab.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_capacity_rejects_a_live_owner_with_the_wrong_identity() {
    let root = TestRoot::new().unwrap();
    let mut owners = std::array::from_fn(|slot| start_owner(&root, slot, 2048));
    let mut foreign = start_owner(&root, 3, 2048);
    assert_ne!(owners[2].pin, foreign.pin);
    let lab = voters::Lab::start(
        &root,
        [
            (owners[0].port, owners[0].pin),
            (owners[1].port, owners[1].pin),
            (foreign.port, owners[2].pin),
        ],
    )
    .await;

    let result = run(&lab.config);
    assert_eq!(result.status.code(), Some(1));
    let report: serde_json::Value = serde_json::from_slice(&result.stdout)
        .expect("wrong owner retains a machine-readable partial report");
    assert_eq!(report["complete"], false);
    let group = &report["groups"][0];
    assert_eq!(group["owners"][2]["port"], foreign.port);
    assert_eq!(group["owners"][2]["status"], "identity_mismatch");
    assert_eq!(group["owners"][2]["capacity"], serde_json::Value::Null);
    assert_eq!(group["quota_headroom"], serde_json::Value::Null);
    assert_eq!(group["filesystem_available_bytes"], serde_json::Value::Null);

    stop(&mut owners);
    let exit = foreign
        .service
        .terminate(EXIT)
        .expect("stop and reap foreign owner");
    assert!(exit.status.success(), "{exit:?}");
    lab.shutdown().await;
}

// The gate accepts an owner probe only after the initial CONFIG snapshot. The
// test then bumps CONFIG's mod revision while the probe is in flight.
struct ProbeGate {
    port: u16,
    accepted: Option<oneshot::Receiver<()>>,
    release: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl ProbeGate {
    async fn start(target: SocketAddrV4) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (seen, accepted) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        let task = tokio::spawn(async move {
            let (mut client, _) = listener.accept().await.unwrap();
            let _ = seen.send(());
            let _ = wait.await;
            if let Ok(mut owner) = TcpStream::connect(target).await {
                let _ = copy_bidirectional(&mut client, &mut owner).await;
            }
        });
        Self {
            port,
            accepted: Some(accepted),
            release: Some(release),
            task,
        }
    }
}

impl Drop for ProbeGate {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_capacity_discards_owner_samples_when_config_changes_mid_probe() {
    let root = TestRoot::new().unwrap();
    let mut owners = std::array::from_fn(|slot| start_owner(&root, slot, 2048));
    let mut gate = ProbeGate::start(SocketAddrV4::new(Ipv4Addr::LOCALHOST, owners[2].port)).await;
    let lab = voters::Lab::start(
        &root,
        [
            (owners[0].port, owners[0].pin),
            (owners[1].port, owners[1].pin),
            (gate.port, owners[2].pin),
        ],
    )
    .await;

    let config = lab.config.clone();
    let pending = tokio::task::spawn_blocking(move || run(&config));
    timeout(Duration::from_secs(8), gate.accepted.take().unwrap())
        .await
        .expect("owner probe reached gate")
        .expect("gate task alive");
    lab.rewrite_config();
    gate.release.take().unwrap().send(()).unwrap();
    let result = timeout(Duration::from_secs(10), pending)
        .await
        .expect("capacity CLI deadline")
        .unwrap();
    assert_eq!(result.status.code(), Some(1));
    assert!(
        result.stdout.is_empty(),
        "raced report must not escape: {}",
        String::from_utf8_lossy(&result.stdout)
    );
    assert!(
        String::from_utf8_lossy(&result.stderr).contains("catalog"),
        "expected a catalog-race error, got: {}",
        String::from_utf8_lossy(&result.stderr)
    );

    stop(&mut owners);
    lab.shutdown().await;
}

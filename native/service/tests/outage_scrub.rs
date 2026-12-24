#![cfg(target_os = "linux")]
//! Exercise scrub, foreground reads and a partially completed repair sweep.

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Generated upstream bindings.
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use forge_service::store::Store;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeSet,
    fs::{self, File, Permissions},
    io::{self, Read},
    net::{Ipv4Addr, SocketAddrV4},
    os::unix::{fs::PermissionsExt, process::ExitStatusExt},
    path::Path,
    process::{Command, ExitStatus, Output, Stdio},
    sync::{Arc, mpsc},
    thread,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};
use tonic::{
    Code, Request,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest, batch_update_blobs_request,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

type Cas = ContentAddressableStorageClient<Channel>;
type Item = ([u8; 32], u64);
type Missing = BTreeSet<Item>;

const FOLLOWUP: usize = 18;
const CAP: u64 = 8 << 20;
const OBJECTS: u64 = 64;
const PARTS: u64 = 4096;
const POLL: Duration = Duration::from_millis(10);
const RPC_LIMIT: Duration = Duration::from_secs(8);
const STARTUP_LIMIT: Duration = Duration::from_secs(10);
const CLEANUP_LIMIT: Duration = Duration::from_secs(2);
const RECOVERY_LIMIT: Duration = Duration::from_secs(20);
const OUTPUT_LIMIT: u64 = 16 << 10;

struct Child {
    root: Arc<cas_dir::Dir>,
    label: &'static str,
    stop: mpsc::Sender<()>,
    exited: mpsc::Receiver<io::Result<ExitStatus>>,
}

impl Child {
    fn spawn(
        root: &Arc<cas_dir::Dir>,
        label: &'static str,
        args: &[&str],
        env: &[(&str, &str)],
    ) -> Self {
        let (stop, stopping) = mpsc::channel();
        let (finished, exited) = mpsc::channel();
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command
            .args(args)
            .current_dir(&root.0)
            .env_clear()
            .env("TOKIO_WORKER_THREADS", "2")
            .env("FORGE_MAX_BYTES", CAP.to_string())
            .env("FORGE_MAX_OBJECTS", OBJECTS.to_string())
            .env("FORGE_MAX_PARTS", PARTS.to_string())
            .envs(env.iter().copied())
            .stdin(Stdio::null())
            .stdout(File::create(root.0.join(format!("{label}.out"))).unwrap())
            .stderr(File::create(root.0.join(format!("{label}.err"))).unwrap());
        let held_root = Arc::clone(root);
        thread::Builder::new()
            .name(format!("outage-scrub-{label}"))
            .spawn(move || {
                let _held_root = held_root;
                let result = (|| {
                    let mut process = command.spawn()?;
                    loop {
                        match process.try_wait() {
                            Ok(Some(status)) => return Ok(status),
                            Ok(None) => {}
                            Err(error) => {
                                let _ = process.kill();
                                let _ = process.wait();
                                return Err(error);
                            }
                        }
                        if !matches!(
                            stopping.recv_timeout(POLL),
                            Err(mpsc::RecvTimeoutError::Timeout)
                        ) {
                            let kill = process.kill();
                            let status = process.wait()?;
                            kill?;
                            return Ok(status);
                        }
                    }
                })();
                let _ = finished.send(result);
            })
            .expect("start child supervisor");
        Self {
            root: Arc::clone(root),
            label,
            stop,
            exited,
        }
    }

    fn log(&self, suffix: &str) -> Vec<u8> {
        let mut bytes = Vec::new();
        let path = self.root.0.join(format!("{}.{suffix}", self.label));
        File::open(path)
            .unwrap()
            .take(OUTPUT_LIMIT + 1)
            .read_to_end(&mut bytes)
            .unwrap();
        assert!(
            bytes.len() as u64 <= OUTPUT_LIMIT,
            "{} {suffix} output limit",
            self.label
        );
        bytes
    }

    fn exit_status(&self) -> Option<ExitStatus> {
        match self.exited.try_recv() {
            Ok(result) => Some(result.expect("supervise fixture child")),
            Err(mpsc::TryRecvError::Empty) => None,
            Err(mpsc::TryRecvError::Disconnected) => panic!("{} supervisor exited", self.label),
        }
    }

    async fn ready(&self) -> (SocketAddrV4, Option<SocketAddrV4>) {
        timeout(STARTUP_LIMIT, async {
            loop {
                if let Some(status) = self.exit_status() {
                    panic!(
                        "{} exited before readiness: {status}: {}",
                        self.label,
                        String::from_utf8_lossy(&self.log("err"))
                    );
                }
                let bytes = self.log("out");
                if let Some((line, _)) = std::str::from_utf8(&bytes).unwrap().split_once('\n') {
                    let (rpc, metrics) = line
                        .split_once(" inventory=")
                        .map_or((line, None), |(rpc, metrics)| (rpc, Some(metrics)));
                    let address = |value: &str| {
                        let endpoint: SocketAddrV4 =
                            value.parse().expect("child readiness address");
                        assert_eq!(*endpoint.ip(), Ipv4Addr::LOCALHOST);
                        assert_ne!(endpoint.port(), 0);
                        endpoint
                    };
                    return (address(rpc), metrics.map(address));
                }
                sleep(POLL).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{} readiness deadline: {}",
                self.label,
                String::from_utf8_lossy(&self.log("err"))
            )
        })
    }

    fn crash(self) {
        self.stop.send(()).expect("child alive at planned crash");
        let status = self
            .exited
            .recv_timeout(CLEANUP_LIMIT)
            .expect("child cleanup deadline")
            .expect("kill and reap fixture child");
        assert_eq!(status.signal(), Some(9), "{}: {status}", self.label);
    }

    async fn output(self) -> Output {
        timeout(RPC_LIMIT, async {
            loop {
                if let Some(status) = self.exit_status() {
                    return Output {
                        status,
                        stdout: self.log("out"),
                        stderr: self.log("err"),
                    };
                }
                sleep(POLL).await;
            }
        })
        .await
        .expect("fixture command exit deadline")
    }
}

async fn owner(
    root: &Arc<cas_dir::Dir>,
    label: &'static str,
    dir: &str,
    port: u16,
    objects: u64,
) -> (Child, SocketAddrV4) {
    let child = Child::spawn(
        root,
        label,
        &[dir, &port.to_string()],
        &[
            ("FORGE_PREFILL_SOURCE", "1"),
            ("FORGE_MAX_OBJECTS", &objects.to_string()),
        ],
    );
    let (address, dashboard) = child.ready().await;
    assert!(dashboard.is_none());
    (child, address)
}

async fn router(
    root: &Arc<cas_dir::Dir>,
    label: &'static str,
    port: u16,
    [a, b, c]: [u16; 3],
) -> (Child, SocketAddrV4, SocketAddrV4) {
    let child = Child::spawn(
        root,
        label,
        &[
            "cluster",
            "actions",
            &port.to_string(),
            &format!("{a},{b},{c}"),
        ],
        &[("FORGE_MIRROR_ACKS", "2"), ("FORGE_INVENTORY_PORT", "0")],
    );
    let (address, metrics) = child.ready().await;
    (child, address, metrics.expect("router metrics enabled"))
}

async fn client(address: SocketAddrV4) -> Cas {
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(CLEANUP_LIMIT)
        .timeout(RPC_LIMIT)
        .connect()
        .await
        .unwrap_or_else(|error| panic!("connect to {address}: {error}"));
    Cas::new(channel)
}

struct Blob {
    key: [u8; 32],
    digest: Digest,
    data: Vec<u8>,
}

impl Blob {
    fn new(index: u8) -> Self {
        let data = vec![index; 1024 + usize::from(index) * 17];
        let hash = Sha256::digest(&data);
        Self {
            key: hash.into(),
            digest: Digest {
                hash: format!("{hash:x}"),
                size_bytes: data.len() as i64,
            },
            data,
        }
    }

    fn item(&self) -> Item {
        (self.key, self.data.len() as u64)
    }
}

fn rpc<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(RPC_LIMIT);
    request
}

async fn write(client: &mut Cas, ledger: &[Blob]) {
    let reply = client
        .batch_update_blobs(rpc(BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: ledger
                .iter()
                .map(|blob| batch_update_blobs_request::Request {
                    digest: Some(blob.digest.clone()),
                    data: blob.data.clone(),
                    compressor: 0,
                })
                .collect(),
            ..Default::default()
        }))
        .await
        .expect("router write")
        .into_inner();
    assert_eq!(reply.responses.len(), ledger.len());
    for (item, blob) in reply.responses.into_iter().zip(ledger) {
        assert_eq!(item.digest.as_ref(), Some(&blob.digest));
        assert_eq!(item.status.map_or(0, |status| status.code), 0);
    }
}

async fn missing(client: &mut Cas, ledger: &[Blob]) -> Missing {
    let reply = client
        .batch_read_blobs(rpc(BatchReadBlobsRequest {
            digest_function: 1,
            digests: ledger.iter().map(|blob| blob.digest.clone()).collect(),
            ..Default::default()
        }))
        .await
        .expect("read acknowledgement ledger")
        .into_inner();
    assert_eq!(reply.responses.len(), ledger.len());
    let mut missing = Missing::new();
    for (item, blob) in reply.responses.into_iter().zip(ledger) {
        assert_eq!(item.digest.as_ref(), Some(&blob.digest));
        let code = Code::from_i32(item.status.map_or(0, |status| status.code));
        match code {
            Code::Ok => {
                assert_eq!(item.compressor, 0);
                assert!(
                    item.data == blob.data,
                    "wrong bytes for {}",
                    blob.digest.hash
                );
            }
            Code::NotFound => {
                assert!(item.data.is_empty());
                assert!(missing.insert(blob.item()));
            }
            _ => panic!("unexpected read status {code:?} for {}", blob.digest.hash),
        }
    }
    missing
}

async fn verify(client: &mut Cas, ledger: &[Blob]) {
    assert!(
        missing(client, ledger).await.is_empty(),
        "acknowledged blob unavailable"
    );
}

fn scrub(root: &Arc<cas_dir::Dir>, label: &'static str) -> Child {
    Child::spawn(
        root,
        label,
        &["scrub", "actions", "1", "0", "32", "start"],
        &[],
    )
}

fn verify_scrub(output: Output, sources: [u16; 3], ledger: &[Blob], absent: &Missing) {
    assert!(
        output.status.success(),
        "scrub failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let observed: Value = serde_json::from_slice(&output.stdout).expect("JSON scrub report");
    let mut findings: Vec<_> = ledger
        .iter()
        .filter(|blob| absent.contains(&blob.item()))
        .collect();
    findings.sort_unstable_by_key(|blob| blob.key);
    let findings: Vec<_> = findings
        .into_iter()
        .map(|blob| {
            json!({
                "hash": blob.digest.hash, "size": blob.data.len(),
                "missing_ports": [sources[0]], "corrupt_ports": [],
            })
        })
        .collect();
    let replicas: Vec<_> = sources.into_iter().enumerate().map(|(index, port)| {
        let missing = if index == 0 { absent.len() } else { 0 };
        json!({ "port": port, "verified": ledger.len() - missing, "missing": missing, "corrupt": 0 })
    }).collect();
    let bytes: usize = ledger.iter().map(|blob| blob.data.len()).sum();
    assert_eq!(
        observed,
        json!({
            "version": 1, "generation": "1", "group": 0, "scanned": ledger.len(),
            "checked": ledger.len(), "historical": 0, "logical_bytes": bytes,
            "replicas": replicas, "findings": findings, "next_cursor": "done",
        })
    );
}

async fn count(address: SocketAddrV4, metric: &str) -> usize {
    timeout(CLEANUP_LIMIT, async {
        let mut conn = TcpStream::connect(address)
            .await
            .expect("connect to router metrics");
        conn.write_all(
            format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
        let mut response = String::new();
        conn.take(OUTPUT_LIMIT + 1024)
            .read_to_string(&mut response)
            .await
            .unwrap();
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        let prefix = format!("forge_mirror_{metric}_total{{group=\"0\"}} ");
        response
            .lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .expect("expected group metric")
            .parse()
            .expect("integer counter")
    })
    .await
    .expect("router metrics deadline")
}

async fn repaired(address: SocketAddrV4, expected: usize) {
    timeout(RECOVERY_LIMIT, async {
        loop {
            let completed = count(address, "repair_completions").await;
            assert!(completed <= expected, "unexpected repair completion count");
            if completed == expected {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {expected} repair completions"));
}

fn durable_debt(dir: &Path) -> Missing {
    let store = Store::open(dir, CAP, OBJECTS, PARTS).expect("reopen stopped action authority");
    let mut debt = Missing::new();
    let mut after = None;
    loop {
        let page = store
            .pending_repairs(after)
            .expect("read persisted repair page");
        if page.is_empty() {
            return debt;
        }
        after = page.last().map(|(key, _)| *key);
        for item in page {
            assert!(debt.insert(item));
            assert!(debt.len() <= FOLLOWUP);
        }
    }
}

#[tokio::test]
async fn scrub_and_foreground_ledger_survive_a_partial_repair_restart() {
    timeout(Duration::from_secs(75), exercise())
        .await
        .expect("outage scrub deadline");
}

async fn exercise() {
    let root = Arc::new(cas_dir::Dir::new());
    fs::set_permissions(&root.0, Permissions::from_mode(0o700)).unwrap();
    for dir in ["owner0", "owner1", "owner2", "actions"] {
        fs::create_dir(root.0.join(dir)).unwrap();
    }
    let (owner0, first) = owner(&root, "owner0-initial", "owner0", 0, OBJECTS).await;
    let (owner1, second) = owner(&root, "owner1", "owner1", 0, OBJECTS).await;
    let (owner2, third) = owner(&root, "owner2", "owner2", 0, OBJECTS).await;
    let ports = [first.port(), second.port(), third.port()];
    let (initial, routed, metrics) = router(&root, "router-initial", 0, ports).await;
    let mut route = client(routed).await;
    let mut survivor1 = client(second).await;
    let mut survivor2 = client(third).await;
    let ledger: Vec<_> = (0..=FOLLOWUP as u8).map(Blob::new).collect();
    let seed = &ledger[..1];
    let acknowledged = &ledger[1..];
    assert_eq!(
        ledger.iter().map(Blob::item).collect::<Missing>().len(),
        ledger.len()
    );
    write(&mut route, seed).await;
    verify(&mut client(first).await, seed).await;
    verify(&mut survivor1, seed).await;
    verify(&mut survivor2, seed).await;

    owner0.crash();
    write(&mut route, acknowledged).await;
    assert_eq!(count(metrics, "degraded_write_items").await, FOLLOWUP);
    assert_eq!(count(metrics, "repair_completions").await, 0);
    let (failure, (), (), ()) = tokio::join!(
        scrub(&root, "scrub-offline").output(),
        verify(&mut route, &ledger),
        verify(&mut survivor1, &ledger),
        verify(&mut survivor2, &ledger),
    );
    assert_eq!(failure.status.code(), Some(1));
    assert!(failure.stdout.is_empty(), "failed scrub emitted a report");
    let reason = String::from_utf8_lossy(&failure.stderr);
    assert!(
        reason.contains("scrub inventory RPC failed for group 0: Unavailable"),
        "{reason}"
    );

    // The seed already occupies one slot. This first rejoin admits exactly one
    // new object, leaving a reproducible partial repair state without sleeps
    // raced against a fast owner or an injected production checkpoint.
    let (limited, returned) = owner(&root, "owner0-limited", "owner0", first.port(), 2).await;
    assert_eq!(returned, first);
    repaired(metrics, 1).await;
    let absent = missing(&mut client(returned).await, &ledger).await;
    assert_eq!(absent.len(), FOLLOWUP - 1);
    assert!(!absent.contains(&seed[0].item()));
    let (partial, ()) = tokio::join!(
        scrub(&root, "scrub-partial").output(),
        verify(&mut route, &ledger)
    );
    verify_scrub(partial, ports, &ledger, &absent);
    initial.crash();
    drop(route);
    let actions = root.0.join("actions");
    assert_eq!(durable_debt(&actions), absent);
    let metadata = ["placement.v1", "members.v1"];
    let placement = metadata.map(|name| fs::read(actions.join(name)).unwrap());

    limited.crash();
    let (restarted, rerouted, after_metrics) =
        router(&root, "router-restarted", routed.port(), ports).await;
    assert_eq!(rerouted, routed);
    let mut route = client(rerouted).await;
    verify(&mut route, &ledger).await;
    assert_eq!(count(after_metrics, "repair_completions").await, 0);
    let (restored, returned) =
        owner(&root, "owner0-restored", "owner0", first.port(), OBJECTS).await;
    assert_eq!(returned, first);
    repaired(after_metrics, absent.len()).await;

    let mut returning = client(returned).await;
    let (final_report, (), (), (), ()) = tokio::join!(
        scrub(&root, "scrub-recovered").output(),
        verify(&mut route, &ledger),
        verify(&mut returning, &ledger),
        verify(&mut survivor1, &ledger),
        verify(&mut survivor2, &ledger),
    );
    verify_scrub(final_report, ports, &ledger, &Missing::new());
    restarted.crash();
    assert!(durable_debt(&actions).is_empty());
    assert_eq!(
        metadata.map(|name| fs::read(actions.join(name)).unwrap()),
        placement
    );
    restored.crash();
    owner1.crash();
    owner2.crash();
    println!(
        "{} degraded acknowledgements, one repair before restart, {} after, {} exact copies per owner",
        FOLLOWUP,
        absent.len(),
        ledger.len()
    );
}

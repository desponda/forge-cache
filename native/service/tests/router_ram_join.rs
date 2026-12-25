//! Two independent clients share each of two verified fills on a real router.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "router_recovery/client.rs"]
mod client;
#[allow(dead_code)]
#[path = "telemetry/http.rs"]
mod http;
#[allow(dead_code)]
#[path = "../examples/ram-load/local.rs"]
mod local;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use client::Client;
use forge_service::store::Store;
use local::{Server, TrialDir, owner_reads};
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use sha2::{Digest as _, Sha256};
use std::{fs, net::SocketAddrV4, os::fd::OwnedFd, path::Path, sync::Arc, time::Duration};
use tokio::time::{sleep, timeout};
use wire::build::bazel::remote::execution::v2::Digest;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const CONNECT: Duration = Duration::from_secs(3);
const CALL: Duration = Duration::from_secs(8);
const EVENT: Duration = Duration::from_secs(3);
const SIZE: usize = (128 << 10) + 17;

struct Blob {
    label: &'static str,
    data: Vec<u8>,
    digest: Digest,
}

impl Blob {
    fn new() -> Self {
        let data: Vec<_> = (0..SIZE).map(|i| (i % 251) as u8).collect();
        Self {
            label: "joined read fixture",
            digest: Digest {
                hash: format!("{:x}", Sha256::digest(&data)),
                size_bytes: SIZE as i64,
            },
            data,
        }
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes)
    }
}

struct Paused(OwnedFd);

impl Paused {
    async fn owner(owner: &Server) -> Self {
        let pid = owner.pid();
        let fd = pidfd_open(
            Pid::from_raw(pid.try_into().unwrap()).unwrap(),
            PidfdFlags::empty(),
        )
        .expect("open fixture owner pidfd");
        let paused = Self(fd);
        pidfd_send_signal(&paused.0, Signal::STOP).expect("pause fixture owner");
        timeout(EVENT, async {
            loop {
                let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
                if status.lines().any(|line| {
                    line.strip_prefix("State:")
                        .and_then(|state| state.split_whitespace().next())
                        == Some("T")
                }) {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("owner reached stopped state");
        paused
    }
}

impl Drop for Paused {
    fn drop(&mut self) {
        let _ = pidfd_send_signal(&self.0, Signal::CONT);
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Stats {
    hits: u64,
    misses: u64,
    joins: u64,
    fills: u64,
    failures: u64,
    keys: u64,
    bytes: u64,
    attempts: [u64; 3],
    selected: [u64; 3],
}

async fn scrape(address: SocketAddrV4) -> Stats {
    let report = http::scrape_while_busy(address).await;
    let value = |name: &str| {
        let mut rows = report.lines().filter_map(|line| {
            let (key, value) = line.split_once(' ')?;
            (key == name).then_some(value)
        });
        let result = rows
            .next()
            .unwrap_or_else(|| panic!("missing metric {name}"))
            .parse()
            .unwrap();
        assert!(rows.next().is_none(), "duplicate metric {name}");
        result
    };
    let ram = |suffix: &str| value(&format!("forge_cache_frontend_ram_{suffix}"));
    let peers = |suffix: &str| {
        std::array::from_fn(|i| {
            value(&format!(
                "forge_mirror_read_{suffix}_total{{group=\"0\",peer=\"{i}\"}}"
            ))
        })
    };
    Stats {
        hits: ram("hits_total"),
        misses: ram("misses_total"),
        joins: ram("coalesced_joins_total"),
        fills: ram("verified_fills_total"),
        failures: ram("failures_total"),
        keys: ram("resident_keys"),
        bytes: ram("resident_bytes"),
        attempts: peers("attempts"),
        selected: peers("selected_items"),
    }
}

async fn joined_fill(
    clients: &[Client; 2],
    metrics: SocketAddrV4,
    owner: &Server,
    peer: usize,
    blob: &Blob,
    before: Stats,
    promote: bool,
) -> Stats {
    let paused = Paused::owner(owner).await;
    let mut expected = before;
    expected.misses += 2;
    expected.joins += 1;
    expected.attempts[peer] += 1;
    let joined = timeout(EVENT, async {
        loop {
            let actual = scrape(metrics).await;
            assert_eq!(
                actual.fills, before.fills,
                "fill completed while its owner was stopped"
            );
            assert_eq!(actual.selected, before.selected);
            assert_eq!(actual.failures, before.failures);
            assert!(
                actual
                    .attempts
                    .iter()
                    .zip(expected.attempts)
                    .all(|(&actual, expected)| actual <= expected),
                "unexpected owner dispatch: {actual:?}"
            );
            if actual == expected {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    });
    let first = clients[0].stream(blob, 0, 0);
    let second = clients[1].stream(blob, 0, 0);
    tokio::pin!(first, second);
    tokio::select! {
        biased;
        reply = &mut first => panic!("first caller completed before the join: {reply:?}"),
        reply = &mut second => panic!("second caller completed before the join: {reply:?}"),
        joined = joined => joined.expect("two misses joined one held owner read"),
    }
    drop(paused);

    let (first, second) = timeout(CALL, async { tokio::join!(first, second) })
        .await
        .expect("both joined streams finished");
    first.expect("first caller gets exact bytes and clean EOF");
    second.expect("second caller gets exact bytes and clean EOF");
    expected.fills += 1;
    expected.selected[peer] += 1;
    if promote {
        expected.keys = 1;
        expected.bytes = SIZE as u64;
    }
    assert_eq!(scrape(metrics).await, expected);
    expected
}

async fn assert_origins(metrics: &[SocketAddrV4; 3], origins: [u64; 3]) {
    for (&address, origin) in metrics.iter().zip(origins) {
        assert_eq!(owner_reads(address).await.unwrap(), [origin, 0]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_coalesced_fills_count_once_each_for_second_hit() {
    let binary = Path::new(env!("CARGO_BIN_EXE_forge-service"));
    let root = Arc::new(TrialDir::new().unwrap());
    let blob = Blob::new();
    let mut owners = Vec::with_capacity(3);
    let mut ports = [0; 3];
    let mut metrics = Vec::with_capacity(3);
    for (i, port) in ports.iter_mut().enumerate() {
        let path = root.0.join(format!("owner-{i}"));
        fs::create_dir(&path).unwrap();
        let mut store = Store::open(&path, 1 << 20, 16, 64).unwrap();
        store
            .put(Sha256::digest(&blob.data).into(), &blob.data)
            .unwrap();
        store.ensure_member_id().unwrap();
        drop(store);
        let mut command = Server::command(binary, &root.0);
        command
            .env("FORGE_REQUIRE_EXISTING_STORE", "1")
            .env("FORGE_INVENTORY_PORT", "0")
            .arg(path)
            .arg("0");
        let (owner, address, inventory) = Server::start(command, &root, Some(" inventory="))
            .await
            .expect("start pinned owner");
        *port = address.port();
        metrics.push(inventory.unwrap());
        owners.push(owner);
    }
    let owner_metrics: [_; 3] = metrics.try_into().unwrap();
    let actions = root.0.join("actions");
    fs::create_dir(&actions).unwrap();
    let [a, b, c] = ports;
    let mut command = Server::command(binary, &root.0);
    command
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_FRONTEND_RAM_BYTES", SIZE.to_string())
        .env("FORGE_FRONTEND_RAM_ADMISSION", "second-hit")
        .env("FORGE_FRONTEND_RAM_COALESCE", "1")
        .env("FORGE_INVENTORY_PORT", "0")
        .arg("cluster")
        .arg(actions)
        .arg("0")
        .arg(format!("{a},{b},{c}"));
    let (router, address, metrics) = Server::start(command, &root, Some(" inventory="))
        .await
        .expect("start RAM-enabled router");
    let metrics = metrics.unwrap();
    let clients = [
        Client::connect_once(address).await,
        Client::connect_once(address).await,
    ];
    let cold = Stats::default();
    assert_eq!(scrape(metrics).await, cold);
    assert_origins(&owner_metrics, [0, 0, 0]).await;

    let probation = joined_fill(&clients, metrics, &owners[0], 0, &blob, cold, false).await;
    assert_origins(&owner_metrics, [1, 0, 0]).await;
    let warm = joined_fill(&clients, metrics, &owners[1], 1, &blob, probation, true).await;
    assert_origins(&owner_metrics, [1, 1, 0]).await;

    timeout(CALL, clients[0].stream(&blob, 0, 0))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        scrape(metrics).await,
        Stats {
            hits: warm.hits + 1,
            ..warm
        }
    );
    assert_origins(&owner_metrics, [1, 1, 0]).await;
    drop(clients);
    router.stop().await.unwrap();
    for owner in owners {
        owner.stop().await.unwrap();
    }
}

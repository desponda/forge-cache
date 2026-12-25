//! Negative process checks for the opt-in local large two-ack authority.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "telemetry/http.rs"]
mod http;
#[allow(dead_code)]
mod support;
#[path = "large_ack_fences/wire_io.rs"]
mod wire_io;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use redb::{Database, ReadableTable, ReadableTableMetadata, TableDefinition, TableError};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    fs, io,
    io::Read as _,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use support::{Exit, Service, TestRoot};
use tokio::time::{sleep, timeout};
use tonic::Code;
use wire_io::{Artifact, connect, pin};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(35);
const FIXTURE: Duration = Duration::from_secs(180);
const SIZE: usize = (16 << 20) + 37;
const QUOTA: u64 = 64 << 20;
const TINY_QUOTA: u64 = 64 << 10;
const FILES: [&str; 2] = ["placement.v1", "members.v1"];

struct Lab {
    root: TestRoot,
    path: PathBuf,
    scratch: PathBuf,
    dirs: [PathBuf; 3],
}

impl Lab {
    fn new() -> Self {
        let root = TestRoot::new().unwrap();
        let path = root.store("authority").unwrap();
        let scratch = root.store("scratch").unwrap().canonicalize().unwrap();
        let dirs = ["first", "second", "third"].map(|name| root.store(name).unwrap());
        Self {
            root,
            path,
            scratch,
            dirs,
        }
    }

    fn sources(&self, third: u64) -> [Service; 3] {
        std::array::from_fn(|i| {
            owner(
                &self.root,
                &self.dirs[i],
                0,
                if i == 2 { third } else { QUOTA },
                false,
            )
        })
    }

    fn authority(&self, ports: [u16; 3], strict: bool) -> Service {
        let mut command = self.root.router(&self.path, 0, &[ports]);
        command
            .env("TOKIO_WORKER_THREADS", "2")
            .env("FORGE_MIRROR_ACKS", "2")
            .env("FORGE_CLUSTER_SPOOL_DIR", &self.scratch)
            .env("FORGE_INVENTORY_PORT", "0");
        if strict {
            command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        }
        self.root
            .start(command, START)
            .expect("large two-ack authority")
    }

    fn manifests(&self) -> [Vec<u8>; 2] {
        FILES.map(|name| fs::read(self.path.join(name)).unwrap())
    }

    fn empty_scratch(&self) {
        assert!(fs::read_dir(&self.scratch).unwrap().next().is_none());
    }
}

fn owner(root: &TestRoot, dir: &Path, port: u16, cap: u64, strict: bool) -> Service {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", cap.to_string());
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START).expect("dedicated owner ready")
}

fn stop(mut child: Service) {
    let exit = child.terminate(START).expect("reap owned process");
    assert!(exit.status.success(), "{exit:?}");
}

fn cli(root: &TestRoot, command: Command) -> (Exit, Vec<u8>) {
    let (out, writer) = io::pipe().unwrap();
    let exit = root
        .start_report(command, writer)
        .unwrap()
        .wait(START)
        .expect("CLI deadline");
    let mut bytes = Vec::new();
    out.take(4097).read_to_end(&mut bytes).unwrap();
    assert!(bytes.len() <= 4096, "CLI output exceeded fixture bound");
    (exit, bytes)
}

async fn debt(lab: &Lab, sizes: &[u64]) {
    let entries = sizes.len();
    let bytes = sizes.iter().sum::<u64>();
    let expected = json!({
        "version":1, "generation":"1", "capacity":65536, "entries":entries, "logical_bytes":bytes,
        "groups":[{"group":0,"entries":entries,"logical_bytes":bytes}],
    });
    timeout(Duration::from_secs(14), async {
        loop {
            let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
            command.env_clear().arg("repair-status").arg(&lab.path);
            let (status, output) = cli(&lab.root, command);
            if status.status.success() {
                assert_eq!(serde_json::from_slice::<Value>(&output).unwrap(), expected);
                return;
            }
            assert_eq!(status.status.code(), Some(1), "{status:?}");
            assert!(output.is_empty(), "{status:?}");
            assert!(
                status.stderr.contains("repair status busy")
                    || status.stderr.contains("action store busy"),
                "{status:?}"
            );
            sleep(Duration::from_millis(1100)).await;
        }
    })
    .await
    .expect("repair status deadline");
}

fn durable_debt(lab: &Lab, expected: Option<&Artifact>) {
    type Key = [u8; 32];
    const TABLE: TableDefinition<&Key, (u64, &Key)> = TableDefinition::new("repairs.v1");
    let db = Database::open(lab.path.join("index.v1.redb")).unwrap();
    let tx = db.begin_read().unwrap();
    let table = match tx.open_table(TABLE) {
        Ok(table) => table,
        Err(TableError::TableDoesNotExist(_)) if expected.is_none() => return,
        Err(error) => panic!("open stopped repair ledger: {error}"),
    };
    let mut rows = table.iter().unwrap();
    if let Some(artifact) = expected {
        let (key, row) = rows.next().expect("missing exact durable repair").unwrap();
        let (size, seal) = row.value();
        assert_eq!(key.value(), &artifact.key);
        assert_eq!(size, artifact.size());
        let checksum: Key = Sha256::new()
            .chain_update(b"forge-repair-v1\0")
            .chain_update(artifact.key)
            .chain_update(size.to_be_bytes())
            .finalize()
            .into();
        assert_eq!(seal, &checksum);
    }
    assert!(rows.next().is_none(), "unexpected durable repair row");
}

async fn repair_failures(router: &Service) -> u64 {
    let report = http::scrape_while_busy(router.ready.inventory.unwrap()).await;
    let counter = |name: &str| {
        let prefix = format!("forge_mirror_{name}_total{{group=\"0\"}} ");
        let mut rows = report.lines().filter_map(|line| line.strip_prefix(&prefix));
        let value = rows.next().unwrap().parse::<u64>().unwrap();
        assert!(rows.next().is_none(), "duplicate {name}");
        value
    };
    assert_eq!(counter("repair_completions"), 0);
    counter("repair_failures")
}

async fn wait_repair_failures(router: &Service, minimum: u64) {
    timeout(RPC, async {
        while repair_failures(router).await < minimum {
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("repair failure witness deadline");
}

async fn pin_and_loss() {
    let lab = Lab::new();
    let [first, second, third] = lab.sources(QUOTA);
    let ports = [&first, &second, &third].map(|o| o.ready.address.port());
    let original_pin = pin(connect(&third).await).await;
    let router = lab.authority(ports, false);
    let client = connect(&router).await;
    let manifests = lab.manifests();
    let baseline = Artifact::new(1, 128);
    assert_eq!(baseline.write(client.clone(), None).await.unwrap(), 128);

    // The replacement has the same port, standard large capability and
    // enough quota. Only its fresh member identity differs.
    stop(third);
    let foreign = lab.root.store("foreign-on-original-port").unwrap();
    let replacement = owner(&lab.root, &foreign, ports[2], QUOTA, false);
    assert_eq!(replacement.ready.address.port(), ports[2]);
    let direct = connect(&replacement).await;
    let replacement_pin = pin(direct.clone()).await;
    assert_ne!(replacement_pin, original_pin);
    let rejected = Artifact::new(2, SIZE);
    let wrong = rejected
        .write(client.clone(), None)
        .await
        .expect_err("wrong identity acknowledged");
    assert_eq!(wrong.code(), Code::Unavailable, "{wrong}");
    assert_eq!(wrong.message(), "wrong storage member");
    rejected.refused_status(client.clone()).await;
    rejected.absent(direct, Some(&replacement_pin)).await;
    debt(&lab, &[]).await;

    // Establish a real repair obligation during disconnection and then
    // reintroduce the wrong volume. It cannot satisfy the old obligation.
    stop(replacement);
    let existing_debt = Artifact::new(6, SIZE);
    assert_eq!(
        existing_debt.write(client.clone(), None).await.unwrap(),
        SIZE as i64
    );
    debt(&lab, &[SIZE as u64]).await;
    let replacement = owner(&lab.root, &foreign, ports[2], QUOTA, true);
    let direct = connect(&replacement).await;
    assert_eq!(pin(direct.clone()).await, replacement_pin);
    // One attempt can already be in flight when the replacement becomes
    // ready. Two further failures witness a retry with the replacement live.
    let before_retry = repair_failures(&router).await;
    wait_repair_failures(&router, before_retry + 2).await;
    existing_debt.absent(direct, Some(&replacement_pin)).await;
    debt(&lab, &[SIZE as u64]).await;
    stop(replacement);
    stop(second);
    // One survivor can serve an authenticated read, while a novel upload
    // and its status query must refuse replication.
    let no_quorum = Artifact::new(3, SIZE);
    let refusal = no_quorum
        .write(client.clone(), None)
        .await
        .expect_err("one owner acknowledged");
    assert_eq!(refusal.code(), Code::Unavailable, "{refusal}");
    no_quorum.refused_status(client.clone()).await;
    existing_debt.refused_status(client.clone()).await;
    baseline.read_tail(client, None).await;
    debt(&lab, &[SIZE as u64]).await;
    repair_failures(&router).await;
    assert_eq!(lab.manifests(), manifests);
    stop(router);
    durable_debt(&lab, Some(&existing_debt));
    lab.empty_scratch();
    stop(first);
}

async fn quota_and_debt() {
    let lab = Lab::new();
    let [first, second, third] = lab.sources(TINY_QUOTA);
    let ports = [&first, &second, &third].map(|o| o.ready.address.port());
    let original_pin = pin(connect(&third).await).await;
    let router = lab.authority(ports, false);
    let client = connect(&router).await;
    let ticket = Artifact::new(4, SIZE);
    stop(third);
    assert_eq!(ticket.write(client, None).await.unwrap(), SIZE as i64);
    debt(&lab, &[SIZE as u64]).await;
    stop(router);
    durable_debt(&lab, Some(&ticket));

    let third = owner(&lab.root, &lab.dirs[2], ports[2], TINY_QUOTA, true);
    let direct = connect(&third).await;
    assert_eq!(pin(direct.clone()).await, original_pin);
    let denial = ticket
        .write(direct.clone(), Some(&original_pin))
        .await
        .unwrap_err();
    assert_eq!(denial.code(), Code::ResourceExhausted, "{denial}");
    assert_eq!(denial.message(), "cache full");
    ticket.absent(direct.clone(), Some(&original_pin)).await;

    // Start a clean worker counter with all three original pins reachable.
    // This requires an actual failed repair attempt, not just an early
    // snapshot taken before the worker gets a chance to retire the ticket.
    let router = lab.authority(ports, true);
    wait_repair_failures(&router, 1).await;
    debt(&lab, &[SIZE as u64]).await;
    ticket.absent(direct.clone(), Some(&original_pin)).await;

    let client = connect(&router).await;
    let refused = Artifact::new(5, SIZE);
    let denial = refused
        .write(client.clone(), None)
        .await
        .expect_err("quota failure acknowledged");
    assert_eq!(denial.code(), Code::ResourceExhausted, "{denial}");
    assert_eq!(denial.message(), "cache full");
    refused.refused_status(client.clone()).await;
    refused.absent(direct, Some(&original_pin)).await;
    for survivor in [&first, &second] {
        let channel = connect(survivor).await;
        let authenticated = pin(channel.clone()).await;
        refused.read_tail(channel, Some(&authenticated)).await;
    }

    // Both healthy owners have the unsuccessful write. Omitting the full
    // owner later must not let those copies stand in for a durable ticket.
    stop(third);
    refused.refused_status(client.clone()).await;
    refused.absent(client.clone(), None).await;
    assert_eq!(
        ticket.query(client, None).await.unwrap(),
        (true, SIZE as i64)
    );
    debt(&lab, &[SIZE as u64]).await;
    repair_failures(&router).await;
    stop(router);
    durable_debt(&lab, Some(&ticket));
    lab.empty_scratch();
    [first, second].into_iter().for_each(stop);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_wrong_pin_and_one_copy_cannot_acknowledge() {
    timeout(FIXTURE, pin_and_loss())
        .await
        .expect("large pin and quorum fixture deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_owner_quota_is_fatal_and_cannot_retire_existing_debt() {
    timeout(FIXTURE, quota_and_debt())
        .await
        .expect("large quota fixture deadline");
}

async fn growth_fence() {
    let lab = Lab::new();
    let sources = lab.sources(QUOTA);
    let targets = ["candidate-0", "candidate-1", "candidate-2"]
        .map(|name| owner(&lab.root, &lab.root.store(name).unwrap(), 0, QUOTA, false));
    let ports = sources.each_ref().map(|o| o.ready.address.port());
    let [a, b, c] = targets.each_ref().map(|o| o.ready.address.port());
    let router = lab.authority(ports, false);
    let connected = connect(&router).await;
    let old = Artifact::new(7, 137);
    assert_eq!(old.write(connected.clone(), None).await.unwrap(), 137);
    debt(&lab, &[]).await;
    let [left, right, third] = sources;
    stop(third);
    let sources = [left, right];
    let after = Artifact::new(8, 139);
    assert_eq!(after.write(connected.clone(), None).await.unwrap(), 139);
    debt(&lab, &[139]).await;
    let before = lab.manifests();

    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .arg("grow-live")
        .arg(&lab.path)
        .args(["1", "1", &format!("{a},{b},{c}")]);
    let (exit, stdout) = cli(&lab.root, command);
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(stdout.is_empty(), "refused growth emitted a result");
    let reason = exit.stderr.to_ascii_lowercase();
    assert!(
        reason.contains("live growth refused:") && reason.contains("repair backlog is not empty"),
        "expected the outstanding repair refusal: {exit:?}"
    );
    assert_eq!(lab.manifests(), before);
    assert!(!lab.path.join("members.serving.pending").exists());
    old.read_tail(connected.clone(), None).await;
    // A retry must still use the two surviving owners on the original map.
    assert_eq!(after.write(connected, None).await.unwrap(), 139);

    for source in &sources {
        let direct = connect(source).await;
        let authenticated = pin(direct.clone()).await;
        after.read_tail(direct, Some(&authenticated)).await;
    }
    for target in &targets {
        let direct = connect(target).await;
        let authenticated = pin(direct.clone()).await;
        old.absent(direct.clone(), Some(&authenticated)).await;
        after.absent(direct, Some(&authenticated)).await;
    }
    debt(&lab, &[139]).await;
    stop(router);
    assert_eq!(lab.manifests(), before);
    assert!(!lab.path.join("members.serving.pending").exists());
    durable_debt(&lab, Some(&after));
    lab.empty_scratch();

    // Check both sides of the durable route boundary after the writer exits.
    let db = Database::open(lab.path.join("index.v1.redb")).unwrap();
    let tx = db.begin_read().unwrap();
    type Key = [u8; 32];
    type Placement = (u64, &'static Key, &'static Key);
    type Pending = (u64, &'static Key, u64, &'static Key, &'static Key);
    const RECEIPT: TableDefinition<u8, Placement> = TableDefinition::new("placement.receipt.v1");
    const PENDING: TableDefinition<u8, Pending> = TableDefinition::new("placement.pending.v1");
    let committed = tx.open_table(RECEIPT).unwrap();
    assert_eq!(committed.len().unwrap(), 1);
    let entry = committed.get(0).unwrap().unwrap();
    let (generation, fingerprint, seal) = entry.value();
    let expected: Key = Sha256::digest(&before[1]).into();
    let expected_seal: Key = Sha256::new()
        .chain_update(b"forge-placement-receipt-v1\0")
        .chain_update(1u64.to_le_bytes())
        .chain_update(expected)
        .finalize()
        .into();
    assert_eq!(
        (generation, fingerprint, seal),
        (1, &expected, &expected_seal)
    );
    match tx.open_table(PENDING) {
        Ok(table) => assert_eq!(table.len().unwrap(), 0),
        Err(TableError::TableDoesNotExist(_)) => {}
        Err(error) => panic!("read pending placement state: {error}"),
    }
    sources.into_iter().chain(targets).for_each(stop);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_debt_refuses_growth_before_durable_mutation() {
    timeout(FIXTURE, growth_fence())
        .await
        .expect("large live-growth refusal deadline");
}

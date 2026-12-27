//! Real-voter proof that striped receipt charges and repair tickets are separate.
//! Run with trusted absolute FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL paths.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "quorum_pool/child.rs"]
mod child;
#[allow(dead_code)]
#[path = "../examples/quorum-audit/format.rs"]
mod format;
#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;
#[allow(dead_code)]
#[path = "quorum_large_loss/voters.rs"]
mod voters;
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeMap, os::unix::process::ExitStatusExt as _, path::Path, process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::{sleep, timeout};
use tonic::Code;
use voters::Voters;
use wire_client::{Blob, Client};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const START: Duration = Duration::from_secs(15);
const RPC: Duration = Duration::from_secs(8);
const CAPTURE: usize = 16 << 10;
const MAX_CONFIG: usize = 4096;
const ROW_LIMIT: usize = 24;
const CONFIG: &[u8] = b"/forge/v1/config";
const USAGE: &[u8] = b"/forge/v1/usage";
const DEBT: &[u8] = b"/forge/v1/debt";
const RECEIPT: &[u8] = b"/forge/v1/b/";
const TICKET: &[u8] = b"/forge/v1/d/";

fn triple(ports: [u16; 3]) -> String {
    ports.map(|port| port.to_string()).join(",")
}

fn command(verb: &str, config: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", "2")
        .arg(verb)
        .arg(config);
    command
}

fn run(command: &mut Command) -> Result<Vec<u8>> {
    let result = process::output(command, START, CAPTURE)?;
    assert!(
        result.status.success() && result.stderr.is_empty(),
        "{result:?}"
    );
    Ok(result.stdout)
}

fn owner(root: &TestRoot, dir: &Path, port: u16) -> Result<Service> {
    let mut command = root.owner(dir, port);
    command.env("TOKIO_WORKER_THREADS", "2").env(
        "FORGE_REQUIRE_EXISTING_STORE",
        if port == 0 { "0" } else { "1" },
    );
    Ok(root.start(command, START)?)
}

fn router(root: &TestRoot, config: &Path) -> Result<Service> {
    let mut command = command("quorum-router", config);
    command.arg("0");
    Ok(root.start(command, START)?)
}

fn stop(mut service: Service) -> Result<()> {
    let exit = service.terminate(START)?;
    assert!(exit.status.success(), "{exit:?}");
    Ok(())
}

fn slot_blob(lane: u8, label: &str) -> Blob {
    for nonce in 0..128 {
        let data = format!("{label} fixture {nonce}\n");
        if Sha256::digest(data.as_bytes())[0] & 7 == lane {
            return Blob::new(data.as_bytes());
        }
    }
    panic!("no fixture digest for lane {lane}");
}

fn slot(lane: usize) -> Vec<u8> {
    format!("/forge/v1/slots/{lane}").into_bytes()
}

fn key(prefix: &[u8], blob: &Blob) -> Vec<u8> {
    [
        prefix,
        &Sha256::digest(&blob.data)[..],
        &(blob.data.len() as u64).to_be_bytes(),
    ]
    .concat()
}

#[derive(Debug, PartialEq, Eq)]
struct Row {
    created: i64,
    modified: i64,
    version: i64,
    bytes: Vec<u8>,
}

type Rows = BTreeMap<Vec<u8>, Row>;

fn snapshot(voters: &Voters) -> Result<Rows> {
    // The existing large-profile snapshot helper limits its page to 12
    // rows. Fetch one bounded linearizable page including all eight stripes.
    let ports = voters.ports();
    let first = ports.split(',').next().unwrap().parse::<u16>()?;
    let mut ctl = Command::new(std::env::var_os("FORGE_TEST_ETCDCTL").unwrap());
    ctl.env_clear().args([
        &format!("--endpoints=http://127.0.0.1:{first}"),
        "--dial-timeout=500ms",
        "--command-timeout=1500ms",
        "--write-out=json",
        "get",
        "/forge/v1/",
        "--prefix",
        "--consistency=l",
        &format!("--limit={ROW_LIMIT}"),
    ]);
    let page: Value = serde_json::from_slice(&run(&mut ctl)?)?;
    let revision = page["header"]["revision"].as_i64().unwrap();
    let entries = page["kvs"].as_array().unwrap();
    assert!(page["more"].is_null() || page["more"] == false);
    assert!(entries.len() < ROW_LIMIT);
    assert_eq!(page["count"], entries.len());

    let mut rows = Rows::new();
    for entry in entries {
        let row = Row {
            created: entry["create_revision"].as_i64().unwrap(),
            modified: entry["mod_revision"].as_i64().unwrap(),
            version: entry["version"].as_i64().unwrap(),
            bytes: format::base64(entry["value"].as_str().unwrap(), MAX_CONFIG)?,
        };
        assert!(row.created > 0 && row.created <= row.modified && row.modified <= revision);
        assert!(row.version > 0);
        let key = format::base64(entry["key"].as_str().unwrap(), 64)?;
        assert!(rows.insert(key, row).is_none(), "duplicate catalog key");
    }
    Ok(rows)
}

fn debt(rows: &Rows) -> Result<u64> {
    Ok(u64::from_be_bytes(
        format::payload(DEBT, &rows[DEBT].bytes)?.try_into()?,
    ))
}

fn charges(rows: &Rows, expected: [u64; 8]) -> Result<[u64; 8]> {
    assert_eq!(format::payload(USAGE, &rows[USAGE].bytes)?, &[0; 16]);
    let mut limits = [0; 8];
    for (lane, used) in expected.into_iter().enumerate() {
        let key = slot(lane);
        let payload = format::payload(&key, &rows[&key].bytes)?;
        let ([used_bytes, limit_bytes], []) = payload.as_chunks::<8>() else {
            panic!("invalid stripe payload for lane {lane}");
        };
        assert_eq!(u64::from_be_bytes(*used_bytes), used, "lane {lane}");
        let limit = u64::from_be_bytes(*limit_bytes);
        assert!(limit > 0 && used <= limit);
        limits[lane] = limit;
    }
    Ok(limits)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn striped_degraded_batch_renews_tickets_without_charging_receipts_twice() -> Result<()> {
    timeout(Duration::from_secs(100), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let voters = Voters::start(&root).await?;
    let [left_dir, middle_dir, lost_dir] = ["left", "middle", "lost"].map(|name| root.store(name));
    let lost_dir = lost_dir?;
    let left = owner(&root, &left_dir?, 0)?;
    let middle = owner(&root, &middle_dir?, 0)?;
    let lost = owner(&root, &lost_dir, 0)?;
    let ports = [&left, &middle, &lost].map(|node| node.ready.address.port());
    let config = root.path().join("striped.conf");
    assert!(
        run(command("quorum-init-striped", &config).args([voters.ports(), triple(ports)]))?
            .is_empty()
    );
    let fresh = snapshot(&voters)?;
    assert_eq!(fresh.len(), 11);
    assert_eq!(fresh[CONFIG].bytes, std::fs::read(&config)?);
    let fingerprint = Sha256::digest(&fresh[CONFIG].bytes);
    let limits = charges(&fresh, [0; 8])?;
    assert_eq!(debt(&fresh)?, 0);

    stop(lost)?;
    let live = router(&root, &config)?;
    let routed = Client::new(&live);
    let [a, b, c] = [
        slot_blob(2, "first"),
        slot_blob(2, "second"),
        slot_blob(5, "third"),
    ];
    let blobs = [&a, &b, &c];
    let expected = [0, 0, 2, 0, 0, 1, 0, 0];

    routed.put(&blobs).await;
    let published = snapshot(&voters)?;
    assert_eq!(published.len(), fresh.len() + 2 * blobs.len());
    assert_eq!(published[CONFIG], fresh[CONFIG]);
    assert_eq!(charges(&published, expected)?, limits);
    assert_eq!(debt(&published)?, 3);
    let batch_revision = published[DEBT].modified;
    assert!(batch_revision > fresh[DEBT].modified);
    for (lane, used) in expected.into_iter().enumerate() {
        let key = slot(lane);
        if used > 0 {
            assert_eq!(published[&key].modified, batch_revision);
        } else {
            assert_eq!(published[&key], fresh[&key], "untouched lane {lane}");
        }
    }
    for blob in blobs {
        for prefix in [RECEIPT, TICKET] {
            let key = key(prefix, blob);
            let row = &published[&key];
            assert_eq!(
                (row.created, row.modified, row.version),
                (batch_revision, batch_revision, 1)
            );
            assert_eq!(format::payload(&key, &row.bytes)?, &fingerprint[..]);
        }
    }

    // Replay two of the three receipts while the same owner is absent.
    // The repeated position renews only once, the untouched ticket
    // keeps its revision, and neither lane acquires another charge.
    routed.put(&[&c, &a, &c]).await;
    let renewed = snapshot(&voters)?;
    assert_eq!(renewed.len(), published.len());
    assert_eq!(renewed[CONFIG], fresh[CONFIG]);
    assert_eq!(charges(&renewed, expected)?, limits);
    assert_eq!(debt(&renewed)?, 3);
    let renewed_revision = renewed[&key(TICKET, &a)].modified;
    assert!(renewed_revision > batch_revision);
    for (i, blob) in blobs.into_iter().enumerate() {
        let receipt = key(RECEIPT, blob);
        let ticket = key(TICKET, blob);
        assert_eq!(renewed[&receipt], published[&receipt]);
        if i == 1 {
            assert_eq!(renewed[&ticket], published[&ticket]);
        } else {
            let row = &renewed[&ticket];
            assert_eq!(
                (row.created, row.modified, row.version),
                (batch_revision, renewed_revision, 2)
            );
            assert_eq!(row.bytes, published[&ticket].bytes);
        }
    }

    drop(routed);
    let mut live = live;
    assert_eq!(live.crash(START)?.status.signal(), Some(9));
    assert_eq!(snapshot(&voters)?, renewed);
    let repaired = owner(&root, &lost_dir, ports[2])?;
    assert_eq!(repaired.ready.address.port(), ports[2]);
    Client::new(&repaired)
        .read(&blobs, &[Code::NotFound; 3])
        .await;
    let live = router(&root, &config)?;
    let drained = timeout(Duration::from_secs(35), async {
        loop {
            let cut = snapshot(&voters)?;
            if debt(&cut)? == 0 {
                break Ok::<_, Box<dyn std::error::Error>>(cut);
            }
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await??;
    assert_eq!(drained.len(), fresh.len() + blobs.len());
    assert_eq!(drained[CONFIG], fresh[CONFIG]);
    assert_eq!(charges(&drained, expected)?, limits);
    for blob in blobs {
        let receipt = key(RECEIPT, blob);
        assert_eq!(drained[&receipt], published[&receipt]);
        assert!(!drained.contains_key(&key(TICKET, blob)));
    }
    for node in [&left, &middle, &repaired, &live] {
        Client::new(node).read(&blobs, &[Code::Ok; 3]).await;
    }

    stop(live)?;
    stop(repaired)?;
    let reopened = owner(&root, &lost_dir, ports[2])?;
    Client::new(&reopened).read(&blobs, &[Code::Ok; 3]).await;
    assert_eq!(snapshot(&voters)?, drained);
    let report: Value = serde_json::from_slice(&run(&mut command("quorum-status", &config))?)?;
    assert_eq!(report["objects"], 3);
    assert_eq!(report["repairs"], 0);
    for node in [left, middle, reopened] {
        stop(node)?;
    }
    voters.stop().await;
    Ok(())
}

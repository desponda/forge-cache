//! Verify degraded ActionCache publication against three real, local voters.
use super::{ActionResult, Digest, Result, START, TestRoot, api, catalog, fs, get, process, put};
use crate::{child, support::Service, triple, wire};
use protocol::{Blob, client, connect, owner_pin, read, status, write};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeMap, io::ErrorKind, os::unix::process::ExitStatusExt as _, path::Path,
    process::Command, time::Duration,
};
use tokio::{
    net::TcpStream,
    time::{sleep, timeout},
};
use tonic::Code;
use voters::Voters;

#[allow(dead_code)]
#[path = "../../examples/quorum-audit/format.rs"]
mod format;
#[path = "../large_two_ack/protocol.rs"]
mod protocol;
#[path = "../quorum_large_loss/voters.rs"]
mod voters;

#[path = "compact_repair.rs"]
mod compact_repair;
#[path = "compact_repair_capacity.rs"]
mod compact_repair_capacity;
#[path = "compact_repair_refusal.rs"]
mod compact_repair_refusal;
#[path = "../quorum_large_loss/cut.rs"]
#[allow(dead_code)]
mod cut;
#[path = "degraded_pool.rs"]
mod degraded_pool;

const MAX_CONFIG: usize = 4096;
const CAPTURE: usize = 16 << 10;
const LOST: usize = 2;
const SECOND: usize = 1;
const ACTIVE_CONFIG: &[u8] = b"/forge/v1/config";
const DEBT_COUNT: &[u8] = b"/forge/v1/debt";

fn owner(root: &TestRoot, dir: &Path, port: u16, reopen: bool) -> Result<Service> {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env("FORGE_MAX_OBJECTS", "32")
        .env("FORGE_MAX_PARTS", "4096");
    if reopen {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    Ok(root.start(command, START)?)
}

fn router(
    root: &TestRoot,
    config: &Path,
    spool: &Path,
    port: u16,
    opt_in: bool,
) -> Result<Service> {
    let mut command = catalog("quorum-router", config);
    command
        .arg(port.to_string())
        .env("FORGE_CLUSTER_SPOOL_DIR", spool);
    if opt_in {
        command.env("FORGE_LARGE_ACTION_ACKS", "2");
    }
    Ok(root.start(command, START)?)
}

async fn crash(owner: &mut Service) -> Result<()> {
    let address = owner.ready.address;
    let exit = owner.crash(START)?;
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    assert_eq!(
        timeout(Duration::from_secs(2), TcpStream::connect(address))
            .await?
            .expect_err("stopped owner still accepts TCP connections")
            .kind(),
        ErrorKind::ConnectionRefused
    );
    Ok(())
}

fn ledger_key(prefix: &[u8], blob: &Blob) -> Vec<u8> {
    [prefix, &blob.key, &(blob.size as u64).to_be_bytes()].concat()
}

fn digest(blob: &Blob) -> Digest {
    Digest {
        hash: format::hex(blob.key),
        size_bytes: blob.size as i64,
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Row {
    created: i64,
    modified: i64,
    version: i64,
    bytes: Vec<u8>,
}

type Rows = BTreeMap<Vec<u8>, Row>;

fn rows(voters: &Voters) -> Result<Rows> {
    let reply: Value = serde_json::from_slice(&voters.snapshot()?)?;
    let revision = reply["header"]["revision"].as_i64().expect("cut revision");
    let entries = reply["kvs"].as_array().expect("catalog rows");
    assert!(reply["more"].is_null() || reply["more"] == false);
    assert!(!entries.is_empty() && entries.len() < 12);
    assert_eq!(reply["count"], entries.len());
    let mut rows = Rows::new();
    for entry in entries {
        let key = format::base64(entry["key"].as_str().expect("row key"), 64)?;
        let row = Row {
            created: entry["create_revision"]
                .as_i64()
                .expect("creation revision"),
            modified: entry["mod_revision"]
                .as_i64()
                .expect("modification revision"),
            version: entry["version"].as_i64().expect("row version"),
            bytes: format::base64(entry["value"].as_str().expect("row value"), MAX_CONFIG)?,
        };
        assert!(row.version > 0 && row.created > 0);
        assert!(row.created <= row.modified && row.modified <= revision);
        assert!(rows.insert(key, row).is_none(), "duplicate row");
    }
    Ok(rows)
}

fn assert_counts(config: &Path, ports: [u16; 3], actions: u64, repairs: u64) -> Result<()> {
    let output = process::output(&mut catalog("quorum-status", config), START, CAPTURE)?;
    assert!(output.status.success(), "{output:?}");
    let report: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(report["state"], "active", "{report}");
    assert_eq!(report["generation"], 1, "{report}");
    assert_eq!(report["groups"], json!([ports]), "{report}");
    assert_eq!(report["acks"], 2, "{report}");
    assert_eq!(report["objects"], 1, "{report}");
    assert_eq!(report["actions"], actions, "{report}");
    assert_eq!(report["repairs"], repairs, "{report}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux and 768 MiB of disposable TMPDIR space"]
async fn shared_large_opt_in_publishes_with_one_disconnected_owner_and_repairs() -> Result<()> {
    timeout(Duration::from_secs(220), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let space = rustix::fs::statvfs(root.path())?;
    assert!(space.f_bavail.saturating_mul(space.f_frsize) >= 768 << 20);
    let voters = Voters::start(&root).await?;
    let dirs = [
        root.store("owner-0")?,
        root.store("owner-1")?,
        root.store("owner-2")?,
    ];
    let mut owners = [
        owner(&root, &dirs[0], 0, false)?,
        owner(&root, &dirs[1], 0, false)?,
        owner(&root, &dirs[2], 0, false)?,
    ];
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let pins = [
        owner_pin(connect(owners[0].ready.address).await, None).await,
        owner_pin(connect(owners[1].ready.address).await, None).await,
        owner_pin(connect(owners[2].ready.address).await, None).await,
    ];
    assert!(pins[0] != pins[1] && pins[0] != pins[2] && pins[1] != pins[2]);

    let config = root.path().join("large-action.conf");
    let init = process::output(
        catalog("quorum-init-large", &config).args([voters.ports(), triple(ports)]),
        START,
        CAPTURE,
    )?;
    assert!(init.status.success() && init.stdout.is_empty(), "{init:?}");
    let bootstrap = fs::read(&config)?;
    let fingerprint = Sha256::digest(&bootstrap);
    let initial = rows(&voters)?;
    assert_eq!(initial[ACTIVE_CONFIG].bytes, bootstrap);
    let spool_a = root.store("strict-spool")?.canonicalize()?;
    let spool_b = root.store("opt-in-spool")?.canonicalize()?;

    let mut strict = router(&root, &config, &spool_a, 0, false)?;
    let strict_address = strict.ready.address;
    let a = connect(strict_address).await;

    let blob = Blob::new(1, (16 << 20) + 37);
    let action = Blob::new(2, 39);
    let key = digest(&action);
    let receipt_key = ledger_key(b"/forge/v1/b/", &blob);
    let ticket_key = ledger_key(b"/forge/v1/d/", &blob);
    let action_key = ledger_key(b"/forge/v1/a/", &action);
    let result = ActionResult {
        output_files: vec![api::OutputFile {
            path: "artifact.bin".into(),
            digest: Some(digest(&blob)),
            ..Default::default()
        }],
        ..Default::default()
    };

    crash(&mut owners[LOST]).await?;
    write(&mut client(a.clone()), &blob).await;
    status(&mut client(a.clone()), None, &blob, true).await;
    assert_counts(&config, ports, 0, 1)?;
    let admitted = rows(&voters)?;
    let receipt = &admitted[&receipt_key];
    let ticket = &admitted[&ticket_key];
    assert_eq!(admitted[ACTIVE_CONFIG], initial[ACTIVE_CONFIG]);
    assert_eq!(admitted.len(), initial.len() + 2);
    assert_eq!(receipt.version, 1);
    assert_eq!(receipt.created, receipt.modified);
    assert_eq!(ticket.version, 1);
    assert_eq!(
        (ticket.created, ticket.modified),
        (receipt.created, receipt.modified)
    );
    for (key, row) in [(&receipt_key, receipt), (&ticket_key, ticket)] {
        assert_eq!(format::payload(key, &row.bytes)?, &fingerprint[..]);
    }
    assert_eq!(
        format::payload(DEBT_COUNT, &admitted[DEBT_COUNT].bytes)?,
        1u64.to_be_bytes()
    );

    let refused = put(&a, &key, &result)
        .await
        .expect_err("strict update must fail");
    assert!(
        matches!(refused.code(), Code::Unavailable | Code::FailedPrecondition),
        "unexpected strict update refusal: {refused:?}"
    );
    assert_eq!(get(&a, &key).await.unwrap_err().code(), Code::NotFound);
    assert_eq!(
        rows(&voters)?,
        admitted,
        "strict update changed catalog rows"
    );

    // A separate opt-in router has not cooled the absent owner via the write.
    let mut opt_in = router(&root, &config, &spool_b, 0, true)?;
    let b = connect(opt_in.ready.address).await;
    assert_eq!(put(&b, &key, &result).await?, result);
    let published = rows(&voters)?;
    let renewed = &published[&ticket_key];
    let action_row = &published[&action_key];
    assert_eq!(published[ACTIVE_CONFIG], initial[ACTIVE_CONFIG]);
    assert_eq!(published[&receipt_key], *receipt);
    assert_eq!(published[DEBT_COUNT].bytes, admitted[DEBT_COUNT].bytes);
    assert_eq!(published.len(), admitted.len() + 1);
    assert_eq!(renewed.created, ticket.created);
    assert_eq!(renewed.version, ticket.version + 1);
    assert_eq!(renewed.bytes, ticket.bytes);
    assert!(ticket.modified < renewed.modified && renewed.modified <= action_row.created);
    assert_eq!(action_row.version, 1);
    assert_counts(&config, ports, 1, 1)?;

    assert_eq!(get(&a, &key).await?, result);
    read(&mut client(a.clone()), None, &blob).await;
    for slot in [0, SECOND] {
        read(
            &mut client(connect(owners[slot].ready.address).await),
            Some(&pins[slot]),
            &blob,
        )
        .await;
    }

    crash(&mut owners[SECOND]).await?;
    let changed = ActionResult {
        exit_code: 7,
        ..result.clone()
    };
    let refused = put(&b, &key, &changed)
        .await
        .expect_err("two disconnected pins must not authorize an update");
    assert!(
        matches!(refused.code(), Code::Unavailable | Code::FailedPrecondition),
        "unexpected two-owner refusal: {refused:?}"
    );
    assert_eq!(
        rows(&voters)?,
        published,
        "dual-loss update changed catalog rows"
    );

    owners[SECOND] = owner(&root, &dirs[SECOND], ports[SECOND], true)?;
    owner_pin(
        connect(owners[SECOND].ready.address).await,
        Some(&pins[SECOND]),
    )
    .await;
    owners[LOST] = owner(&root, &dirs[LOST], ports[LOST], true)?;
    let rejoined = connect(owners[LOST].ready.address).await;
    owner_pin(rejoined.clone(), Some(&pins[LOST])).await;

    let repaired = timeout(Duration::from_secs(50), async {
        loop {
            let cut = rows(&voters)?;
            if !cut.contains_key(&ticket_key) {
                return Ok::<_, Box<dyn std::error::Error>>(cut);
            }
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("large action repair deadline")?;
    read(&mut client(rejoined), Some(&pins[LOST]), &blob).await;
    assert_eq!(repaired[&action_key], *action_row);
    assert_eq!(repaired[&receipt_key], *receipt);
    assert_eq!(repaired[ACTIVE_CONFIG], initial[ACTIVE_CONFIG]);
    assert_eq!(repaired.len(), published.len() - 1);
    assert_eq!(repaired[DEBT_COUNT].bytes, initial[DEBT_COUNT].bytes);
    assert_counts(&config, ports, 1, 0)?;

    // The opted-in ingress is gone. The fresh default ingress reads the same
    // persisted action and exact file using the original bootstrap and socket.
    drop((a, b));
    assert!(opt_in.terminate(START)?.status.success());
    assert!(strict.terminate(START)?.status.success());
    strict = router(&root, &config, &spool_a, strict_address.port(), false)?;
    assert_eq!(strict.ready.address, strict_address);
    let reopened = connect(strict_address).await;
    assert_eq!(get(&reopened, &key).await?, result);
    read(&mut client(reopened), None, &blob).await;
    assert_eq!(rows(&voters)?, repaired);
    assert_eq!(fs::read(config)?, bootstrap);
    assert!(strict.terminate(START)?.status.success());
    for mut owner in owners {
        assert!(owner.terminate(START)?.status.success());
    }
    voters.stop().await;
    Ok(())
}

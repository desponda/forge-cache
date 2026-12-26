//! Real receipt-limit drill. Use a disposable Linux TMPDIR with 500 MiB
//! available, local etcd/etcdctl, and FORGE_TEST_TURNOVER_CAPACITY=1.
use super::{CAPTURE, Result, START, TestRoot, api, catalog::Catalog, process, rpc, service};
use crate::support::Service;
use rpc::{Blob, Client};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs,
    os::unix::fs::MetadataExt,
    path::Path,
    process::Command,
    time::{Duration, Instant},
};
use tonic::Code;

const LIMIT: u32 = 65_536;
const WAVE: u32 = 1024;
const DISK_BUDGET: u64 = 500 << 20;
const CANDIDATES: usize = 16;
const PREFIX: usize = CANDIDATES + 2;

fn operator(verb: &str) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2");
    command
}

fn run(command: &mut Command) -> Vec<u8> {
    let output = process::output(command, START, CAPTURE).expect("bounded operator command");
    assert!(output.status.success(), "{command:?}: {output:?}");
    output.stdout
}

fn state(config: &Path, receipts: u32, actions: u32) -> i64 {
    let report: Value =
        serde_json::from_slice(&run(operator("quorum-status").arg(config))).unwrap();
    assert_eq!(report["state"], "active", "{report}");
    assert_eq!(report["generation"], 1, "{report}");
    assert_eq!(report["acks"], 2, "{report}");
    assert_eq!(report["objects"], receipts, "{report}");
    assert_eq!(report["actions"], actions, "{report}");
    assert_eq!(report["repairs"], 0, "{report}");
    report["revision"].as_i64().filter(|&n| n > 0).unwrap()
}

fn turnover(config: &Path, verb: &str, revision: i64) -> Command {
    let mut command = operator("quorum-turnover");
    command
        .arg(verb)
        .arg(config)
        .arg("1")
        .arg(revision.to_string());
    command
}

fn router(root: &TestRoot, config: &Path) -> Result<Service> {
    let mut command = operator("quorum-router");
    command.arg(config).arg("0");
    Ok(root.start(command, START)?)
}

fn reopen_owners(root: &TestRoot, catalog: &mut Catalog) -> Result<()> {
    for (slot, owner) in catalog.owners.iter_mut().enumerate() {
        let port = owner.ready.address.port();
        assert!(owner.terminate(START)?.status.success());
        let dir = root.path().join(format!("owner-{slot}"));
        let mut command = root.owner(&dir, port);
        command
            .env("FORGE_REQUIRE_EXISTING_STORE", "1")
            .env("FORGE_MAX_OBJECTS", "65552")
            .env("FORGE_MAX_PARTS", "65552");
        *owner = root.start(command, START)?;
    }
    Ok(())
}

fn scratch(root: &Path) -> Result<()> {
    fn count(path: &Path, depth: usize, entries: &mut usize, bytes: &mut u64) -> Result<()> {
        *entries += 1;
        assert!(*entries <= 256 && depth <= 8, "unexpected scratch layout");
        let metadata = fs::symlink_metadata(path)?;
        assert!(
            !metadata.file_type().is_symlink(),
            "unexpected scratch symlink"
        );
        *bytes += metadata.blocks().saturating_mul(512);
        assert!(
            *bytes <= DISK_BUDGET,
            "scratch exceeded {DISK_BUDGET} allocated bytes"
        );
        if metadata.is_dir() {
            for entry in fs::read_dir(path)? {
                count(&entry?.path(), depth + 1, entries, bytes)?;
            }
        }
        Ok(())
    }

    let mut entries = 0;
    let mut bytes = 0;
    count(root, 0, &mut entries, &mut bytes)
}

fn blob(index: u32) -> Blob {
    Blob::new(index.to_be_bytes().to_vec())
}

fn lowest_digests() -> [u32; PREFIX] {
    let mut lowest = BTreeSet::new();
    for index in 0..LIMIT {
        let digest: [u8; 32] = Sha256::digest(index.to_be_bytes()).into();
        lowest.insert((digest, index));
        if lowest.len() > PREFIX {
            let _ = lowest.pop_last();
        }
    }
    lowest
        .into_iter()
        .map(|(_, index)| index)
        .collect::<Vec<_>>()
        .try_into()
        .unwrap()
}

fn selection(config: &Path, enabled: i64, ports: [u16; 3], lowest: [u32; PREFIX]) -> Result<Value> {
    let inventory: Value = serde_json::from_slice(&run(operator("quorum-inventory")
        .arg(config)
        .args(["receipts", "18", "-"])))?;
    assert_eq!(inventory["remaining"], LIMIT - PREFIX as u32);
    let cut = inventory["revision"].as_i64().unwrap();
    assert!(cut >= enabled);
    assert_eq!(inventory["placement_revision"], enabled);
    let rows = inventory["entries"].as_array().unwrap();
    assert_eq!(rows.len(), PREFIX);

    let started = Instant::now();
    let output = run(operator("quorum-turnover")
        .arg("candidates")
        .arg(config)
        .arg("16"));
    eprintln!(
        "receipt selector at {LIMIT} receipts took {:?}",
        started.elapsed()
    );
    let report: Value = serde_json::from_slice(&output)?;
    let mut expected = Vec::with_capacity(CANDIDATES);
    for (offset, (row, index)) in rows.iter().zip(lowest).enumerate() {
        let blob = blob(index);
        assert_eq!(row["sha256"], blob.digest.hash);
        assert_eq!(row["size"], blob.digest.size_bytes.to_string());
        let created = row["mod_revision"].as_str().unwrap();
        let revision = created.parse::<i64>()?;
        assert!((1..enabled).contains(&revision));
        if offset >= 2 {
            expected.push(json!({
                "sha256": blob.digest.hash,
                "size": blob.digest.size_bytes.to_string(),
                "created_revision": created,
                "group": 0,
                "ports": ports,
            }));
        }
    }
    assert_eq!(
        report,
        json!({
            "schema": "forge-quorum-turnover-candidates-v1",
            "revision": cut,
            "placement_revision": enabled,
            "generation": 1,
            "entries": expected,
        })
    );
    Ok(report)
}

async fn full(client: &Client, fresh: &Blob, duplicate: &Blob) -> Result<()> {
    let error = client
        .batch(&[duplicate, fresh])
        .await
        .expect_err("a fresh receipt exceeded the shared catalog limit");
    assert_eq!(error.code(), Code::ResourceExhausted);
    assert_eq!(error.message(), "catalog blob quota");
    client.verify(&[duplicate], &[fresh]).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires FORGE_TEST_TURNOVER_CAPACITY=1, real local voters and 500 MiB scratch"]
async fn receipt_turnover_releases_capacity_to_second_router() -> Result<()> {
    assert!(
        std::env::var_os("FORGE_TEST_TURNOVER_CAPACITY").is_some_and(|value| value == "1"),
        "set FORGE_TEST_TURNOVER_CAPACITY=1 to run the full receipt quota drill"
    );
    tokio::time::timeout(Duration::from_secs(235), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = Catalog::start_for_pressure(&root).await;
    reopen_owners(&root, &mut catalog)?;
    let config = catalog.config.clone();
    let mut first = router(&root, &config)?;
    let mut second = router(&root, &config)?;
    let a = Client::connect(&first).await?;
    let b = Client::connect(&second).await?;

    let lowest = lowest_digests();
    // Place both protected outputs before all eligible candidates in digest
    // order. Seed two later orphans that must remain reachable after retire.
    let seeded = [lowest[0], lowest[1], lowest[4], lowest[5]];
    let canaries = [blob(seeded[0]), blob(seeded[1])];
    let keep_orphans = [blob(seeded[2]), blob(seeded[3])];
    let refill = [blob(LIMIT), blob(LIMIT + 1)];
    let overflow = blob(LIMIT + 2);
    let action = rpc::digest(b"receipt capacity fixture action");
    let result = api::ActionResult {
        stdout_digest: Some(canaries[0].digest.clone()),
        stderr_digest: Some(canaries[1].digest.clone()),
        ..Default::default()
    };
    let seed = canaries.each_ref();
    let keep = keep_orphans.each_ref();
    let fresh = refill.each_ref();
    a.put(&[seed[0], seed[1], keep[0], keep[1]]).await?;
    assert_eq!(a.update(&action, &result).await?, result);
    let initial = state(&config, 4, 1);
    // Each index supplies a distinct four-byte payload.
    // Retain only one wave of payloads and RPC results at a time.
    for start in (0..LIMIT).step_by(WAVE as usize) {
        scratch(root.path())?;
        let wave: Vec<_> = (start..(start + WAVE).min(LIMIT))
            .filter(|index| !seeded.contains(index))
            .map(blob)
            .collect();
        a.put(&wave.iter().collect::<Vec<_>>()).await?;
    }
    scratch(root.path())?;
    assert_eq!(state(&config, LIMIT, 1), initial);
    b.put(&seed).await?;
    full(&b, fresh[0], seed[0]).await?;
    for owner in &catalog.owners {
        Client::connect(owner).await?.verify(&seed, &fresh).await?;
    }

    run(&mut turnover(&config, "enable", initial));
    let enabled = state(&config, LIMIT, 1);
    let ports = std::array::from_fn(|i| catalog.owners[i].ready.address.port());
    let report = selection(&config, enabled, ports, lowest)?;
    let selected = &report["entries"].as_array().unwrap()[..2];
    let retired_blobs = [blob(lowest[2]), blob(lowest[3])];
    let old = retired_blobs.each_ref();
    a.verify(&[old[0], old[1], keep[0], keep[1]], &[]).await?;
    let mut mark = turnover(&config, "mark", enabled);
    for row in selected {
        mark.arg(row["sha256"].as_str().unwrap())
            .arg(row["size"].as_str().unwrap())
            .arg(row["created_revision"].as_str().unwrap());
    }
    assert_eq!(run(&mut mark), b"marked=2\n");
    let marked = state(&config, LIMIT, 1);
    full(&b, fresh[0], seed[0]).await?;
    assert_eq!(
        run(&mut turnover(&config, "retire", marked)),
        b"retired=2\n"
    );
    let retired = state(&config, LIMIT - 2, 1);
    assert!(retired > marked);

    a.verify(&[seed[0], seed[1], keep[0], keep[1]], &old)
        .await?;
    assert_eq!(a.action(&action).await?, result);
    for owner in &catalog.owners {
        Client::connect(owner).await?.verify(&old, &fresh).await?;
    }
    b.put(&[fresh[0]]).await?;
    assert_eq!(state(&config, LIMIT - 1, 1), retired);
    b.put(&[fresh[1]]).await?;
    assert_eq!(state(&config, LIMIT, 1), retired);
    full(&a, &overflow, seed[1]).await?;
    assert_eq!(b.action(&action).await?, result);
    scratch(root.path())?;

    drop((a, b));
    assert!(first.terminate(START)?.status.success());
    assert!(second.terminate(START)?.status.success());
    reopen_owners(&root, &mut catalog)?;
    let mut reopened = router(&root, &config)?;
    let cold = Client::connect(&reopened).await?;
    assert_eq!(state(&config, LIMIT, 1), retired);
    assert_eq!(cold.action(&action).await?, result);
    cold.verify(
        &[seed[0], seed[1], keep[0], keep[1], fresh[0], fresh[1]],
        &old,
    )
    .await?;
    full(&cold, &overflow, seed[0]).await?;
    for owner in &catalog.owners {
        Client::connect(owner)
            .await?
            .verify(
                &[
                    seed[0], seed[1], keep[0], keep[1], fresh[0], fresh[1], old[0], old[1],
                ],
                &[&overflow],
            )
            .await?;
    }
    scratch(root.path())?;
    assert!(reopened.terminate(START)?.status.success());
    catalog.stop().await;
    Ok(())
}

//! Real receipt-limit drill. Use a disposable Linux TMPDIR with 500 MiB
//! available, local etcd/etcdctl, and FORGE_TEST_TURNOVER_CAPACITY=1.
use super::{CAPTURE, Result, START, TestRoot, api, catalog::Catalog, process, rpc, service};
use crate::support::Service;
use prost::Message;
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
const PROTECTED: usize = 2;
const PREFIX: usize = CANDIDATES + PROTECTED;
const RETIRE_WAVES: usize = 3;
const PER_WAVE: usize = 2;
const REPLACEMENTS: usize = RETIRE_WAVES * PER_WAVE;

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

fn timed(command: &mut Command, phase: &str) -> Vec<u8> {
    let started = Instant::now();
    let output = run(command);
    eprintln!("{phase} took {:?}", started.elapsed());
    output
}

fn status(config: &Path, receipts: u32) -> Value {
    let report: Value =
        serde_json::from_slice(&run(operator("quorum-status").arg(config))).unwrap();
    assert_eq!(report["state"], "active", "{report}");
    assert_eq!(report["generation"], 1, "{report}");
    assert_eq!(report["acks"], 2, "{report}");
    assert_eq!(report["objects"], receipts, "{report}");
    assert_eq!(report["actions"], 1, "{report}");
    assert_eq!(report["repairs"], 0, "{report}");
    report
}

fn revision(report: &Value) -> i64 {
    report["revision"].as_i64().filter(|&n| n > 0).unwrap()
}

fn unmarked(config: &Path, receipts: u32) -> i64 {
    let report = status(config, receipts);
    assert_eq!(report["marked_receipts"], json!([]), "{report}");
    revision(&report)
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

fn selection(
    config: &Path,
    enabled: i64,
    ports: [u16; 3],
    lowest: [u32; PREFIX],
    action_bytes: usize,
) -> Result<Vec<Value>> {
    let inventory: Value = serde_json::from_slice(&run(operator("quorum-inventory")
        .arg(config)
        .args(["receipts", "18", "-"])))?;
    assert_eq!(inventory["remaining"], LIMIT - PREFIX as u32);
    let cut = inventory["revision"].as_i64().unwrap();
    assert!(cut >= enabled);
    assert_eq!(inventory["placement_revision"], enabled);
    let rows = inventory["entries"].as_array().unwrap();
    assert_eq!(rows.len(), PREFIX);

    let output = timed(
        operator("quorum-turnover")
            .arg("candidates")
            .arg(config)
            .arg("16"),
        "candidates at the receipt ceiling",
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
        if offset >= PROTECTED {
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
    let eligible = LIMIT as usize - PROTECTED;
    let logical_bytes = (eligible * size_of::<u32>()).to_string();
    let mut expected_plan = report;
    expected_plan["schema"] = json!("forge-quorum-turnover-plan-v1");
    expected_plan["pressure"] = json!({
        "referenced": PROTECTED,
        "repair_excluded": 0,
        "referenced_and_repair_excluded": 0,
        "eligible_rows": eligible,
        "eligible_distinct_digests": eligible,
        "eligible_logical_bytes": logical_bytes,
        "action_rows": 1,
        "action_bytes": action_bytes.to_string(),
        "by_group": [{
            "group": 0, "ports": ports, "receipts": LIMIT, "referenced": PROTECTED,
            "repair_excluded": 0, "referenced_and_repair_excluded": 0,
            "eligible_rows": eligible, "eligible_logical_bytes": logical_bytes,
        }],
    });
    let plan: Value = serde_json::from_slice(&timed(
        operator("quorum-turnover")
            .arg("plan")
            .arg(config)
            .arg("16"),
        "plan at the receipt ceiling",
    ))?;
    assert_eq!(
        plan, expected_plan,
        "plan must match candidates at the same full cut"
    );
    Ok(expected)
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
    let first_keep = PROTECTED + REPLACEMENTS;
    let seeded = [
        lowest[0],
        lowest[1],
        lowest[first_keep],
        lowest[first_keep + 1],
    ];
    let canaries = [blob(seeded[0]), blob(seeded[1])];
    let keep_orphans = [blob(seeded[2]), blob(seeded[3])];
    let refills: [Blob; REPLACEMENTS] = std::array::from_fn(|index| blob(LIMIT + index as u32));
    let overflow = blob(LIMIT + REPLACEMENTS as u32);
    let action = rpc::digest(b"receipt capacity fixture action");
    let result = api::ActionResult {
        stdout_digest: Some(canaries[0].digest.clone()),
        stderr_digest: Some(canaries[1].digest.clone()),
        ..Default::default()
    };
    let seed = canaries.each_ref();
    let keep = keep_orphans.each_ref();
    let fresh = refills.each_ref();
    a.put(&[seed[0], seed[1], keep[0], keep[1]]).await?;
    assert_eq!(a.update(&action, &result).await?, result);
    let initial = revision(&status(&config, 4));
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
    assert_eq!(revision(&status(&config, LIMIT)), initial);
    b.put(&seed).await?;
    full(&b, fresh[0], seed[0]).await?;
    for owner in &catalog.owners {
        Client::connect(owner).await?.verify(&seed, &fresh).await?;
    }

    assert_eq!(
        timed(&mut turnover(&config, "enable", initial), "enable turnover"),
        b"enabled\n"
    );
    let enabled = unmarked(&config, LIMIT);
    assert!(enabled > initial);
    let ports = std::array::from_fn(|i| catalog.owners[i].ready.address.port());
    let preview = selection(&config, enabled, ports, lowest, result.encoded_len())?;
    let retirees: [Blob; REPLACEMENTS] =
        std::array::from_fn(|index| blob(lowest[PROTECTED + index]));
    let retired_refs = retirees.each_ref();
    let mut epoch = enabled;
    let mut present = vec![seed[0], seed[1], keep[0], keep[1]];
    let mut withdrawn = Vec::with_capacity(REPLACEMENTS);

    // These disjoint cohorts came from the independent original digest order.
    // Each mark still fences the current CONFIG and exact immutable receipts.
    for wave in 0..RETIRE_WAVES {
        let offset = wave * PER_WAVE;
        let end = offset + PER_WAVE;
        let old = &retired_refs[offset..end];
        let next = &fresh[offset..end];
        a.verify(old, next).await?;
        let mut mark = turnover(&config, "mark", epoch);
        let mut expected_mark = Vec::new();
        for row in &preview[offset..end] {
            for field in ["sha256", "size", "created_revision"] {
                mark.arg(row[field].as_str().unwrap());
            }
            expected_mark.push(json!({
                "sha256": row["sha256"], "size": row["size"], "mod_revision": row["created_revision"],
            }));
        }
        assert_eq!(
            timed(&mut mark, &format!("wave {} mark", wave + 1)),
            b"marked=2\n"
        );
        let marked = status(&config, LIMIT);
        assert_eq!(marked["marked_receipts"], json!(expected_mark));
        let marked_epoch = revision(&marked);
        assert!(marked_epoch > epoch);
        full(&b, next[0], seed[0]).await?;
        assert_eq!(status(&config, LIMIT), marked);

        assert_eq!(
            timed(
                &mut turnover(&config, "retire", marked_epoch),
                &format!("wave {} retire", wave + 1)
            ),
            b"retired=2\n"
        );
        epoch = unmarked(&config, LIMIT - PER_WAVE as u32);
        assert!(epoch > marked_epoch);
        withdrawn.extend_from_slice(old);
        a.verify(&present, &withdrawn).await?;
        assert_eq!(a.action(&action).await?, result);
        for owner in &catalog.owners {
            Client::connect(owner).await?.verify(old, next).await?;
        }

        for (index, blob) in next.iter().enumerate() {
            b.put(&[*blob]).await?;
            let count = LIMIT - (PER_WAVE - index - 1) as u32;
            assert_eq!(unmarked(&config, count), epoch);
            b.read(&[*blob], &withdrawn).await?;
        }
        present.extend_from_slice(next);
        a.verify(&present, &withdrawn).await?;
        full(&a, &overflow, seed[1]).await?;
        full(&b, &overflow, next[1]).await?;
        assert_eq!(unmarked(&config, LIMIT), epoch);
        assert_eq!(b.action(&action).await?, result);
        scratch(root.path())?;
    }

    drop((a, b));
    assert!(first.terminate(START)?.status.success());
    assert!(second.terminate(START)?.status.success());
    reopen_owners(&root, &mut catalog)?;
    let mut reopened = router(&root, &config)?;
    let cold = Client::connect(&reopened).await?;
    assert_eq!(unmarked(&config, LIMIT), epoch);
    assert_eq!(cold.action(&action).await?, result);
    cold.verify(&present, &withdrawn).await?;
    full(&cold, &overflow, seed[0]).await?;
    let owner_blobs = present
        .iter()
        .chain(&withdrawn)
        .copied()
        .collect::<Vec<_>>();
    for owner in &catalog.owners {
        Client::connect(owner)
            .await?
            .verify(&owner_blobs, &[&overflow])
            .await?;
    }
    scratch(root.path())?;
    assert!(reopened.terminate(START)?.status.success());
    catalog.stop().await;
    Ok(())
}

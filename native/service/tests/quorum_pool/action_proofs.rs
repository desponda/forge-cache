//! Real two-group ActionCache read proofs, isolated from setup CAS traffic.
use super::{CALL, CAPTURE, Result, START, TestRoot, api, catalog::Catalog, process, rpc, service};
use crate::support::Service;
use rpc::{Blob, Client};
use serde_json::Value;
use std::{path::Path, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use tonic::Code;

const BYTES: usize = 4096;
const WIDTHS: [usize; 2] = [17, 5];

fn corpus() -> [Vec<Blob>; 2] {
    let mut groups = [Vec::new(), Vec::new()];
    for id in 0_u8..128 {
        let blob = Blob::new(vec![id; BYTES]);
        // Initial placement is LE16 digest prefix modulo two groups.
        let nibble = blob
            .digest
            .hash
            .chars()
            .nth(1)
            .unwrap()
            .to_digit(16)
            .unwrap();
        let group = (nibble & 1) as usize;
        if groups[group].len() < WIDTHS[group] {
            groups[group].push(blob);
        }
    }
    assert_eq!(groups.each_ref().map(Vec::len), WIDTHS);
    groups
}

fn start_router(root: &TestRoot, catalog: &Catalog) -> Result<Service> {
    let mut command = service("quorum-router");
    command
        .env("FORGE_MIRROR_ACKS", "2")
        .arg(&catalog.config)
        .arg("0");
    Ok(root.start(command, START)?)
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Proofs {
    batches: u64,
    hits: u64,
    misses: u64,
    bytes: u64,
    streams: u64,
    joined: u64,
    batch_errors: u64,
    item_errors: u64,
}

impl Proofs {
    fn batch(batches: u64, hits: u64, misses: u64) -> Self {
        Self {
            batches,
            hits,
            misses,
            bytes: hits * BYTES as u64,
            ..Self::default()
        }
    }

    fn stream(streams: u64) -> Self {
        Self {
            streams,
            ..Self::default()
        }
    }
}

const COUNTERS: [&str; 8] = [
    r#"forge_cache_batch_read_blobs_calls_total{outcome="ok"}"#,
    r#"forge_cache_batch_read_blobs_items_total{outcome="hit"}"#,
    r#"forge_cache_batch_read_blobs_items_total{outcome="miss"}"#,
    "forge_cache_batch_read_blobs_verified_bytes_total",
    r#"forge_cache_bytestream_reads_total{role="origin"}"#,
    r#"forge_cache_bytestream_reads_total{role="joined"}"#,
    r#"forge_cache_batch_read_blobs_calls_total{outcome="error"}"#,
    r#"forge_cache_batch_read_blobs_items_total{outcome="error"}"#,
];

async fn snapshot(catalog: &Catalog) -> Result<[[u64; 8]; 6]> {
    let mut values = [[0; 8]; 6];
    assert_eq!(catalog.owners.len(), values.len());
    for (owner, totals) in catalog.owners.iter().zip(&mut values) {
        let address = owner.ready.inventory.expect("instrumented owner");
        let text = timeout(CALL, async {
            let mut socket = TcpStream::connect(address).await?;
            socket
                .write_all(
                    format!(
                        "GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n"
                    )
                    .as_bytes(),
                )
                .await?;
            let mut text = String::new();
            socket
                .take((32 << 10) + 1)
                .read_to_string(&mut text)
                .await?;
            Ok::<_, std::io::Error>(text)
        })
        .await??;
        assert!(text.len() <= 32 << 10 && text.starts_with("HTTP/1.1 200 "));
        for (total, name) in totals.iter_mut().zip(COUNTERS) {
            let mut rows = text.lines().filter_map(|line| {
                let (field, count) = line.split_once(' ')?;
                (field == name).then_some(count)
            });
            *total = rows
                .next()
                .unwrap_or_else(|| panic!("missing {name}"))
                .parse()?;
            assert!(rows.next().is_none(), "duplicate {name}");
        }
    }
    Ok(values)
}

type Counters = [[u64; 8]; 6];

fn grouped(before: Counters, after: Counters) -> [Proofs; 2] {
    std::array::from_fn(|group| {
        let totals = std::array::from_fn(|i| {
            (group * 3..(group + 1) * 3)
                .map(|owner| after[owner][i].checked_sub(before[owner][i]).unwrap())
                .sum::<u64>()
        });
        let [
            batches,
            hits,
            misses,
            bytes,
            streams,
            joined,
            batch_errors,
            item_errors,
        ] = totals;
        Proofs {
            batches,
            hits,
            misses,
            bytes,
            streams,
            joined,
            batch_errors,
            item_errors,
        }
    })
}

fn status(config: &Path) -> Result<Value> {
    let report = process::output(
        service("quorum-status")
            .env("FORGE_MIRROR_ACKS", "2")
            .arg(config),
        START,
        CAPTURE,
    )?;
    assert!(report.status.success(), "{report:?}");
    let row: Value = serde_json::from_slice(&report.stdout)?;
    assert_eq!(row["generation"], 1);
    assert_eq!(row["state"], "active");
    assert_eq!(row["repairs"], 0);
    assert_eq!(row["objects"], 22);
    assert_eq!(row["actions"], 1);
    Ok(row)
}

fn evict_second_group(root: &TestRoot, catalog: &mut Catalog, missing: &Blob) -> Result<()> {
    assert_eq!(catalog.owners.len(), 6);
    for (slot, owner) in catalog.owners.iter_mut().enumerate().skip(3) {
        let address = owner.ready.address;
        assert!(owner.terminate(START)?.status.success());
        let dir = root.path().join(format!("owner-{slot}"));
        let removed = process::output(
            service("maintenance")
                .arg("evict")
                .arg(&dir)
                .arg(&missing.digest.hash),
            START,
            CAPTURE,
        )?;
        assert!(removed.status.success(), "{removed:?}");
        assert!(String::from_utf8(removed.stdout)?.starts_with("evicted=1 invalidations=0 "));
        let mut command = root.owner(&dir, address.port());
        command
            .env("FORGE_REQUIRE_EXISTING_STORE", "1")
            .env("FORGE_INVENTORY_PORT", "0");
        *owner = root.start(command, START)?;
        assert_eq!(owner.ready.address, address);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl executables on Linux"]
async fn small_action_proofs_cover_two_groups_on_fresh_warm_and_missing_hits() -> Result<()> {
    timeout(Duration::from_secs(120), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    // This helper starts two groups with owner metrics. Router RAM and
    // owner-local verification both stay disabled for this test.
    let mut catalog = Catalog::start_for_ram(&root).await;
    let mut writer = start_router(&root, &catalog)?;
    let mut reader = start_router(&root, &catalog)?;
    let put = Client::connect(&writer).await?;
    let get = Client::connect(&reader).await?;
    let groups = corpus();
    let all: Vec<_> = groups.iter().flatten().collect();
    let result = api::ActionResult {
        output_files: all
            .iter()
            .enumerate()
            .map(|(i, input)| api::OutputFile {
                path: format!("out/{i}.bin"),
                digest: Some(input.digest.clone()),
                ..Default::default()
            })
            .collect(),
        stdout_digest: Some(groups[0][0].digest.clone()),
        stderr_digest: Some(groups[1][0].digest.clone()),
        ..Default::default()
    };
    let key = rpc::digest(b"two-group small action proof acceptance");
    put.put(&all).await?;
    get.verify(&all, &[]).await?;

    let before = snapshot(&catalog).await?;
    assert_eq!(put.update(&key, &result).await?, result);
    let mut edge = snapshot(&catalog).await?;
    assert_eq!(
        grouped(before, edge),
        [Proofs::stream(51), Proofs::stream(15)]
    );
    for owner in 0..6 {
        assert_eq!(edge[owner][4] - before[owner][4], WIDTHS[owner / 3] as u64);
    }
    for _ in 0..2 {
        assert_eq!(get.action(&key).await?, result);
        let after = snapshot(&catalog).await?;
        assert_eq!(
            grouped(edge, after),
            [Proofs::batch(2, 17, 0), Proofs::batch(1, 5, 0)]
        );
        edge = after;
    }
    let (left, right) = tokio::try_join!(put.action(&key), get.action(&key))?;
    assert_eq!(left, result);
    assert_eq!(right, result);
    assert_eq!(
        grouped(edge, snapshot(&catalog).await?),
        [Proofs::batch(4, 34, 0), Proofs::batch(2, 10, 0)]
    );

    // Retain the action and receipt in etcd while removing one dependency
    // from every owner in group 1. Restart the router against the same pins.
    let admitted = status(&catalog.config)?;
    assert!(writer.terminate(START)?.status.success());
    assert!(reader.terminate(START)?.status.success());
    let missing = &groups[1][0];
    evict_second_group(&root, &mut catalog, missing)?;
    assert_eq!(status(&catalog.config)?, admitted);
    let mut reopened = start_router(&root, &catalog)?;
    let client = Client::connect(&reopened).await?;
    let before = snapshot(&catalog).await?;
    rpc::expect_code(client.action(&key).await, Code::NotFound)?;
    assert_eq!(
        grouped(before, snapshot(&catalog).await?),
        [Proofs::batch(2, 17, 0), Proofs::batch(3, 4, 3)]
    );
    assert_eq!(status(&catalog.config)?, admitted);

    // Switch proofs via the operator-supported receipt format with the
    // same action and exact catalog/owner identities. No receipt is marked
    // or withdrawn. Both paths must hide the same physically absent file.
    let revision = admitted["revision"].as_i64().unwrap().to_string();
    let change = process::output(
        service("quorum-turnover")
            .env("FORGE_MIRROR_ACKS", "2")
            .arg("enable")
            .arg(&catalog.config)
            .args(["1", &revision]),
        START,
        CAPTURE,
    )?;
    assert!(change.status.success(), "{change:?}");
    assert_eq!(change.stdout, b"enabled\n");
    let reference = status(&catalog.config)?;
    assert_eq!(reference["groups"], admitted["groups"]);
    assert!(reference["revision"].as_i64() > admitted["revision"].as_i64());
    assert_eq!(reference["receipt_serial"], 1);
    rpc::expect_code(client.action(&key).await, Code::NotFound)?;
    client.put(&[missing]).await?;
    client.read(&all, &[]).await?;
    let mut edge = snapshot(&catalog).await?;
    for _ in 0..2 {
        assert_eq!(client.action(&key).await?, result);
        let after = snapshot(&catalog).await?;
        assert_eq!(
            grouped(edge, after),
            [Proofs::stream(17), Proofs::stream(5)]
        );
        edge = after;
    }
    assert_eq!(status(&catalog.config)?, reference);
    assert!(reopened.terminate(START)?.status.success());
    catalog.stop().await;
    Ok(())
}

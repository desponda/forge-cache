//! Disposable Linux trial. Allow 1 GiB free in TMPDIR for the three voters,
//! owner stores and logs. Use trusted absolute paths for
//! FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL.
//!
//! ```sh
//! FORGE_TEST_TURNOVER_ACTIONS=1 cargo test --locked --offline -j 1 \
//!   --manifest-path native/service/Cargo.toml --test quorum_pool -- \
//!   --ignored --exact turnover_actions::full_action_catalog_retires_one_orphan --nocapture
//! ```

#[path = "turnover_trace.rs"]
mod turnover_trace;

use super::*;
use prost::Message;
use rpc::{Blob, Client};
use serde_json::{Value, json};
use std::time::Instant;
use tokio::sync::{Barrier, watch};
use tonic::{Code, Status};

const ACTIONS: u64 = 16_384;
const ACTION_BYTES: u64 = 64 << 20;
const BUDGET: Duration = Duration::from_secs(600);
const SCAN_LIMIT: Duration = Duration::from_secs(310);
// A full scan can now finish before a 250 ms sampler even wakes up.
// Issue a short burst, then retain the original sustained cadence.
// Bound both the total attempts per lane and the overall duration.
const BURST: usize = 100;
const INTERVAL: Duration = Duration::from_millis(250);
const MAX_CALLS: usize = 2401;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "opt-in, real local voters, up to ten minutes"]
async fn full_action_catalog_retires_one_orphan() -> Result<()> {
    assert!(
        matches!(
            std::env::var("FORGE_TEST_TURNOVER_ACTIONS").as_deref(),
            Ok("1")
        ),
        "explicitly opt in with FORGE_TEST_TURNOVER_ACTIONS=1"
    );
    let start = Instant::now();
    tokio::time::timeout(BUDGET, exercise(start)).await?
}

fn operator(verb: &str) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2");
    command
}

fn command_line(command: &mut Command, limit: Duration) -> Result<Vec<u8>> {
    let output = process::output(command, limit, CAPTURE)?;
    if !output.status.success() || !output.stderr.is_empty() {
        return Err(format!("{command:?}: {output:?}").into());
    }
    Ok(output.stdout)
}

fn turnover(config: &Path, verb: &str, revision: i64) -> Command {
    let mut command = operator("quorum-turnover");
    command
        .arg(verb)
        .arg(config)
        .args(["1", &revision.to_string()]);
    command
}

fn status(config: &Path, owners: [u16; 3], objects: u64) -> Result<Value> {
    let output = command_line(operator("quorum-status").arg(config), START)?;
    let report: Value = serde_json::from_slice(&output)?;
    assert_eq!(report["state"], "active");
    assert_eq!(report["generation"], 1);
    assert_eq!(report["acks"], 2);
    assert_eq!(report["repairs"], 0);
    assert_eq!(report["groups"], json!([owners]));
    assert_eq!(report["actions"], ACTIONS);
    assert_eq!(report["objects"], objects);
    Ok(report)
}

fn revision(report: &Value) -> i64 {
    report["revision"].as_i64().filter(|n| *n > 0).unwrap()
}

fn initial_receipt(config: &Path, epoch: i64, blob: &Blob) -> Result<i64> {
    let data = command_line(
        operator("quorum-inventory")
            .arg(config)
            .args(["receipts", "2", "-"]),
        START,
    )?;
    let page: Value = serde_json::from_slice(&data)?;
    assert_eq!(page["schema"], "forge-quorum-inventory-v1");
    assert_eq!(page["kind"], "receipts");
    assert_eq!(page["placement_revision"], epoch);
    assert_eq!(page["remaining"], 0);
    assert!(page["next_cursor"].is_null());
    let entries = page["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    let row = entries
        .iter()
        .find(|row| row["sha256"] == blob.digest.hash)
        .expect("receipt at the initial cut");
    assert_eq!(row["size"], blob.digest.size_bytes.to_string());
    let revision = row["mod_revision"].as_str().unwrap().parse::<i64>()?;
    assert!(revision > 0 && revision <= page["revision"].as_i64().unwrap());
    Ok(revision)
}

fn mark(config: &Path, revision: i64, digest: &api::Digest, created: i64) -> Command {
    let mut command = turnover(config, "mark", revision);
    command.args([
        &digest.hash,
        &digest.size_bytes.to_string(),
        &created.to_string(),
    ]);
    command
}

fn read_voter(port: u16, key: &str, flags: &[&str]) -> Result<Vec<u8>> {
    command_line(
        Command::new(std::env::var_os("FORGE_TEST_ETCDCTL").unwrap())
            .env_clear()
            .args([
                &format!("--endpoints=http://127.0.0.1:{port}"),
                "--dial-timeout=1s",
                "--command-timeout=3s",
                "get",
                key,
            ])
            .args(flags),
        Duration::from_secs(4),
    )
}

fn action_cut(port: u16, objects: u64, charged: u64) -> Result<i64> {
    let output = read_voter(
        port,
        "/forge/v1/a/",
        &["--prefix", "--limit=1", "--keys-only", "--write-out=json"],
    )?;
    let count: Value = serde_json::from_slice(&output)?;
    // The full range count belongs to the same linearizable cut. Keep the
    // CLI response small even at the maximum action cardinality.
    assert_eq!(count["count"], ACTIONS);
    assert_eq!(count["kvs"].as_array().unwrap().len(), 1);
    assert_eq!(count["more"], true);
    let cut = count["header"]["revision"]
        .as_i64()
        .filter(|n| *n > 0)
        .unwrap();
    let limits = read_voter(
        port,
        "/forge/v1/usage",
        &[&format!("--rev={cut}"), "--print-value-only"],
    )?;
    let usage = limits.strip_suffix(b"\n").unwrap();
    assert_eq!(usage.len(), 57);
    assert_eq!(usage[0], 1);
    let actual: [u64; 3] = std::array::from_fn(|i| {
        u64::from_be_bytes(usage[33 + 8 * i..41 + 8 * i].try_into().unwrap())
    });
    assert_eq!(actual, [objects, ACTIONS, charged]);
    Ok(cut)
}

fn action(index: u64) -> api::Digest {
    rpc::digest(&index.to_be_bytes())
}

fn foreground_blob(index: usize) -> Blob {
    Blob::new(format!("turnover load {index:08}").into_bytes())
}

#[derive(Clone, Copy)]
enum Traffic {
    Reader,
    Writer,
}

struct Sample {
    begin: Instant,
    end: Instant,
    code: Code,
    error: Option<String>,
    expected: bool,
}

async fn foreground(
    client: &Client,
    protected: &Blob,
    kind: Traffic,
    ready: &Barrier,
    mut done: watch::Receiver<bool>,
) -> Vec<Sample> {
    let mut samples = Vec::new();
    for index in 0..MAX_CALLS {
        let begin = Instant::now();
        let result = match kind {
            Traffic::Reader => client.read(&[protected], &[]).await.map_err(|e| {
                e.downcast::<Status>()
                    .map_or_else(|e| Status::data_loss(e.to_string()), |status| *status)
            }),
            Traffic::Writer => {
                let blob = foreground_blob(index);
                client.write(&blob).await.and_then(|size| {
                    if size == blob.digest.size_bytes {
                        Ok(())
                    } else {
                        Err(Status::data_loss("wrong ByteStream committed size"))
                    }
                })
            }
        };
        let code = result.as_ref().err().map_or(Code::Ok, Status::code);
        let expected = result.as_ref().err().is_none_or(|error| {
            matches!(kind, Traffic::Writer)
                && error.code() == Code::Aborted
                && error.message() == "receipt lifecycle changed during owner writes"
        });
        samples.push(Sample {
            begin,
            end: Instant::now(),
            code,
            error: result
                .err()
                .map(|status| status.message().chars().take(200).collect()),
            expected,
        });
        if index == 0 {
            ready.wait().await;
        }
        let interval = if index < BURST {
            Duration::from_millis(10)
        } else {
            INTERVAL
        };
        tokio::select! {
            _ = tokio::time::sleep(interval) => (),
            _ = done.wait_for(|stop| *stop) => break,
        }
        if *done.borrow() {
            break;
        }
    }
    samples
}

fn sample_report(samples: &[Sample], window: (Instant, Instant)) -> (Value, usize) {
    let mut all = std::collections::BTreeMap::new();
    let mut during = std::collections::BTreeMap::new();
    let mut unexpected = 0;
    let mut first_error = None;
    for sample in samples {
        let code_name = format!("{:?}", sample.code);
        *all.entry(code_name.clone()).or_insert(0) += 1;
        if sample.begin >= window.0 && sample.end <= window.1 {
            *during.entry(code_name).or_insert(0) += 1;
        }
        if first_error.is_none() {
            first_error = sample.error.as_deref();
        }
        unexpected += usize::from(!sample.expected);
    }
    let useful = during.get("Ok").copied().unwrap_or(0);
    (
        json!({
            "attempts": samples.len(), "statuses": all, "during_retire": during,
            "first_error": first_error, "unexpected": unexpected,
        }),
        useful,
    )
}

async fn exercise(start: Instant) -> Result<()> {
    let root = TestRoot::new()?;
    let catalog = catalog::Catalog::start_for_pressure(&root).await;
    let ports = std::array::from_fn(|i| catalog.owners[i].ready.address.port());
    let config = &catalog.config;
    let open = || {
        let mut command = operator("quorum-router");
        command.arg(config).arg("0");
        root.start(command, START)
    };
    let mut primary = open()?;
    let mut secondary = open()?;
    let a = Client::connect(&primary).await?;
    let b = Client::connect(&secondary).await?;
    let reader = Client::connect(&secondary).await?;
    let protected = Blob::new(b"one protected output shared by every action".to_vec());
    let orphan = Blob::new(b"one published object with no action reference".to_vec());
    a.put(&[&protected, &orphan]).await?;
    let result = api::ActionResult {
        stdout_digest: Some(protected.digest.clone()),
        ..Default::default()
    };
    assert_eq!(result.encoded_len(), 70);
    let charged = result.encoded_len() as u64 * ACTIONS;
    assert!(charged < ACTION_BYTES);
    let fill = Instant::now();
    for index in 0..ACTIONS {
        assert_eq!(
            a.update(&action(index), &result)
                .await
                .map_err(|error| format!("fill action {index}: {error}"))?,
            result,
            "action {index}"
        );
    }
    let fill_ms = fill.elapsed().as_millis();
    let failure = b.update(&action(ACTIONS), &result).await.unwrap_err();
    assert_eq!(failure.code(), Code::ResourceExhausted);
    assert_eq!(failure.message(), "catalog action quota");

    let before_cut = action_cut(catalog.endpoints[0], 2, charged)?;
    let base = revision(&status(config, ports, 2)?);
    let created = initial_receipt(config, base, &orphan)?;
    let protected_created = initial_receipt(config, base, &protected)?;
    assert_eq!(
        command_line(&mut turnover(config, "enable", base), START)?,
        b"enabled\n"
    );
    let enabled = revision(&status(config, ports, 2)?);
    assert!(enabled > base);

    // Challenge the same scan with a genuinely referenced receipt first.
    assert_eq!(
        command_line(
            &mut mark(config, enabled, &protected.digest, protected_created),
            START
        )?,
        b"marked=1\n",
    );
    let protected_mark = revision(&status(config, ports, 2)?);
    assert!(protected_mark > enabled);
    let error = refusal(&mut turnover(config, "retire", protected_mark));
    assert!(
        error.contains("receipt is referenced by a stored action"),
        "{error}"
    );
    assert_eq!(revision(&status(config, ports, 2)?), protected_mark);
    a.read(&[&protected, &orphan], &[]).await?;
    assert_eq!(
        command_line(&mut turnover(config, "cancel", protected_mark), START)?,
        b"cancelled\n"
    );
    let unmarked = revision(&status(config, ports, 2)?);
    assert!(unmarked > protected_mark);

    // No foreground writer is running yet. Pin the selector's reported cut
    // to independent voter reads of the actual row count and charged usage.
    let selection_cut = action_cut(catalog.endpoints[0], 2, charged)?;
    let select_start = Instant::now();
    let select_limit = (start + BUDGET)
        .saturating_duration_since(select_start)
        .saturating_sub(Duration::from_secs(30))
        .min(SCAN_LIMIT);
    if select_limit.is_zero() {
        return Err("fill and preflight exhausted the candidate selection budget".into());
    }
    let selection = command_line(
        operator("quorum-turnover")
            .arg("candidates")
            .arg(config)
            .arg("16"),
        select_limit,
    )?;
    let validate_start = Instant::now();
    let selection: Value = serde_json::from_slice(&selection)?;
    assert_eq!(
        selection,
        json!({
            "schema": "forge-quorum-turnover-candidates-v1",
            "revision": selection_cut,
            "placement_revision": unmarked,
            "generation": 1,
            "entries": [{
                "sha256": orphan.digest.hash,
                "size": orphan.digest.size_bytes.to_string(),
                "created_revision": created.to_string(),
                "group": 0,
                "ports": ports,
            }],
        })
    );
    assert_eq!(action_cut(catalog.endpoints[0], 2, charged)?, selection_cut);
    println!(
        "{}",
        json!({
            "schema": "forge-full-turnover-selection-v1",
            "actions": ACTIONS,
            "cut": selection_cut,
            "placement_revision": unmarked,
            "candidates": 1,
            "created_revision": created,
            "group": 0,
            "selection_ms": (validate_start - select_start).as_millis(),
            "validation_ms": validate_start.elapsed().as_millis(),
        })
    );

    let orphan_digest = orphan.digest.clone();
    let (stop, done) = watch::channel(false);
    let ready = Barrier::new(3);
    let control = async {
        ready.wait().await;
        let config = config.to_path_buf();
        let operation = tokio::task::spawn_blocking(move || -> std::result::Result<_, String> {
            let run = || -> Result<_> {
                let mark_start = Instant::now();
                assert_eq!(
                    command_line(&mut mark(&config, unmarked, &orphan_digest, created), START)?,
                    b"marked=1\n",
                );
                let mark_ms = mark_start.elapsed().as_millis();

                // CONFIG stays fixed after mark even as foreground CAS grows
                // the receipt count. Read the marked revision independently.
                let output = command_line(operator("quorum-status").arg(&config), START)?;
                let status: Value = serde_json::from_slice(&output)?;
                assert_eq!(status["actions"], ACTIONS);
                assert_eq!(status["repairs"], 0);
                assert_eq!(
                    status["marked_receipts"],
                    json!([{
                        "sha256": orphan_digest.hash,
                        "size": orphan_digest.size_bytes.to_string(),
                        "mod_revision": created.to_string(),
                    }])
                );
                let marked = status["revision"]
                    .as_i64()
                    .filter(|rev| *rev > unmarked)
                    .ok_or("no confirmed mark revision")?;
                let begin = Instant::now();
                let limit = (start + BUDGET)
                    .saturating_duration_since(begin)
                    .saturating_sub(Duration::from_secs(30))
                    .min(SCAN_LIMIT);
                if limit.is_zero() {
                    return Err("fill and preflight exhausted the retire budget".into());
                }
                let output = command_line(&mut turnover(&config, "retire", marked), limit);
                Ok((
                    mark_ms,
                    marked,
                    (begin, Instant::now()),
                    output.map_err(|e| e.to_string()),
                ))
            };
            run().map_err(|e| e.to_string())
        })
        .await;
        stop.send_replace(true);
        operation.map_err(|e| e.to_string())?
    };
    let (operation, reads, writes) = tokio::join!(
        control,
        foreground(&reader, &protected, Traffic::Reader, &ready, done.clone()),
        foreground(&b, &protected, Traffic::Writer, &ready, done),
    );
    let (mark_ms, marked, window, retirement) = operation?;
    let (read_stats, read_progress) = sample_report(&reads, window);
    let (write_stats, write_progress) = sample_report(&writes, window);
    println!(
        "{}",
        json!({
            "schema": "forge-full-turnover-traffic-v2", "actions": ACTIONS,
            "charged_bytes": charged, "fill_ms": fill_ms, "mark_ms": mark_ms,
            "retire_ms": (window.1 - window.0).as_millis(),
            "reads": read_stats, "writes": write_stats, "retire_error": retirement.as_ref().err(),
        })
    );
    assert_eq!(retirement?, b"retired=1\n");
    assert_eq!(read_stats["unexpected"], 0);
    assert_eq!(write_stats["unexpected"], 0);
    assert!(
        read_progress > 0 && write_progress > 0,
        "both lanes must finish verified work during retire"
    );

    // No writer remains. Every successful write is checked by exact bytes on
    // both routers. A definite lifecycle abort must lack a published receipt.
    let mut acknowledged = 0;
    for (page, samples) in writes.chunks(32).enumerate() {
        let blobs: Vec<_> = (0..samples.len())
            .map(|offset| foreground_blob(page * 32 + offset))
            .collect();
        let (present, absent): (Vec<_>, Vec<_>) = blobs
            .iter()
            .zip(samples)
            .partition(|(_, sample)| sample.code == Code::Ok);
        let present: Vec<_> = present.into_iter().map(|(blob, _)| blob).collect();
        let absent: Vec<_> = absent.into_iter().map(|(blob, _)| blob).collect();
        for client in [&a, &b] {
            client.read(&present, &absent).await?;
        }
        acknowledged += present.len() as u64;
    }
    let latest = action_cut(catalog.endpoints[0], 1 + acknowledged, charged)?;
    let final_status = status(config, ports, 1 + acknowledged)?;
    let retired = revision(&final_status);
    assert!(
        final_status["receipt_serial"]
            .as_u64()
            .is_some_and(|serial| serial > 0)
    );
    assert_eq!(final_status["marked_receipts"], json!([]));
    assert!(before_cut < marked && marked < retired && retired <= latest);
    for client in [&a, &b] {
        client.read(&[&protected], &[&orphan]).await?;
        for index in [0, ACTIONS / 2, ACTIONS - 1] {
            assert_eq!(client.action(&action(index)).await?, result);
        }
        rpc::expect_code(client.action(&action(ACTIONS)).await, Code::NotFound)?;
    }
    for owner in &catalog.owners {
        Client::connect(owner)
            .await?
            .read(&[&protected, &orphan], &[])
            .await?;
    }
    assert_eq!(
        action_cut(catalog.endpoints[0], 1 + acknowledged, charged)?,
        latest
    );
    drop((a, b, reader));
    assert!(primary.terminate(START)?.status.success());
    assert!(secondary.terminate(START)?.status.success());
    catalog.stop().await;
    assert!(start.elapsed() <= BUDGET, "trial exceeded ten minutes");
    println!(
        "{}",
        json!({
            "schema": "forge-full-turnover-verified-v1", "latest_cut": latest,
            "retire_revision": retired, "verified_writer_receipts": acknowledged,
            "protected_copies": 3, "elapsed_ms": start.elapsed().as_millis(),
        })
    );
    Ok(())
}

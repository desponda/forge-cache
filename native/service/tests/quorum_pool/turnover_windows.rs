//! Opt-in real-voter acceptance for the bounded action walk used by turnover.
//! Use disposable Linux storage and set FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL
//! to trusted absolute local binary paths:
//!
//! ```sh
//! FORGE_TEST_TURNOVER_WINDOWS=1 cargo test --locked --offline -j 1 \
//!   --manifest-path native/service/Cargo.toml --test quorum_pool -- \
//!   --ignored --test-threads=1 --nocapture turnover_windows::
//! ```

use super::*;
use prost::Message;
use rpc::{Blob, Client};
use serde_json::Value;
use std::{
    process::Command,
    time::{Duration, Instant},
};

const ACTION_LIMIT: usize = 256;
const HOT_BUCKET_FIXTURE: usize = 1024;
const WALK_TIMEOUT: Duration = Duration::from_secs(180);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "opt-in disposable Linux owners and three local voters"]
async fn sparse_skewed_action_pages_preserve_the_late_dependency() -> Result<()> {
    assert_eq!(
        std::env::var("FORGE_TEST_TURNOVER_WINDOWS").as_deref(),
        Ok("1")
    );
    tokio::time::timeout(WALK_TIMEOUT, exercise()).await?
}

fn operator(verb: &str) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2");
    command
}

fn run(command: &mut Command) -> Result<Vec<u8>> {
    let output = process::output(command, START, CAPTURE)?;
    if !output.status.success() || !output.stderr.is_empty() {
        return Err(format!("{command:?}: {output:?}").into());
    }
    Ok(output.stdout)
}

fn turnover(config: &Path, operation: &str, revision: i64) -> Command {
    let mut command = operator("quorum-turnover");
    command
        .arg(operation)
        .arg(config)
        .args(["1", &revision.to_string()]);
    command
}

fn state(config: &Path) -> Result<Value> {
    Ok(serde_json::from_slice(&run(
        operator("quorum-status").arg(config)
    )?)?)
}

fn revision(state: &Value) -> i64 {
    state["revision"]
        .as_i64()
        .filter(|revision| *revision > 0)
        .unwrap()
}

fn receipt_created(config: &Path, blob: &Blob) -> Result<i64> {
    let data = run(operator("quorum-inventory")
        .arg(config)
        .args(["receipts", "8", "-"]))?;
    let page: Value = serde_json::from_slice(&data)?;
    assert_eq!(page["schema"], "forge-quorum-inventory-v1");
    assert_eq!(page["kind"], "receipts");
    assert!(page["next_cursor"].is_null());
    let rows = page["entries"].as_array().unwrap();
    let row = rows
        .iter()
        .find(|row| row["sha256"] == blob.digest.hash)
        .expect("uploaded receipt is present in the voter catalog");
    assert_eq!(row["size"], blob.digest.size_bytes.to_string());
    Ok(row["mod_revision"].as_str().unwrap().parse()?)
}

fn hot_bucket_fixture() -> (Vec<api::Digest>, api::Digest) {
    let mut bucket = Vec::with_capacity(HOT_BUCKET_FIXTURE);
    let mut late = None;
    for seed in 0..2_000_000_u64 {
        let digest = rpc::digest(&seed.to_be_bytes());
        if digest.hash.starts_with("42") && bucket.len() < HOT_BUCKET_FIXTURE {
            bucket.push(digest);
        } else if late.is_none() && digest.hash.starts_with("ff") {
            late = Some(digest);
        }
        if bucket.len() == HOT_BUCKET_FIXTURE && late.is_some() {
            break;
        }
    }
    assert_eq!(
        bucket.len(),
        HOT_BUCKET_FIXTURE,
        "bounded fixture search for hot bucket"
    );
    let late = late.expect("bounded fixture search for final digest bucket");

    bucket.sort_by(|left, right| left.hash.cmp(&right.hash));
    (bucket, late)
}

fn action_fixture() -> (Vec<api::Digest>, api::Digest) {
    let (bucket, late) = hot_bucket_fixture();
    // Keep the repeated two-byte prefix at rows eight and nine, the
    // legacy page boundary. Seven lower keys and 247 higher keys fill
    // the same 256-row hot prefix used by the sparse fixture.
    let pair = bucket
        .windows(2)
        .enumerate()
        .find(|(index, pair)| {
            *index >= 7
                && bucket.len() - index - 2 >= ACTION_LIMIT - 9
                && pair[0].hash[..4] == pair[1].hash[..4]
        })
        .map(|(index, _)| index)
        .expect("bounded fixture contains a page-boundary prefix pair");
    let mut skewed = bucket[..7].to_vec();
    skewed.extend_from_slice(&bucket[pair..pair + 2]);
    skewed.extend_from_slice(&bucket[pair + 2..pair + 2 + ACTION_LIMIT - 9]);
    assert_eq!(skewed.len(), ACTION_LIMIT);
    assert_eq!(skewed[7].hash[..4], skewed[8].hash[..4]);
    assert!(skewed.windows(2).all(|pair| pair[0].hash < pair[1].hash));
    (skewed, late)
}

fn varied_result(index: usize) -> api::ActionResult {
    // Vary the charged metadata, never the receipt set. The empty file
    // digest is implicit. Inline output bytes are not a legal publication.
    let length = [1, 19, 125, 126, 127, 128, 201][index % 7];
    api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "x".repeat(length),
            digest: Some(rpc::digest(b"")),
            is_executable: index % 2 == 1,
            ..Default::default()
        }],
        ..Default::default()
    }
}

async fn add_actions(
    client: &Client,
    digests: &[api::Digest],
    start: usize,
    end: usize,
) -> Result<()> {
    for (index, digest) in digests.iter().enumerate().take(end).skip(start) {
        let result = varied_result(index);
        assert_eq!(client.update(digest, &result).await?, result);
    }
    Ok(())
}

fn candidates(
    config: &Path,
    expected_actions: usize,
    enabled_revision: i64,
    orphan: &Blob,
    ports: [u16; 3],
) -> Result<i64> {
    let data = run(operator("quorum-turnover")
        .arg("candidates")
        .arg(config)
        .arg("16"))?;
    let report: Value = serde_json::from_slice(&data)?;
    assert_eq!(report["schema"], "forge-quorum-turnover-candidates-v1");
    assert_eq!(report["generation"], 1);
    assert_eq!(report["placement_revision"], enabled_revision);
    assert!(report["revision"].as_i64().unwrap() >= enabled_revision);
    assert_eq!(state(config)?["actions"], expected_actions);
    let entries = report["entries"].as_array().unwrap();
    assert_eq!(
        entries.len(),
        1,
        "only the unreferenced receipt is eligible"
    );
    assert_eq!(entries[0]["sha256"], orphan.digest.hash);
    assert_eq!(entries[0]["size"], orphan.digest.size_bytes.to_string());
    assert_eq!(entries[0]["group"], 0);
    assert_eq!(entries[0]["ports"], serde_json::json!(ports));
    Ok(revision(&state(config)?))
}

fn nested_dependency(protected: &Blob) -> (Blob, api::ActionResult) {
    let child = api::Directory {
        files: vec![api::FileNode {
            name: "protected.bin".into(),
            digest: Some(protected.digest.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let child_digest = rpc::digest(&child.encode_to_vec());
    let tree = Blob::new(
        api::Tree {
            root: Some(api::Directory {
                directories: vec![api::DirectoryNode {
                    name: "nested".into(),
                    digest: Some(child_digest),
                }],
                ..Default::default()
            }),
            children: vec![child],
        }
        .encode_to_vec(),
    );

    let late_result = api::ActionResult {
        output_directories: vec![api::OutputDirectory {
            path: "nested-output".into(),
            tree_digest: Some(tree.digest.clone()),
            is_topologically_sorted: true,
            ..Default::default()
        }],
        ..Default::default()
    };
    (tree, late_result)
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let catalog = catalog::Catalog::start(&root).await;
    let config = catalog.config.clone();
    let protected = Blob::new(b"referenced only by the final digest bucket".to_vec());
    let orphan = Blob::new(b"eligible receipt with no action dependency".to_vec());
    let (tree, late_result) = nested_dependency(&protected);

    let mut router = operator("quorum-router");
    router
        .env("FORGE_DIRECTORY_OUTPUTS", "1")
        .arg(&config)
        .arg("0");
    let mut router = root.start(router, START)?;
    let client = Client::connect(&router).await?;
    client.put(&[&protected, &orphan, &tree]).await?;
    let protected_created = receipt_created(&config, &protected)?;
    let orphan_created = receipt_created(&config, &orphan)?;

    let (skewed, late) = action_fixture();
    assert_eq!(client.update(&late, &late_result).await?, late_result);

    let base_revision = revision(&state(&config)?);
    assert_eq!(
        run(&mut turnover(&config, "enable", base_revision))?,
        b"enabled\n"
    );
    let enabled_revision = revision(&state(&config)?);

    // Grow a sparse distribution on the same live catalog. Start with one
    // terminal row, then add a 256-row hot prefix far from the only action
    // that references the protected child.
    let owner_ports = std::array::from_fn(|index| catalog.owners[index].ready.address.port());
    candidates(&config, 1, enabled_revision, &orphan, owner_ports)?;
    add_actions(&client, &skewed, 0, 15).await?;
    candidates(&config, 16, enabled_revision, &orphan, owner_ports)?;
    add_actions(&client, &skewed, 15, ACTION_LIMIT).await?;
    candidates(
        &config,
        ACTION_LIMIT + 1,
        enabled_revision,
        &orphan,
        owner_ports,
    )?;

    // A committed mark with no retirement is an abandoned operator step.
    // It must remain fenced until explicit cancellation.
    let current = revision(&state(&config)?);
    let marked = run(turnover(&config, "mark", current).args([
        &orphan.digest.hash,
        &orphan.digest.size_bytes.to_string(),
        &orphan_created.to_string(),
    ]))?;
    assert_eq!(marked, b"marked=1\n");
    let marked_revision = revision(&state(&config)?);
    let blocked = refusal(
        operator("quorum-turnover")
            .arg("candidates")
            .arg(&config)
            .arg("16"),
    );
    assert!(blocked.contains("with no mark"), "{blocked}");
    assert_eq!(
        state(&config)?["marked_receipts"].as_array().unwrap().len(),
        1
    );
    assert_eq!(
        run(&mut turnover(&config, "cancel", marked_revision))?,
        b"cancelled\n"
    );
    let cancelled_revision = revision(&state(&config)?);
    candidates(
        &config,
        ACTION_LIMIT + 1,
        cancelled_revision,
        &orphan,
        owner_ports,
    )?;

    // The final action contains the only reference to `protected`.
    // Retirement must reach it and refuse without clearing the mark.
    let marked = run(turnover(&config, "mark", cancelled_revision).args([
        &protected.digest.hash,
        &protected.digest.size_bytes.to_string(),
        &protected_created.to_string(),
    ]))?;
    assert_eq!(marked, b"marked=1\n");
    let protected_mark = revision(&state(&config)?);
    let refused = refusal(&mut turnover(&config, "retire", protected_mark));
    assert!(
        refused.contains("receipt is referenced by a stored action"),
        "{refused}"
    );
    assert_eq!(revision(&state(&config)?), protected_mark);
    assert_eq!(
        state(&config)?["marked_receipts"].as_array().unwrap().len(),
        1
    );
    assert_eq!(client.action(&late).await?, late_result);
    client.verify(&[&protected, &orphan], &[]).await?;
    assert_eq!(
        run(&mut turnover(&config, "cancel", protected_mark))?,
        b"cancelled\n"
    );

    drop(client);
    assert!(router.terminate(START)?.status.success());
    catalog.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "opt-in disposable Linux owners and three local voters"]
async fn skewed_actions_preserve_nested_protection_at_the_compact_byte_boundary() -> Result<()> {
    assert_eq!(
        std::env::var("FORGE_TEST_TURNOVER_WINDOWS").as_deref(),
        Ok("1")
    );
    tokio::time::timeout(WALK_TIMEOUT, exercise_compact_boundary()).await?
}

fn padded_action(bytes: usize) -> api::ActionResult {
    // ExecutedActionMetadata.worker and its outer field both have one-byte
    // tags and three-byte lengths for these fixture sizes.
    assert!(((32 << 10)..=(1 << 20)).contains(&bytes));
    let action = api::ActionResult {
        execution_metadata: Some(api::ExecutedActionMetadata {
            worker: "w".repeat(bytes - 8),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(action.encoded_len(), bytes);
    action
}

async fn exercise_compact_boundary() -> Result<()> {
    const HOT_ROWS: usize = 513;
    const COMPACT_BYTES: usize = 4 * 1024 * 1024;
    const BALLAST_ROWS: usize = 4;
    const BALLAST_BYTES: usize = 900 * 1024;
    // The final Tree is charged 20 bytes of framing and two 40-byte
    // dependency pairs in addition to its protobuf ActionResult.
    const TREE_OVERHEAD: usize = 20 + 2 * 40;

    let root = TestRoot::new()?;
    let catalog = catalog::Catalog::start_for_pressure(&root).await;
    let config = &catalog.config;
    let ports: [u16; 3] = std::array::from_fn(|i| catalog.owners[i].ready.address.port());
    let mut command = operator("quorum-router");
    command
        .env("FORGE_DIRECTORY_OUTPUTS", "1")
        .arg(config)
        .arg("0");
    let mut router = root.start(command, START)?;
    let client = Client::connect(&router).await?;
    let protected = Blob::new(b"leaf of the final action only".to_vec());
    let orphan = Blob::new(b"orphan beside the compact action scan".to_vec());
    let (tree, late_result) = nested_dependency(&protected);
    client.put(&[&protected, &orphan, &tree]).await?;
    let protected_created = receipt_created(config, &protected)?;
    let orphan_created = receipt_created(config, &orphan)?;

    let (bucket, late) = hot_bucket_fixture();
    let hot = &bucket[..HOT_ROWS];
    assert!(hot.iter().all(|digest| digest.hash.starts_with("42")));
    assert!(hot.windows(2).all(|pair| pair[0].hash < pair[1].hash));
    assert!(late.hash > hot[HOT_ROWS - 1].hash);
    assert_eq!(client.update(&late, &late_result).await?, late_result);

    let last_ballast = BALLAST_ROWS;
    let small_bytes: usize = (last_ballast + 1..HOT_ROWS)
        .map(|index| varied_result(index).encoded_len())
        .sum();
    let remainder = COMPACT_BYTES
        - small_bytes
        - late_result.encoded_len()
        - TREE_OVERHEAD
        - BALLAST_ROWS * BALLAST_BYTES;
    {
        let action = padded_action(BALLAST_BYTES);
        for digest in &hot[..BALLAST_ROWS] {
            assert_eq!(client.update(digest, &action).await?, action);
        }
    }
    add_actions(&client, hot, last_ballast + 1, HOT_ROWS).await?;
    let base = revision(&state(config)?);
    assert_eq!(run(&mut turnover(config, "enable", base))?, b"enabled\n");

    // The second cut varies one charged byte and uses the same keys,
    // receipts, protected closure and total action count.
    for (variant, extra) in [("compact", 0), ("legacy", 1)] {
        let action = padded_action(remainder + extra);
        assert_eq!(client.update(&hot[last_ballast], &action).await?, action);
        let epoch = revision(&state(config)?);
        let started = Instant::now();
        let data = run(operator("quorum-turnover")
            .arg("plan")
            .arg(config)
            .arg("16"))?;
        let elapsed = started.elapsed();
        let plan: Value = serde_json::from_slice(&data)?;
        let cut = revision(&plan);
        assert!(cut >= epoch);
        let orphan_size = orphan.digest.size_bytes.to_string();
        let action_bytes = (COMPACT_BYTES + extra).to_string();
        assert_eq!(
            plan,
            serde_json::json!({
                "schema": "forge-quorum-turnover-plan-v1",
                "generation": 1, "placement_revision": epoch, "revision": cut,
                "entries": [{
                    "sha256": orphan.digest.hash, "size": orphan_size,
                    "created_revision": orphan_created.to_string(), "group": 0, "ports": ports
                }],
                "pressure": {
                    "referenced": 2, "repair_excluded": 0, "referenced_and_repair_excluded": 0,
                    "eligible_rows": 1, "eligible_distinct_digests": 1, "eligible_logical_bytes": orphan_size,
                    "action_rows": HOT_ROWS + 1, "action_bytes": action_bytes,
                    "by_group": [{
                        "group": 0, "ports": ports, "receipts": 3, "referenced": 2,
                        "repair_excluded": 0, "referenced_and_repair_excluded": 0,
                        "eligible_rows": 1, "eligible_logical_bytes": orphan_size
                    }]
                }
            })
        );
        eprintln!(
            "{variant} plan at {} actions and {action_bytes} charged bytes took {elapsed:?}",
            HOT_ROWS + 1
        );

        // The leaf has no direct reference in the result. A scan that
        // truncates at 512 rows or ignores the stored closure would retire it.
        assert_eq!(
            run(turnover(config, "mark", epoch).args([
                &protected.digest.hash,
                &protected.digest.size_bytes.to_string(),
                &protected_created.to_string(),
            ]))?,
            b"marked=1\n"
        );
        let marked = state(config)?;
        let mark_revision = revision(&marked);
        let refused = refusal(&mut turnover(config, "retire", mark_revision));
        assert!(
            refused.contains("receipt is referenced by a stored action"),
            "{refused}"
        );
        assert_eq!(state(config)?, marked, "rejected retirement changed state");
        assert_eq!(client.action(&late).await?, late_result);
        client.verify(&[&protected, &tree, &orphan], &[]).await?;
        assert_eq!(
            run(&mut turnover(config, "cancel", mark_revision))?,
            b"cancelled\n"
        );
    }

    drop(client);
    assert!(router.terminate(START)?.status.success());
    catalog.stop().await;
    Ok(())
}

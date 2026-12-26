//! Real-voter byte-pressure test for the shared large ActionCache.
//! The high-water proof uses 58 valid action rows, well below the row threshold.
use super::{
    CAPTURE, RPC, Result, SIZE, SPOOL, START, TestRoot, api, blob_path, connect, fs, process, read,
    service, timeout, triple, upload, voters_with_quota,
};
use crate::{rpc, support::Service};
use api::{ActionResult, Digest, action_cache_client::ActionCacheClient};
use prost::Message;
use serde_json::Value;
use std::{net::SocketAddrV4, path::Path, process::Command, time::Duration};
use tonic::{Code, Request, Status, transport::Channel};

use crate::retire_action::ledger::Ledger;

#[path = "large_action_pressure/watch.rs"]
mod watch;

const MIB: usize = 1 << 20;
const LIMIT: usize = 64;
const BELOW_HIGH: usize = 57;
const FIRST_HIGH: usize = BELOW_HIGH + 1;

fn operator(verb: &str) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2");
    command
}

fn launch_router(root: &TestRoot, config: &Path, spool: &Path, port: u16) -> Result<Service> {
    let mut command = operator("quorum-router");
    command.arg(config).arg(port.to_string()).env(SPOOL, spool);
    Ok(root.start(command, START)?)
}

fn json_output(command: &mut Command) -> Result<Value> {
    let output = process::output(command, START, CAPTURE)?;
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "{output:?}"
    );
    assert!(output.stdout.ends_with(b"\n"));
    assert_eq!(
        output.stdout.iter().filter(|&&byte| byte == b'\n').count(),
        1
    );
    Ok(serde_json::from_slice(&output.stdout)?)
}

fn number(value: &Value) -> u64 {
    value.as_u64().unwrap_or_else(|| {
        let text = value.as_str().expect("integer or canonical decimal string");
        let value: u64 = text.parse().expect("decimal integer");
        assert_eq!(text, value.to_string());
        value
    })
}

fn pressure(
    config: &Path,
    revision: u64,
    mode: &str,
    decision: &str,
    rows: usize,
) -> Result<Value> {
    let snapshot = json_output(
        operator("quorum-action-pressure")
            .arg(mode)
            .arg(config)
            .args(["1", &revision.to_string()]),
    )?;
    assert_eq!(snapshot["schema"], "forge-action-pressure-v1");
    assert_eq!(snapshot["mode"], mode);
    assert_eq!(snapshot["decision"], decision, "{snapshot}");
    assert_eq!(number(&snapshot["generation"]), 1);
    assert_eq!(number(&snapshot["placement_revision"]), revision);
    assert!(number(&snapshot["usage_revision"]) >= revision);
    assert_eq!(number(&snapshot["actions"]), rows as u64);
    assert_eq!(number(&snapshot["action_bytes"]), (rows * MIB) as u64);
    if decision == "idle" {
        assert!(snapshot.get("candidate").is_some_and(Value::is_null));
        assert_eq!(number(&snapshot["sampled"]), 0);
    }
    Ok(snapshot)
}

fn expected_candidate(config: &Path, keys: &[Digest], revision: u64) -> Result<(u64, Value)> {
    let result = json_output(
        operator("quorum-inventory")
            .arg(config)
            .args(["actions", "2", "-"]),
    )?;
    assert_eq!(result["schema"], "forge-quorum-inventory-v1");
    assert_eq!(result["kind"], "actions");
    assert_eq!(result["placement_revision"], revision);
    let [first, victim] = result["entries"].as_array().unwrap().as_slice() else {
        panic!("expected the first two entries at the stable cut");
    };
    assert_eq!(first["sha256"], keys[0].hash);
    assert_eq!(victim["sha256"], keys[1].hash);
    assert!(number(&victim["mod_revision"]) < number(&first["mod_revision"]));
    assert_eq!(number(&victim["charged_bytes"]), MIB as u64);
    Ok((number(&result["revision"]), victim.clone()))
}

fn assert_candidate(report: &Value, expected: &Value) {
    let candidate = &report["candidate"];
    assert_eq!(candidate["sha256"], expected["sha256"]);
    for field in ["size", "mod_revision", "charged_bytes"] {
        assert_eq!(
            number(&candidate[field]),
            number(&expected[field]),
            "{field}"
        );
    }
    // Four maximum-sized rows consume the budget, and the sampler may
    // account for the seal or accept one final row at the boundary.
    assert!((4..=5).contains(&number(&report["sampled"])), "{report}");
}

fn result(output: Option<&Digest>, index: usize) -> ActionResult {
    let mut value = ActionResult {
        output_files: output
            .into_iter()
            .map(|digest| api::OutputFile {
                path: "artifact.bin".into(),
                digest: Some(digest.clone()),
                ..Default::default()
            })
            .collect(),
        execution_metadata: Some(api::ExecutedActionMetadata {
            worker: format!("fixture-worker-{index:02}-"),
            ..Default::default()
        }),
        ..Default::default()
    };
    // Once both nested string and message lengths use their final varint
    // widths, a byte of worker metadata adds exactly one charged byte.
    let worker = &mut value.execution_metadata.as_mut().unwrap().worker;
    worker.push_str(&"p".repeat(MIB - 1024));
    let padding = MIB - value.encoded_len();
    value
        .execution_metadata
        .as_mut()
        .unwrap()
        .worker
        .push_str(&"p".repeat(padding));
    assert_eq!(value.encoded_len(), MIB);
    value
}

async fn update(
    channel: &Channel,
    key: &Digest,
    value: &ActionResult,
) -> std::result::Result<ActionResult, Status> {
    let mut request = Request::new(api::UpdateActionResultRequest {
        action_digest: Some(key.clone()),
        action_result: Some(value.clone()),
        digest_function: 1,
        ..Default::default()
    });
    request.set_timeout(RPC);
    Ok(rpc::rpc_deadline(
        RPC,
        ActionCacheClient::new(channel.clone()).update_action_result(request),
    )
    .await?
    .into_inner())
}

async fn get(channel: &Channel, key: &Digest) -> std::result::Result<ActionResult, Status> {
    let mut request = Request::new(api::GetActionResultRequest {
        action_digest: Some(key.clone()),
        digest_function: 1,
        ..Default::default()
    });
    request.set_timeout(RPC);
    Ok(rpc::rpc_deadline(
        RPC,
        ActionCacheClient::new(channel.clone()).get_action_result(request),
    )
    .await?
    .into_inner())
}

async fn publish(channel: &Channel, key: &Digest, value: &ActionResult) -> Result<()> {
    assert!(
        update(channel, key, value).await? == *value,
        "action echo changed"
    );
    Ok(())
}

async fn download_held(
    address: SocketAddrV4,
    acquired: ActionResult,
    expected: &str,
) -> Result<()> {
    let [output] = acquired.output_files.as_slice() else {
        panic!("expected one large output");
    };
    let digest = output.digest.as_ref().unwrap();
    let path = format!("blobs/{}/{}", digest.hash, digest.size_bytes);
    assert_eq!(path, expected);
    read(address, &path).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd/etcdctl and 1 GiB of disposable Linux scratch"]
async fn large_action_byte_pressure_preserves_a_delayed_download_and_reuses_charge() -> Result<()> {
    timeout(Duration::from_secs(120), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let capacity = rustix::fs::statvfs(root.path())?;
    assert!(capacity.f_bavail.saturating_mul(capacity.f_frsize) >= 1 << 30);
    let (endpoints, voters) = voters_with_quota(&root, 128 << 20).await;
    let mut owners = Vec::with_capacity(3);
    for slot in 0..3 {
        let dir = root.store(&format!("pressure-owner-{slot}"))?;
        let mut command = root.owner(&dir, 0);
        command
            .env("TOKIO_WORKER_THREADS", "2")
            .env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_LARGE_INVENTORY", "1")
            .env("FORGE_MAX_BYTES", (64 << 20).to_string())
            .env("FORGE_MAX_PARTS", "4096")
            .env("FORGE_MAX_OBJECTS", "32");
        owners.push(root.start(command, START)?);
    }
    let ports = std::array::from_fn(|slot| owners[slot].ready.address.port());
    let config = root.path().join("large.conf");
    let init = process::output(
        operator("quorum-init-large")
            .arg(&config)
            .args([triple(endpoints), triple(ports)]),
        START,
        CAPTURE,
    )?;
    assert!(init.status.success() && init.stdout.is_empty(), "{init:?}");
    let bootstrap = fs::read(&config)?;
    let status = json_output(operator("quorum-status").arg(&config))?;
    assert_eq!(status["state"], "active");
    assert_eq!(status["generation"], 1);
    assert_eq!(status["acks"], 2);
    let revision = number(&status["revision"]);

    let spool_a = root.store("pressure-a")?.canonicalize()?;
    let spool_b = root.store("pressure-b")?.canonicalize()?;
    let mut first = launch_router(&root, &config, &spool_a, 0)?;
    let mut second = launch_router(&root, &config, &spool_b, 0)?;
    let address_a = first.ready.address;
    let address_b = second.ready.address;
    let a = connect(address_a).await?;
    let b = connect(address_b).await?;
    let ledger = Ledger::new(endpoints);

    let path = blob_path();
    let (hash, size) = path
        .strip_prefix("blobs/")
        .unwrap()
        .split_once('/')
        .unwrap();
    assert_eq!(size.parse::<usize>()?, SIZE);
    let artifact = Digest {
        hash: hash.into(),
        size_bytes: SIZE as i64,
    };
    upload(address_a, &path).await?;
    let receipts = ledger.receipts();
    assert_eq!(receipts.len(), 1);
    let mut keys: Vec<_> = (0..LIMIT)
        .map(|index| rpc::digest(format!("large-pressure-action-{index:02}").as_bytes()))
        .collect();
    keys.sort_unstable_by(|a, b| a.hash.cmp(&b.hash));
    let fresh = rpc::digest(b"replacement after large action byte pressure");
    assert!(!keys.contains(&fresh));

    // Oldest birth is deliberately the second key in scan order.
    let victim = result(Some(&artifact), 1);
    let survivor = result(Some(&artifact), 0);
    publish(&a, &keys[1], &victim).await?;
    publish(&a, &keys[0], &survivor).await?;
    for (index, key) in keys.iter().enumerate().take(BELOW_HIGH).skip(2) {
        publish(&a, key, &result(None, index)).await?;
    }
    let before = pressure(&config, revision, "preview", "idle", BELOW_HIGH)?;
    let idle = pressure(&config, revision, "once", "idle", BELOW_HIGH)?;
    assert_eq!(idle["usage_revision"], before["usage_revision"]);
    assert_eq!(
        ledger.usage(),
        [1, BELOW_HIGH as u64, (BELOW_HIGH * MIB) as u64]
    );

    publish(&a, &keys[BELOW_HIGH], &result(None, BELOW_HIGH)).await?;
    let (cut, expected) = expected_candidate(&config, &keys, revision)?;
    let previews = pressure(&config, revision, "preview", "candidate", FIRST_HIGH)?;
    assert_candidate(&previews, &expected);
    assert_eq!(number(&previews["usage_revision"]), cut);
    assert!(cut > number(&idle["usage_revision"]));
    assert_eq!(
        pressure(&config, revision, "preview", "candidate", FIRST_HIGH)?,
        previews
    );
    assert_eq!(
        expected_candidate(&config, &keys, revision)?,
        (cut, expected.clone())
    );
    assert_eq!(
        ledger.usage(),
        [1, FIRST_HIGH as u64, (FIRST_HIGH * MIB) as u64]
    );

    for (index, key) in keys.iter().enumerate().skip(FIRST_HIGH) {
        publish(&a, key, &result(None, index)).await?;
    }
    let refused = update(&b, &fresh, &result(None, LIMIT))
        .await
        .expect_err("distinct action should exceed the exact byte cap");
    assert_eq!(refused.code(), Code::ResourceExhausted);
    rpc::expect_code(get(&b, &fresh).await, Code::NotFound)?;
    let held = get(&a, &keys[1]).await?;
    assert!(held == victim, "wrong action acquired before retirement");

    let (full_cut, full_candidate) = expected_candidate(&config, &keys, revision)?;
    assert_eq!(full_candidate, expected);
    let full = pressure(&config, revision, "preview", "candidate", LIMIT)?;
    assert_candidate(&full, &expected);
    assert_eq!(number(&full["usage_revision"]), full_cut);
    let retired = pressure(&config, revision, "once", "retired", LIMIT)?;
    assert_candidate(&retired, &expected);
    assert_eq!(retired["usage_revision"], full["usage_revision"]);
    assert_eq!(
        ledger.usage(),
        [1, (LIMIT - 1) as u64, ((LIMIT - 1) * MIB) as u64]
    );
    assert_eq!(ledger.receipts(), receipts);
    rpc::expect_code(get(&b, &keys[1]).await, Code::NotFound)?;
    // The delayed client uses the digest from its pre-retirement action,
    // after the opposite ingress already proves that action is gone.
    download_held(address_b, held, &path).await?;
    let still_present = get(&b, &keys[0]).await?;
    assert!(still_present == survivor);
    download_held(address_b, still_present, &path).await?;

    let replacement = result(Some(&artifact), LIMIT);
    publish(&b, &fresh, &replacement).await?;
    assert_eq!(ledger.usage(), [1, LIMIT as u64, (LIMIT * MIB) as u64]);
    assert_eq!(ledger.receipts(), receipts);
    assert!(get(&a, &fresh).await? == replacement);

    drop((a, b));
    assert!(first.terminate(START)?.status.success());
    assert!(second.terminate(START)?.status.success());
    first = launch_router(&root, &config, &spool_a, address_a.port())?;
    second = launch_router(&root, &config, &spool_b, address_b.port())?;
    assert_eq!(first.ready.address, address_a);
    assert_eq!(second.ready.address, address_b);
    let cold_a = connect(address_a).await?;
    let cold_b = connect(address_b).await?;
    rpc::expect_code(get(&cold_a, &keys[1]).await, Code::NotFound)?;
    let held_for_watch = get(&cold_a, &keys[0]).await?;
    assert!(held_for_watch == survivor);
    let cold = get(&cold_b, &fresh).await?;
    assert!(cold == replacement);
    download_held(address_b, cold, &path).await?;
    for owner in &owners {
        read(owner.ready.address, &path).await?;
    }
    assert_eq!(ledger.usage(), [1, LIMIT as u64, (LIMIT * MIB) as u64]);
    assert_eq!(ledger.receipts(), receipts);
    assert_eq!(fs::read(&config)?, bootstrap);

    watch::exercise(
        &root,
        &config,
        revision,
        &ledger,
        &keys,
        address_b,
        (held_for_watch, &path),
    )
    .await?;

    assert!(first.terminate(START)?.status.success());
    assert!(second.terminate(START)?.status.success());
    for mut owner in owners {
        assert!(owner.terminate(START)?.status.success());
    }
    for voter in voters {
        voter.kill().await;
    }
    Ok(())
}

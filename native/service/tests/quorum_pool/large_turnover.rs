//! Disposable shared-large receipt withdrawal with real voters and routers.
#[path = "large_turnover/small_refill.rs"]
mod small_refill;
#[path = "large_turnover/sweep.rs"]
mod sweep;
#[path = "large_turnover/sweep_fences.rs"]
mod sweep_fences;

use crate::large_voters as voters;

use super::{
    CAPTURE, Result, START, TestRoot, api, process, refusal, rpc, service, triple,
    wire::google::bytestream as bs,
};
use api::{ActionResult, Digest, action_cache_client::ActionCacheClient};
use bs::byte_stream_client::ByteStreamClient;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    fs,
    net::SocketAddrV4,
    path::Path,
    process::Command,
    time::{Duration, Instant},
};
use tokio::time::timeout;
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use voters::Voters;

const SIZE: usize = (16 << 20) + 37;
const FRAME: usize = 32 << 10;
const RPC: Duration = Duration::from_secs(30);
const GRACE: Duration = Duration::from_secs(60);
const RETIRE_LIMIT: Duration = Duration::from_secs(85);

fn operator(verb: &str) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2");
    command
}

fn turnover(config: &Path, op: &str) -> Command {
    let mut command = operator("quorum-large-turnover");
    command.arg(op).arg(config);
    command
}

fn mutation(config: &Path, op: &str, revision: i64) -> Command {
    let mut command = turnover(config, op);
    command.arg("1").arg(revision.to_string());
    command
}

fn run(command: &mut Command, limit: Duration) -> Result<Vec<u8>> {
    let output = process::output(command, limit, CAPTURE)?;
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "{command:?}: {output:?}"
    );
    Ok(output.stdout)
}

fn report(command: &mut Command) -> Result<Value> {
    Ok(serde_json::from_slice(&run(command, START)?)?)
}

fn status(config: &Path, ports: [u16; 3], objects: usize, serial: u64, mark: Value) -> Result<i64> {
    let state = report(operator("quorum-status").arg(config))?;
    assert_eq!(state["state"], "active");
    assert_eq!(state["generation"], 1);
    assert_eq!(state["groups"], json!([ports]));
    assert_eq!(state["acks"], 2);
    assert_eq!(state["objects"], objects);
    assert_eq!(state["actions"], 1);
    assert_eq!(state["repairs"], 0);
    if serial == 0 {
        assert!(state.get("receipt_serial").is_none());
        assert!(state.get("retirement_grace_seconds").is_none());
    } else {
        assert_eq!(state["receipt_serial"], serial);
        assert_eq!(state["retirement_grace_seconds"], GRACE.as_secs());
        assert_eq!(state["marked_receipts"], mark);
    }
    Ok(state["revision"].as_i64().filter(|&rev| rev > 0).unwrap())
}

fn receipts(config: &Path, revision: i64) -> Result<Vec<Value>> {
    let page = report(
        operator("quorum-inventory")
            .arg(config)
            .args(["receipts", "4", "-"]),
    )?;
    assert_eq!(page["schema"], "forge-quorum-inventory-v1");
    assert_eq!(page["kind"], "receipts");
    assert_eq!(page["generation"], 1);
    assert_eq!(page["placement_revision"], revision);
    assert_eq!(page["remaining"], 0);
    assert!(page["next_cursor"].is_null());
    Ok(page["entries"].as_array().unwrap().clone())
}

fn receipt<'a>(rows: &'a [Value], digest: &Digest) -> &'a Value {
    let mut matches = rows.iter().filter(|row| row["sha256"] == digest.hash);
    let row = matches.next().expect("matching receipt");
    assert!(matches.next().is_none(), "duplicate digest");
    assert_eq!(row["size"], digest.size_bytes.to_string());
    assert!(
        row["mod_revision"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap()
            > 0
    );
    row
}

fn mark(config: &Path, revision: i64, row: &Value) -> Result<()> {
    assert_eq!(
        run(
            mutation(config, "mark", revision)
                .args(["sha256", "size", "mod_revision"].map(|field| row[field].as_str().unwrap())),
            START
        )?,
        b"marked=1\n"
    );
    Ok(())
}

fn block(tag: u8, offset: usize, len: usize) -> Vec<u8> {
    (offset..offset + len)
        .map(|i| (i ^ (i >> 11) ^ (i >> 19)) as u8 ^ tag)
        .collect()
}

fn large(tag: u8) -> Digest {
    let mut hash = Sha256::new();
    for offset in (0..SIZE).step_by(FRAME) {
        hash.update(block(tag, offset, FRAME.min(SIZE - offset)));
    }
    Digest {
        hash: format!("{:x}", hash.finalize()),
        size_bytes: SIZE as i64,
    }
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}

async fn channel(addr: SocketAddrV4) -> Result<Channel> {
    Ok(timeout(
        START,
        Endpoint::from_shared(format!("http://{addr}"))?
            .connect_timeout(START)
            .timeout(RPC)
            .connect(),
    )
    .await??)
}

async fn write(channel: &Channel, digest: &Digest, tag: u8, attempt: &str) -> Result<()> {
    let resource = format!("uploads/{attempt}/blobs/{}/{}", digest.hash, SIZE);
    let frames = (0..SIZE).step_by(FRAME).map(move |offset| {
        let data = block(tag, offset, FRAME.min(SIZE - offset));
        bs::WriteRequest {
            resource_name: if offset == 0 {
                resource.clone()
            } else {
                String::new()
            },
            write_offset: offset as i64,
            finish_write: offset + data.len() == SIZE,
            data,
        }
    });
    let written = rpc::rpc_deadline(
        RPC,
        ByteStreamClient::new(channel.clone()).write(request(tokio_stream::iter(frames))),
    )
    .await?
    .into_inner();
    assert_eq!(written.committed_size, SIZE as i64);
    Ok(())
}

async fn read(channel: &Channel, digest: &Digest, tag: Option<u8>) -> Result<()> {
    timeout(RPC, async {
        let call = ByteStreamClient::new(channel.clone())
            .max_decoding_message_size((64 << 10) + 128)
            .read(request(bs::ReadRequest {
                resource_name: format!("blobs/{}/{}", digest.hash, digest.size_bytes),
                ..Default::default()
            }))
            .await;
        let Some(tag) = tag else {
            return match call {
                Err(error) => rpc::expect_code::<()>(Err(error), Code::NotFound),
                Ok(reply) => rpc::expect_code(reply.into_inner().message().await, Code::NotFound),
            };
        };
        let mut data = call?.into_inner();
        let mut offset = 0;
        while let Some(frame) = data.message().await? {
            let len = frame.data.len();
            assert!((1..=64 << 10).contains(&len) && len <= SIZE - offset);
            assert_eq!(frame.data, block(tag, offset, len), "frame at {offset}");
            offset += len;
        }
        assert_eq!(offset, SIZE, "truncated ByteStream read");
        Ok(())
    })
    .await?
}

async fn action(channel: &Channel, key: &Digest) -> std::result::Result<ActionResult, Status> {
    Ok(rpc::rpc_deadline(
        RPC,
        ActionCacheClient::new(channel.clone()).get_action_result(request(
            api::GetActionResultRequest {
                action_digest: Some(key.clone()),
                digest_function: 1,
                ..Default::default()
            },
        )),
    )
    .await?
    .into_inner())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux, 768 MiB disposable TMPDIR, and a 60s grace"]
async fn large_protected_turnover_withdraws_receipt_without_deleting_owner_data() -> Result<()> {
    timeout(Duration::from_secs(210), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let slack = rustix::fs::statvfs(root.path())?;
    assert!(slack.f_bavail.saturating_mul(slack.f_frsize) >= 768 << 20);
    let voters = Voters::start(&root).await?;
    let mut owners = Vec::new();
    for slot in 0..3 {
        let mut command = root.owner(&root.store(&format!("owner-{slot}"))?, 0);
        command
            .env("TOKIO_WORKER_THREADS", "2")
            .env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_LARGE_INVENTORY", "1")
            .env("FORGE_MAX_BYTES", (64 << 20).to_string())
            .env("FORGE_MAX_PARTS", "4096");
        owners.push(root.start(command, START)?);
    }
    let ports = std::array::from_fn(|slot| owners[slot].ready.address.port());
    let config = root.path().join("large.conf");
    assert!(
        run(
            operator("quorum-init-large")
                .arg(&config)
                .args([voters.ports(), triple(ports)]),
            START,
        )?
        .is_empty()
    );
    let bootstrap = fs::read(&config)?;
    let mut routers = Vec::new();
    for slot in 0..2 {
        let mut command = operator("quorum-router");
        command.arg(&config).arg("0").env(
            "FORGE_CLUSTER_SPOOL_DIR",
            root.store(&format!("router-spool-{slot}"))?
                .canonicalize()?,
        );
        routers.push(root.start(command, START)?);
    }
    let a = channel(routers[0].ready.address).await?;
    let b = channel(routers[1].ready.address).await?;
    let live = large(7);
    let orphan = large(19);
    write(&a, &live, 7, "live").await?;
    write(&a, &orphan, 19, "orphan").await?;
    let small = rpc::Blob::new(b"live action log".to_vec());
    rpc::Client::connect(&routers[0])
        .await?
        .put(&[&small])
        .await?;
    let key = rpc::digest(b"live mixed-size action");
    let result = ActionResult {
        output_files: vec![api::OutputFile {
            path: "live.bin".into(),
            digest: Some(live.clone()),
            ..Default::default()
        }],
        stdout_digest: Some(small.digest.clone()),
        ..Default::default()
    };
    let written = rpc::rpc_deadline(
        RPC,
        ActionCacheClient::new(a.clone()).update_action_result(request(
            api::UpdateActionResultRequest {
                action_digest: Some(key.clone()),
                action_result: Some(result.clone()),
                digest_function: 1,
                ..Default::default()
            },
        )),
    )
    .await?
    .into_inner();
    assert_eq!(written, result);
    assert_eq!(action(&b, &key).await?, result);
    read(&b, &orphan, Some(19)).await?;

    let base = status(&config, ports, 3, 0, Value::Null)?;
    let initial = receipts(&config, base)?;
    assert_eq!(initial.len(), 3);
    let live_row = receipt(&initial, &live);
    let orphan_row = receipt(&initial, &orphan);
    receipt(&initial, &small.digest);
    assert_eq!(
        run(&mut mutation(&config, "protect", base), START)?,
        b"protected grace_seconds=60\n"
    );
    let enabled = status(&config, ports, 3, 1, json!([]))?;
    assert!(enabled > base);
    let raw: Value = serde_json::from_slice(&voters.snapshot()?)?;
    let route = raw["kvs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["key"] == "L2ZvcmdlL3YxL2NvbmZpZw==")
        .expect("CONFIG row");
    assert_eq!(route["mod_revision"], enabled);
    // Base64 of the complete 24-byte forge-catalog-routes-v5 NUL magic.
    assert!(
        route["value"]
            .as_str()
            .unwrap()
            .starts_with("Zm9yZ2UtY2F0YWxvZy1yb3V0ZXMtdjUA")
    );

    let plan = report(turnover(&config, "plan").arg("4"))?;
    assert_eq!(plan["schema"], "forge-quorum-turnover-plan-v1");
    assert_eq!(plan["generation"], 1);
    assert_eq!(plan["placement_revision"], enabled);
    assert_eq!(plan["pressure"]["referenced"], 2);
    assert_eq!(plan["pressure"]["repair_excluded"], 0);
    assert_eq!(plan["pressure"]["eligible_rows"], 1);
    assert_eq!(
        plan["entries"],
        json!([{
            "sha256": orphan_row["sha256"], "size": orphan_row["size"],
            "created_revision": orphan_row["mod_revision"], "group": 0, "ports": ports,
        }])
    );

    // A manually marked dependency suppresses action hits on both existing
    // routers even though CAS can still serve its exact bytes. Cancel it.
    mark(&config, enabled, live_row)?;
    let marked_live = status(&config, ports, 3, 2, json!([live_row]))?;
    assert!(marked_live > enabled);
    for router in [&a, &b] {
        rpc::expect_code(action(router, &key).await, Code::NotFound)?;
    }
    read(&b, &live, Some(7)).await?;
    assert_eq!(
        run(&mut mutation(&config, "cancel", marked_live), START)?,
        b"cancelled\n"
    );
    let cancelled = status(&config, ports, 3, 3, json!([]))?;
    assert!(cancelled > marked_live);
    assert_eq!(receipts(&config, cancelled)?, initial);
    assert_eq!(action(&b, &key).await?, result);

    mark(&config, cancelled, orphan_row)?;
    let marked = status(&config, ports, 3, 4, json!([orphan_row]))?;
    assert!(marked > cancelled);
    let stale = refusal(&mut mutation(&config, "retire", cancelled));
    assert!(stale.contains("CONFIG revision"), "{stale}");
    assert_eq!(status(&config, ports, 3, 4, json!([orphan_row]))?, marked);
    read(&a, &orphan, Some(19)).await?;

    let start = Instant::now();
    assert_eq!(
        run(&mut mutation(&config, "retire", marked), RETIRE_LIMIT)?,
        b"retired=1\n"
    );
    assert!(
        start.elapsed() >= GRACE,
        "retire skipped the protected grace"
    );
    let retired = status(&config, ports, 2, 5, json!([]))?;
    assert!(retired > marked);
    let survivors: Vec<_> = initial
        .iter()
        .filter(|row| *row != orphan_row)
        .cloned()
        .collect();
    assert_eq!(receipts(&config, retired)?, survivors);
    for router in [&a, &b] {
        read(router, &orphan, None).await?;
        assert_eq!(action(router, &key).await?, result);
    }
    for owner in &owners {
        read(&channel(owner.ready.address).await?, &orphan, Some(19)).await?;
    }

    write(&a, &orphan, 19, "replay").await?;
    assert_eq!(status(&config, ports, 3, 5, json!([]))?, retired);
    let republished = receipts(&config, retired)?;
    assert_eq!(republished.len(), 3);
    let replayed = receipt(&republished, &orphan);
    assert!(replayed["mod_revision"].as_str().unwrap().parse::<i64>()? > retired);
    assert_eq!(
        republished
            .iter()
            .filter(|row| *row != replayed)
            .collect::<Vec<_>>(),
        survivors.iter().collect::<Vec<_>>()
    );
    read(&b, &orphan, Some(19)).await?;
    assert_eq!(fs::read(&config)?, bootstrap);

    for mut process in routers.into_iter().chain(owners) {
        assert!(process.terminate(START)?.status.success());
    }
    voters.stop().await;
    Ok(())
}

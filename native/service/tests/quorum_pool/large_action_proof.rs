//! Shared-large ActionCache owner proofs with real voters and real payload reads.
#[path = "nearby_large.rs"]
mod nearby_large;

use super::{
    CALL, CAPTURE, LivePool, Process, RPC, Result, SIZE, SPOOL, START, TestRoot, Value, api,
    blob_path, check_receipt, connect, fs, pool_command, process, read, reserve, service, timeout,
    triple, upload, voters,
};
use crate::{rpc, support::Service};
use api::{ActionResult, Digest, action_cache_client::ActionCacheClient};
use serde_json::json;
use std::{io::ErrorKind, net::SocketAddr, path::Path, process::Command, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use tonic::{Code, Request, Status, transport::Channel};

#[path = "degraded_action.rs"]
mod degraded_action;
#[path = "degraded_pool.rs"]
mod degraded_pool;

const VERIFY: &str = "FORGE_LOCAL_VERIFY";
const LOST: usize = 0;

fn owner(root: &TestRoot, dir: &Path, port: u16, reopen: bool) -> Result<Service> {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env("FORGE_INVENTORY_PORT", "0")
        .env(VERIFY, "1");
    if reopen {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    Ok(root.start(command, START)?)
}

fn catalog(verb: &str, config: &Path) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2").arg(config);
    command
}

fn router(root: &TestRoot, config: &Path, port: u16, spool: &Path) -> Result<Service> {
    let mut command = catalog("quorum-router", config);
    command
        .arg(port.to_string())
        .env(SPOOL, spool)
        .env("FORGE_INVENTORY_PORT", "0")
        .env(VERIFY, "1");
    Ok(root.start(command, START)?)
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

async fn put(
    channel: &Channel,
    key: &Digest,
    result: &ActionResult,
) -> std::result::Result<ActionResult, Status> {
    let mut request = Request::new(api::UpdateActionResultRequest {
        action_digest: Some(key.clone()),
        action_result: Some(result.clone()),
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

async fn metrics(service: &Service) -> Result<String> {
    let address = service.ready.inventory.expect("test metrics listener");
    let text = timeout(CALL, async {
        let mut socket = TcpStream::connect(address).await?;
        let request =
            format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");
        socket.write_all(request.as_bytes()).await?;
        let mut text = String::new();
        socket
            .take((32 << 10) + 1)
            .read_to_string(&mut text)
            .await?;
        Ok::<_, std::io::Error>(text)
    })
    .await??;
    assert!(text.len() <= 32 << 10 && text.starts_with("HTTP/1.1 200 "));
    Ok(text)
}

fn counter(text: &str, row: &str) -> Result<u64> {
    let mut rows = text.lines().filter_map(|line| line.strip_prefix(row));
    let count = rows
        .next()
        .unwrap_or_else(|| panic!("missing {row}"))
        .parse()?;
    assert!(rows.next().is_none(), "duplicate {row}");
    Ok(count)
}

async fn stream_reads<const N: usize>(owners: [&Service; N]) -> Result<[u64; N]> {
    let mut counts = [0; N];
    for (count, owner) in counts.iter_mut().zip(owners) {
        *count = counter(
            &metrics(owner).await?,
            r#"forge_cache_bytestream_reads_total{role="origin"} "#,
        )?;
    }
    Ok(counts)
}

async fn selected(service: &Service) -> Result<u64> {
    let text = metrics(service).await?;
    (0..3)
        .map(|slot| {
            counter(
                &text,
                &format!(r#"forge_mirror_read_selected_items_total{{group="0",peer="{slot}"}} "#),
            )
        })
        .sum()
}

fn status(config: &Path, ports: [u16; 3]) -> Result<Value> {
    let output = process::output(&mut catalog("quorum-status", config), START, CAPTURE)?;
    assert!(output.status.success(), "{output:?}");
    let status: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(status["state"], "active");
    assert_eq!(status["generation"], 1);
    assert_eq!(status["acks"], 2);
    assert_eq!(status["groups"], json!([ports]));
    assert_eq!(status["objects"], 1);
    assert_eq!(status["actions"], 1);
    assert_eq!(status["repairs"], 0);
    assert!(
        status["revision"]
            .as_i64()
            .is_some_and(|revision| revision > 0)
    );
    Ok(status)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux and 768 MiB of disposable TMPDIR space"]
async fn shared_large_action_hits_use_owner_proofs_during_one_owner_loss() -> Result<()> {
    timeout(Duration::from_secs(180), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let space = rustix::fs::statvfs(root.path())?;
    assert!(space.f_bavail.saturating_mul(space.f_frsize) >= 768 << 20);
    let (endpoints, voters) = voters(&root).await;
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
    let config = root.path().join("large.conf");
    let init = process::output(
        catalog("quorum-init-large", &config).args([triple(endpoints), triple(ports)]),
        START,
        CAPTURE,
    )?;
    assert!(init.status.success() && init.stdout.is_empty(), "{init:?}");
    let bootstrap = fs::read(&config)?;

    let scratch = root.store("pool-spool")?.canonicalize()?;
    let slots = ["worker-0", "worker-1"].map(|name| scratch.join(name));
    for slot in &slots {
        fs::create_dir(slot)?;
    }
    let SocketAddr::V4(pool_address) = reserve().local_addr()? else {
        unreachable!()
    };
    let pool = LivePool::launch(
        &root.store("pool-logs")?,
        pool_command(&config, pool_address)
            .env(SPOOL, &scratch)
            .env(VERIFY, "1"),
        pool_address,
    )
    .await;
    let spool = root.store("router-spool")?.canonicalize()?;
    let mut router_process = router(&root, &config, 0, &spool)?;
    let router_address = router_process.ready.address;
    let standalone = connect(router_address).await?;
    let pooled = connect(pool_address).await?;

    let blob = blob_path();
    let (_, digest) = blob.split_once('/').unwrap();
    let (hash, size) = digest.split_once('/').unwrap();
    assert_eq!(size.parse::<usize>()?, SIZE);
    let key = rpc::digest(b"shared large owner proof action");
    let result = ActionResult {
        output_files: vec![api::OutputFile {
            path: "result.bin".into(),
            digest: Some(Digest {
                hash: hash.into(),
                size_bytes: SIZE as i64,
            }),
            ..Default::default()
        }],
        ..Default::default()
    };
    upload(pool_address, &blob).await?;
    check_receipt(&config, &blob)?;

    let before = stream_reads(owners.each_ref()).await?;
    assert_eq!(put(&pooled, &key, &result).await?, result);
    let published = stream_reads(owners.each_ref()).await?;
    assert_eq!(
        published,
        before.map(|reads| reads + 1),
        "publication must stream from all pins"
    );
    let proofs = selected(&router_process).await?;
    assert_eq!(get(&standalone, &key).await?, result);
    assert_eq!(selected(&router_process).await?, proofs + 1);
    // A fresh connection while one worker is paused proves both inherited
    // listeners serve owner-local lookups, independently of TCP selection.
    for pid in pool.workers() {
        let worker = Process::open(pid)?;
        let _paused = worker.pause(CALL).await;
        assert_eq!(get(&connect(pool_address).await?, &key).await?, result);
    }
    assert_eq!(
        stream_reads(owners.each_ref()).await?,
        published,
        "action hits must not stream payload"
    );
    let admitted = status(&config, ports)?;

    let lost_address = owners[LOST].ready.address;
    assert!(owners[LOST].terminate(START)?.status.success());
    assert_eq!(
        timeout(CALL, TcpStream::connect(lost_address))
            .await?
            .expect_err("stopped owner still accepts connections")
            .kind(),
        ErrorKind::ConnectionRefused
    );
    drop(standalone);
    assert!(router_process.terminate(START)?.status.success());
    router_process = router(&root, &config, router_address.port(), &spool)?;
    assert_eq!(router_process.ready.address, router_address);
    let standalone = connect(router_address).await?;

    let survivors = [&owners[1], &owners[2]];
    let before = stream_reads(survivors).await?;
    let proofs = selected(&router_process).await?;
    for channel in [&pooled, &standalone] {
        assert_eq!(get(channel, &key).await?, result);
    }
    assert_eq!(selected(&router_process).await?, proofs + 1);
    assert_eq!(
        stream_reads(survivors).await?,
        before,
        "degraded hits must use compact proofs"
    );

    // A new ByteStream request still has to fetch and deliver every byte.
    read(router_address, &blob).await?;
    let after = stream_reads(survivors).await?;
    assert!(after[0] >= before[0] && after[1] >= before[1]);
    assert_eq!((after[0] - before[0]) + (after[1] - before[1]), 1);

    let changed = ActionResult {
        exit_code: 7,
        ..result.clone()
    };
    rpc::expect_code(put(&pooled, &key, &changed).await, Code::Unavailable)?;
    let after_refusal = stream_reads(survivors).await?;
    assert_eq!(get(&standalone, &key).await?, result);
    assert_eq!(stream_reads(survivors).await?, after_refusal);
    assert_eq!(
        status(&config, ports)?,
        admitted,
        "refused update changed catalog state"
    );

    owners[LOST] = owner(&root, &dirs[LOST], lost_address.port(), true)?;
    assert_eq!(owners[LOST].ready.address, lost_address);
    let before = stream_reads(owners.each_ref()).await?;
    assert_eq!(put(&standalone, &key, &changed).await?, changed);
    let published = stream_reads(owners.each_ref()).await?;
    assert_eq!(
        published,
        before.map(|reads| reads + 1),
        "restored pin must stream on publication"
    );
    assert_eq!(get(&pooled, &key).await?, changed);
    assert_eq!(stream_reads(owners.each_ref()).await?, published);
    assert_eq!(status(&config, ports)?, admitted);
    check_receipt(&config, &blob)?;
    assert_eq!(fs::read(&config)?, bootstrap);

    drop((pooled, standalone));
    pool.process.stop().await;
    assert!(router_process.terminate(START)?.status.success());
    for slot in slots.iter().chain(std::iter::once(&spool)) {
        assert!(
            slot.read_dir()?.next().is_none(),
            "named scratch left at {slot:?}"
        );
        fs::File::open(slot)?.try_lock()?;
    }
    for mut owner in owners {
        assert!(owner.terminate(START)?.status.success());
    }
    for voter in voters {
        voter.kill().await;
    }
    Ok(())
}

//! A fresh four-group mixed run with one real owner restart.

#[allow(dead_code)]
#[path = "../growth-load/process.rs"]
mod process;

use super::{Node, OWNER_LIMIT, Result, api, local, start, workload};
use api::{GetCapabilitiesRequest, capabilities_client::CapabilitiesClient};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    net::SocketAddrV4,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{Instant, sleep, timeout},
};
use tonic::{Request, transport::Endpoint};

const GROUPS: usize = 4;
const MEMBERS: usize = 3;
const RETURNING_GROUP: usize = 0;
const RETURNING_MEMBER: usize = 2;
const SENTINEL_BYTES: usize = 32 << 10;
const POLL: Duration = Duration::from_millis(5);
// Four reader warmups, each with eight group 0 items.
const WARMUP_ITEM_CEILING: u64 = 4 * 8;
const REPAIR_LIMIT: Duration = Duration::from_secs(12);
const RPC: Duration = Duration::from_secs(4);

fn command(binary: &Path, root: &Path) -> Command {
    let mut cmd = local::Server::command(binary, root);
    cmd.env("FORGE_MAX_BYTES", OWNER_LIMIT.to_string())
        .env("FORGE_MAX_OBJECTS", "256")
        .env("FORGE_MAX_PARTS", "1024");
    cmd
}

async fn owner(
    binary: &Path,
    root: &Arc<local::TrialDir>,
    directory: &Path,
    slot: usize,
    port: u16,
) -> Result<Node> {
    let mut cmd = command(binary, &root.0);
    cmd.arg(directory).arg(port.to_string());
    let node = start(
        cmd,
        root,
        format!("owner-{}-{}", slot / MEMBERS, slot % MEMBERS),
    )
    .await?;
    if port != 0 && node.address.port() != port {
        return Err("restarted owner did not bind its enrolled port".into());
    }
    Ok(node)
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}

async fn identity(address: SocketAddrV4) -> Result<String> {
    timeout(RPC, async {
        let channel = Endpoint::from_shared(format!("http://{address}"))?
            .connect_timeout(RPC)
            .connect()
            .await?;
        let reply = CapabilitiesClient::new(channel)
            .max_decoding_message_size(4096)
            .get_capabilities(request(GetCapabilitiesRequest::default()))
            .await?;
        let headers = reply.metadata().get_all("x-forge-static-replica-v1");
        let mut values = headers.iter();
        let id = values
            .next()
            .ok_or("missing enrolled member identity")?
            .to_str()?;
        if values.next().is_some()
            || id.len() != 64
            || !id
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err("invalid enrolled member identity".into());
        }
        Ok(id.to_owned())
    })
    .await?
}

struct Sentinel {
    digest: api::Digest,
    bytes: Vec<u8>,
}

impl Sentinel {
    fn new() -> Result<Self> {
        let mut bytes = vec![0x61; SENTINEL_BYTES];
        for nonce in 0..64u32 {
            bytes[..4].copy_from_slice(&nonce.to_le_bytes());
            let hash = Sha256::digest(&bytes);
            if usize::from(hash[0]) % GROUPS == RETURNING_GROUP {
                let digest = api::Digest {
                    hash: format!("{hash:x}"),
                    size_bytes: SENTINEL_BYTES as i64,
                };
                return Ok(Self { digest, bytes });
            }
        }
        Err("could not select sentinel placement".into())
    }

    async fn upload(&self, address: SocketAddrV4) -> Result<()> {
        let mut client = workload::connect(address).await?;
        let result = timeout(
            RPC,
            client.batch_update_blobs(request(api::BatchUpdateBlobsRequest {
                digest_function: 1,
                requests: vec![api::batch_update_blobs_request::Request {
                    digest: Some(self.digest.clone()),
                    data: self.bytes.clone(),
                    compressor: 0,
                }],
                ..Default::default()
            })),
        )
        .await??
        .into_inner();
        let [item] = result.responses.as_slice() else {
            return Err("expected one sentinel upload result".into());
        };
        if item.digest.as_ref() != Some(&self.digest)
            || item.status.as_ref().is_some_and(|status| status.code != 0)
        {
            return Err("sentinel was not acknowledged".into());
        }
        Ok(())
    }

    async fn verify(&self, address: SocketAddrV4) -> Result<()> {
        let mut client = workload::connect(address).await?;
        let result = timeout(
            RPC,
            client.batch_read_blobs(request(api::BatchReadBlobsRequest {
                digest_function: 1,
                digests: vec![self.digest.clone()],
                ..Default::default()
            })),
        )
        .await??
        .into_inner();
        let [item] = result.responses.as_slice() else {
            return Err("expected one sentinel read result".into());
        };
        if item.digest.as_ref() != Some(&self.digest)
            || item.status.as_ref().is_some_and(|status| status.code != 0)
            || item.compressor != 0
            || item.data.as_ref() != self.bytes.as_slice()
        {
            return Err(format!("incorrect sentinel copy at {address}").into());
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Debt {
    group_entries: [u64; GROUPS],
    bytes: u64,
}

impl Debt {
    fn parse(value: &Value) -> Result<Self> {
        let groups = value["groups"].as_array().ok_or("missing repair groups")?;
        if value["version"] != 1 || value["generation"] != "1" || groups.len() != GROUPS {
            return Err("unexpected repair status generation or schema".into());
        }
        let mut group_entries = [0; GROUPS];
        let mut entries = 0u64;
        let mut bytes = 0u64;
        for (i, group) in groups.iter().enumerate() {
            if group["group"] != i {
                return Err("unexpected repair group order".into());
            }
            let count = group["entries"]
                .as_u64()
                .ok_or("missing repair entry count")?;
            let logical = group["logical_bytes"]
                .as_u64()
                .ok_or("missing repair byte count")?;
            if (count == 0) != (logical == 0) {
                return Err("inconsistent repair group counts".into());
            }
            group_entries[i] = count;
            entries = entries
                .checked_add(count)
                .ok_or("repair entry count overflow")?;
            bytes = bytes
                .checked_add(logical)
                .ok_or("repair byte count overflow")?;
        }
        if value["entries"] != entries || value["logical_bytes"] != bytes {
            return Err("inconsistent repair totals".into());
        }
        Ok(Self {
            group_entries,
            bytes,
        })
    }
}

async fn debt(binary: &Path, root: &Path, directory: &Path) -> Result<Debt> {
    timeout(RPC, async {
        loop {
            let mut cmd = command(binary, root);
            cmd.arg("repair-status").arg(directory);
            let mut child = process::Process::start(&mut cmd, root)?;
            match timeout(Duration::from_secs(2), child.wait()).await? {
                Ok(stdout) => return Debt::parse(&serde_json::from_str(&stdout)?),
                Err(error) if error.to_string().contains("repair status busy") => {
                    sleep(Duration::from_millis(100)).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
    })
    .await?
}

fn selected_items(body: &str) -> Result<u64> {
    let mut total = 0u64;
    for peer in 0..MEMBERS {
        let prefix = format!(
            "forge_mirror_read_selected_items_total{{group=\"{RETURNING_GROUP}\",peer=\"{peer}\"}} "
        );
        let mut matches = body.lines().filter_map(|line| line.strip_prefix(&prefix));
        let value = matches
            .next()
            .ok_or("missing returning group read counter")?
            .parse()?;
        if matches.next().is_some() {
            return Err("repeated returning group read counter".into());
        }
        total = total.checked_add(value).ok_or("read counter overflow")?;
    }
    Ok(total)
}

async fn reads(address: SocketAddrV4) -> Result<u64> {
    timeout(Duration::from_secs(2), async {
        const LIMIT: u64 = 16 << 10;
        let mut socket = TcpStream::connect(address).await?;
        socket
            .write_all(format!("GET /metrics HTTP/1.0\r\nHost: {address}\r\n\r\n").as_bytes())
            .await?;
        let mut bytes = Vec::new();
        socket.take(LIMIT + 1).read_to_end(&mut bytes).await?;
        if bytes.len() as u64 > LIMIT {
            return Err("restart metrics exceeded response limit".into());
        }
        let (head, body) = std::str::from_utf8(&bytes)?
            .split_once("\r\n\r\n")
            .ok_or("malformed restart metrics response")?;
        if head
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            != Some("200")
        {
            return Err("restart metrics request failed".into());
        }
        selected_items(body)
    })
    .await?
}

async fn wait_for_reads(address: SocketAddrV4, baseline: u64) -> Result<u64> {
    let trigger = baseline
        .checked_add(WARMUP_ITEM_CEILING)
        .ok_or("read trigger overflow")?;
    loop {
        let total = reads(address).await?;
        if total > trigger {
            return Ok(total);
        }
        if total < baseline {
            return Err("returning group read counter regressed".into());
        }
        sleep(POLL).await;
    }
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

async fn exercise(binary: &Path, quick: bool, parallel: bool) -> Result<()> {
    let binary_hash = local::binary_hash(binary)?;
    let host = local::machine();
    let root = Arc::new(local::TrialDir::new()?);
    let paths: [PathBuf; GROUPS * MEMBERS] =
        std::array::from_fn(|i| root.0.join(format!("owner-{i}")));
    let mut owners = Vec::with_capacity(paths.len());
    let mut ports = Vec::with_capacity(paths.len());
    for (slot, path) in paths.iter().enumerate() {
        fs::create_dir(path)?;
        let node = owner(binary, &root, path, slot, 0).await?;
        ports.push(node.address.port());
        owners.push(Some(node));
    }
    let actions = root.0.join("authority");
    fs::create_dir(&actions)?;
    let mut cmd = command(binary, &root.0);
    cmd.env("FORGE_CLUSTER_PARALLEL", if parallel { "1" } else { "0" })
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_INVENTORY_PORT", "0")
        .arg("cluster")
        .arg(&actions)
        .arg("0")
        .args(
            ports
                .as_chunks::<MEMBERS>()
                .0
                .iter()
                .map(|p| format!("{},{},{}", p[0], p[1], p[2])),
        );
    let (mut router, address, metrics) =
        local::Server::start(cmd, &root, Some(" inventory=")).await?;
    let metrics = metrics.ok_or("missing restart metrics listener")?;
    let slot = RETURNING_GROUP * MEMBERS + RETURNING_MEMBER;
    let mut stopped = owners[slot].take().unwrap();
    let id = identity(stopped.address).await?;
    stopped.server.running()?;
    stopped.server.stop().await?;
    let stopped_at = Instant::now();

    let sentinel = Sentinel::new()?;
    sentinel.upload(address).await?;
    let initial = debt(binary, &root.0, &actions).await?;
    let mut expected = [0; GROUPS];
    expected[RETURNING_GROUP] = 1;
    if initial.group_entries != expected || initial.bytes != SENTINEL_BYTES as u64 {
        return Err(format!("unexpected pre-restart debt {initial:?}").into());
    }
    let baseline = reads(metrics).await?;
    println!(
        "{}",
        json!({
            "type":"restart_schedule", "name":"forge-readwidth-restart-v1",
            "binarySha256":binary_hash, "host":host, "quick":quick, "parallel":parallel,
            "groups":GROUPS, "membersPerGroup":MEMBERS, "replicaAcks":2,
            "returningGroup":RETURNING_GROUP, "returningMember":RETURNING_MEMBER,
            "initialDebtByGroup":initial.group_entries, "sentinelBytes":SENTINEL_BYTES,
        "ownerByteLimit":OWNER_LIMIT, "warmupSelectedItemCeiling":WARMUP_ITEM_CEILING,
        })
    );

    let mixed_started = Instant::now();
    let mixed = async {
        let result = timeout(Duration::from_secs(20), super::mixed::run(address, quick)).await??;
        Ok::<_, Box<dyn std::error::Error>>((Instant::now(), result))
    };
    tokio::pin!(mixed);
    let trigger_reads = tokio::select! {
        observed = wait_for_reads(metrics, baseline) => observed?,
        result = &mut mixed => {
            let (_, result) = result?;
            println!("{}", json!({"type":"mixed", "profile":"restart", "parallel":parallel, "result":result}));
            return Err("mixed invocation finished before the restart trigger".into());
        }
    };
    let launched = Instant::now();
    let returning = async {
        let node = owner(binary, &root, &paths[slot], slot, ports[slot]).await?;
        let ready = Instant::now();
        let ready_reads = reads(metrics).await?;
        Ok::<_, Box<dyn std::error::Error>>((node, ready, ready_reads))
    };
    let ((returned, ready, ready_reads), (mixed_done, mixed_result)) =
        tokio::try_join!(biased; returning, &mut mixed)?;
    let mixed_passed = mixed_result["passed"] == true;
    println!(
        "{}",
        json!({"type":"mixed", "profile":"restart", "parallel":parallel, "result":mixed_result})
    );
    if ready_reads < trigger_reads || mixed_done <= launched {
        return Err("mixed invocation did not overlap a valid owner restart".into());
    }
    if identity(returned.address).await? != id {
        return Err("restarted owner identity did not match its enrollment".into());
    }
    owners[slot] = Some(returned);

    let (drained, final_debt) = timeout(REPAIR_LIMIT, async {
        loop {
            let snapshot = debt(binary, &root.0, &actions).await?;
            if snapshot.group_entries == [0; GROUPS] {
                return Ok::<_, Box<dyn std::error::Error>>((Instant::now(), snapshot));
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .map_err(|_| "restart repair did not drain")??;
    let group_start = RETURNING_GROUP * MEMBERS;
    for node in &owners[group_start..group_start + MEMBERS] {
        let node = node.as_ref().ok_or("missing sentinel verification owner")?;
        sentinel.verify(node.address).await?;
    }
    router.running()?;
    router.stop().await?;
    for mut node in owners.into_iter().flatten() {
        node.server.running()?;
        node.server.stop().await?;
    }
    let replicas = super::verdict::verify(&paths)?;
    println!(
        "{}",
        json!({
            "type":"restart", "passed":mixed_passed, "ownerOfflineBeforeMixedMs":ms(mixed_started-stopped_at),
            "mixedStartToRestartLaunchMs":ms(launched-mixed_started),
            "ownerStartToReadyMs":ms(ready-launched),
            "mixedAndStartupOverlapMs":ms(ready.min(mixed_done)-launched),
            "mixedStillRunningAtReady":mixed_done > ready,
            "groupSelectedItemsBetweenTriggerAndReadySample":ready_reads-trigger_reads,
            "readyToObservedEmptyDebtMs":ms(drained-ready),
            "mixedEndToObservedEmptyDebtMs":ms(drained-mixed_done),
            "verifiedSentinelCopies":MEMBERS, "finalDebtByGroup":final_debt.group_entries,
            "replicaVerification":replicas,
        })
    );
    if !mixed_passed {
        return Err("mixed restart traffic verification failed".into());
    }
    Ok(())
}

pub(super) async fn run(binary: &Path, quick: bool, parallel: bool) -> Result<()> {
    timeout(Duration::from_secs(52), exercise(binary, quick, parallel))
        .await
        .map_err(|_| "mixed restart fixture deadline exceeded")?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sentinel_has_exact_bytes_and_targets_the_returning_group() {
        let sentinel = Sentinel::new().unwrap();
        assert_eq!(sentinel.bytes.len(), SENTINEL_BYTES);
        let hash = Sha256::digest(&sentinel.bytes);
        assert_eq!(sentinel.digest.hash, format!("{hash:x}"));
        assert_eq!(usize::from(hash[0]) % GROUPS, RETURNING_GROUP);
    }

    #[test]
    fn restart_observers_reject_duplicate_counters_and_inconsistent_snapshots() {
        let body = concat!(
            "forge_mirror_read_selected_items_total{group=\"0\",peer=\"0\"} 1\n",
            "forge_mirror_read_selected_items_total{group=\"0\",peer=\"1\"} 5\n",
            "forge_mirror_read_selected_items_total{group=\"0\",peer=\"2\"} 3\n",
            "forge_mirror_read_selected_items_total{group=\"1\",peer=\"0\"} 19\n",
        );
        assert_eq!(selected_items(body).unwrap(), 9);
        assert!(selected_items(&format!("{body}{body}")).is_err());
        let groups: Vec<_> = (0..GROUPS)
            .map(|group| {
                let entries = usize::from(group == RETURNING_GROUP);
                json!({"group":group, "entries":entries, "logical_bytes":entries*SENTINEL_BYTES})
            })
            .collect();
        let mut report = json!({
            "version":1, "generation":"1", "groups":groups, "entries":1,
            "logical_bytes":SENTINEL_BYTES,
        });
        assert_eq!(Debt::parse(&report).unwrap().group_entries, [1, 0, 0, 0]);
        report["entries"] = json!(0);
        assert!(Debt::parse(&report).is_err());
    }
}

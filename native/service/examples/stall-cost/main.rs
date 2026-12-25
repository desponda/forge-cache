//! One connected slow owner and one unrelated healthy group on a single debt page.
#![forbid(unsafe_code)]

mod gate;
#[allow(dead_code)]
#[path = "../ram-load/local.rs"]
mod local;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use forge_service::store::Store;
use local::{Server, TrialDir};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use std::{
    env, fs,
    net::SocketAddrV4,
    path::Path,
    process::{Command, Stdio},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{Instant, sleep, timeout},
};
use tonic::{
    Code,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, Digest, FindMissingBlobsRequest,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
type Key = [u8; 32];
type Cas = ContentAddressableStorageClient<Channel>;
const SIZE: usize = 64 << 10;
const OBJECTS: usize = 16;
const HOLD: Duration = Duration::from_millis(1500);
const POLL: Duration = Duration::from_millis(10);
const RPC: Duration = Duration::from_secs(2);
const MAX_BYTES: u64 = 8 << 20;
const MAX_ROWS: u64 = 64;
const MAX_PARTS: u64 = 1024;

fn hash(bytes: &[u8]) -> Key {
    Sha256::digest(bytes).into()
}

struct Blob {
    bytes: Vec<u8>,
    key: Key,
    digest: Digest,
}

impl Blob {
    fn new(ordinal: u32) -> Self {
        let mut state = u64::from(ordinal) + 12345;
        let bytes: Vec<_> = (0..SIZE)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state >> 32) as u8
            })
            .collect();
        let hash = Sha256::digest(&bytes);
        Self {
            bytes,
            key: hash.into(),
            digest: Digest {
                hash: format!("{hash:x}"),
                size_bytes: SIZE as i64,
            },
        }
    }

    fn group(&self) -> usize {
        usize::from(self.key[0] & 1)
    }
}

fn fixture() -> Vec<Blob> {
    let mut pool: Vec<_> = (0..128).map(Blob::new).collect();
    pool.sort_unstable_by_key(|blob| blob.key);
    let mut chosen = Vec::new();
    for blob in pool {
        if blob.group() == chosen.len() % 2 {
            chosen.push(blob);
            if chosen.len() == OBJECTS {
                return chosen;
            }
        }
    }
    panic!("bounded fixture did not produce an alternating 16-key page")
}

fn open(path: &Path) -> Result<Store> {
    Ok(Store::open(path, MAX_BYTES, MAX_ROWS, MAX_PARTS)?)
}

fn command(binary: &Path, root: &Path) -> Command {
    let mut command = Server::command(binary, root);
    command
        .stderr(Stdio::null())
        .env("FORGE_MAX_BYTES", MAX_BYTES.to_string())
        .env("FORGE_MAX_OBJECTS", MAX_ROWS.to_string())
        .env("FORGE_MAX_PARTS", MAX_PARTS.to_string());
    command
}

fn seed_authority(path: &Path, ports: [u16; 6], ids: [Key; 6], blobs: &[Blob]) -> Result<()> {
    fs::create_dir(path)?;
    let [a, b, c, d, e, f] = ports;
    let layout = format!("forge-static-v1\n[[{a},{b},{c}],[{d},{e},{f}]]\n");
    let placement = format!("{layout}{:x}\n", Sha256::digest(layout.as_bytes()));
    let mut members = b"forge-members-v1\0".to_vec();
    members.extend(1u64.to_le_bytes());
    members.extend(ids.into_iter().flatten());
    let checksum = Sha256::new()
        .chain_update(placement.as_bytes())
        .chain_update(&members)
        .finalize();
    members.extend(checksum);
    fs::write(path.join("placement.v1"), placement)?;
    fs::write(path.join("members.v1"), &members)?;
    let mut authority = open(path)?;
    authority.accept_placement(1, hash(&members))?;
    let debt: Vec<_> = blobs.iter().map(|blob| (blob.key, SIZE as u64)).collect();
    authority.queue_repairs(&debt)?;
    assert_eq!(authority.pending_repairs(None)?, debt);
    Ok(())
}

async fn cas(address: SocketAddrV4) -> Result<Cas> {
    Ok(Cas::new(
        Endpoint::from_shared(format!("http://{address}"))?
            .connect_timeout(RPC)
            .timeout(RPC)
            .connect()
            .await?,
    ))
}

async fn first_copy(client: &mut Cas, healthy: &[Digest]) -> Result<Option<String>> {
    let reply = client
        .find_missing_blobs(FindMissingBlobsRequest {
            blob_digests: healthy.to_vec(),
            digest_function: 1,
            ..Default::default()
        })
        .await?
        .into_inner();
    let Some(digest) = healthy
        .iter()
        .find(|digest| !reply.missing_blob_digests.contains(digest))
    else {
        return Ok(None);
    };
    let read = client
        .batch_read_blobs(BatchReadBlobsRequest {
            digests: vec![digest.clone()],
            digest_function: 1,
            ..Default::default()
        })
        .await?
        .into_inner();
    let [item] = read.responses.as_slice() else {
        return Err("unexpected target read count".into());
    };
    assert_eq!(item.digest.as_ref(), Some(digest));
    assert_eq!(
        item.status
            .as_ref()
            .map_or(Code::Ok, |s| Code::from_i32(s.code)),
        Code::Ok
    );
    assert_eq!(item.data.len(), SIZE);
    assert_eq!(format!("{:x}", Sha256::digest(&item.data)), digest.hash);
    Ok(Some(digest.hash.clone()))
}

async fn completions(address: SocketAddrV4) -> Result<[u64; 2]> {
    timeout(RPC, async {
        let mut socket = TcpStream::connect(address).await?;
        socket
            .write_all(format!("GET /metrics HTTP/1.0\r\nHost: {address}\r\n\r\n").as_bytes())
            .await?;
        let mut response = String::new();
        socket
            .take((16 << 10) + 1)
            .read_to_string(&mut response)
            .await?;
        if response.len() > 16 << 10
            || !response.starts_with("HTTP/1.1 200 ") && !response.starts_with("HTTP/1.0 200 ")
        {
            return Err("invalid repair metrics response".into());
        }
        let mut counts = [0; 2];
        for (group, count) in counts.iter_mut().enumerate() {
            let prefix = format!("forge_mirror_repair_completions_total{{group=\"{group}\"}} ");
            *count = response
                .lines()
                .find_map(|line| line.strip_prefix(&prefix))
                .ok_or("missing committed repair metric")?
                .parse()?;
        }
        Ok(counts)
    })
    .await?
}

#[derive(Clone, Copy)]
struct Process {
    user: u64,
    system: u64,
    hwm: u64,
}

impl Process {
    fn capture(pid: u32) -> Result<Self> {
        let stat = fs::read_to_string(format!("/proc/{pid}/stat"))?;
        let mut ticks = stat
            .rsplit_once(')')
            .ok_or("invalid /proc stat")?
            .1
            .split_whitespace()
            .skip(11);
        let status = fs::read_to_string(format!("/proc/{pid}/status"))?;
        Ok(Self {
            user: ticks.next().ok_or("missing user ticks")?.parse()?,
            system: ticks.next().ok_or("missing system ticks")?.parse()?,
            hwm: status
                .lines()
                .find_map(|line| line.strip_prefix("VmHWM:"))
                .and_then(|line| line.split_whitespace().next())
                .ok_or("missing VmHWM")?
                .parse()?,
        })
    }
}

async fn trial(binary: &Path, blobs: &[Blob]) -> Result<serde_json::Value> {
    let root = Arc::new(TrialDir::new()?);
    let paths: [_; 6] = std::array::from_fn(|slot| root.0.join(format!("owner-{slot}")));
    let mut owners = Vec::with_capacity(6);
    let mut addresses = Vec::with_capacity(6);
    let mut ids = [[0; 32]; 6];
    for (slot, dir) in paths.iter().enumerate() {
        fs::create_dir(dir)?;
        let mut store = open(dir)?;
        ids[slot] = store.ensure_member_id()?;
        if slot % 3 != 2 {
            for blob in blobs.iter().filter(|blob| blob.group() == slot / 3) {
                store.put(blob.key, &blob.bytes)?;
            }
        } else {
            assert_eq!(store.inventory_summary()?.objects, 0);
        }
        drop(store);
        let mut launch = command(binary, &root.0);
        launch.arg(dir).arg("0");
        let (owner, address, _) = Server::start(launch, &root, None).await?;
        owners.push(owner);
        addresses.push(address);
    }

    let stalled = &blobs[0];
    let mut proxy = gate::Proxy::start(
        addresses[0],
        format!("blobs/{}/{SIZE}", stalled.digest.hash),
        ids[0].iter().map(|byte| format!("{byte:02x}")).collect(),
    )
    .await?;
    let mut ports = std::array::from_fn(|slot| addresses[slot].port());
    ports[0] = proxy.port();
    let authority = root.0.join("authority");
    seed_authority(&authority, ports, ids, blobs)?;
    let healthy: Vec<_> = blobs
        .iter()
        .filter(|blob| blob.group() == 1)
        .map(|blob| blob.digest.clone())
        .collect();
    let mut healthy_target = cas(addresses[5]).await?;
    let [a, b, c, d, e, f] = ports;
    let mut launch = command(binary, &root.0);
    launch
        .env("FORGE_INVENTORY_PORT", "0")
        .args(["cluster"])
        .arg(&authority)
        .arg("0")
        .args([format!("{a},{b},{c}"), format!("{d},{e},{f}")]);
    let started = Instant::now();
    let (router, _, metrics) = Server::start(launch, &root, Some(" inventory=")).await?;
    let metrics = metrics.ok_or("missing repair metrics endpoint")?;
    let before = Process::capture(router.pid())?;
    let gate_start = timeout(RPC, proxy.events.recv())
        .await?
        .ok_or("slow RPC never entered the gate")?;
    let mut first_verified = None;
    let mut first_retired = None;
    let mut final_counts;
    let mut observations = 0;
    let mut observed_release = None;
    loop {
        if first_verified.is_none()
            && let Some(key) = first_copy(&mut healthy_target, &healthy).await?
        {
            first_verified = Some((Instant::now(), key));
        }
        final_counts = completions(metrics).await?;
        observations += 1;
        assert!(
            final_counts
                .iter()
                .all(|&count| count <= (OBJECTS / 2) as u64)
        );
        if first_retired.is_none() && final_counts[1] > 0 {
            first_retired = Some(Instant::now());
        }
        if observed_release.is_none() {
            observed_release = proxy.events.try_recv().ok();
        }
        if final_counts == [(OBJECTS / 2) as u64; 2] {
            break;
        }
        sleep(POLL).await;
    }
    let finished = Instant::now();
    let gate_end = observed_release.ok_or("missing gate release")?;
    let held = gate_end.duration_since(gate_start);
    assert!(held >= HOLD);
    let (first_verified, key) = first_verified.ok_or("missing verified target copy")?;
    let first_retired = first_retired.ok_or("missing committed healthy completion")?;
    let after = Process::capture(router.pid())?;
    router.stop().await?;
    drop(proxy);
    for owner in owners {
        owner.stop().await?;
    }
    assert!(open(&authority)?.pending_repairs(None)?.is_empty());
    for (slot, path) in paths.iter().enumerate() {
        let store = open(path)?;
        assert_eq!(store.inventory_summary()?.objects, (OBJECTS / 2) as u64);
        assert_eq!(
            store.audit(None)?.parts,
            store.inventory_summary()?.cas_parts
        );
        for blob in blobs {
            let expected = (blob.group() == slot / 3).then_some(blob.bytes.as_slice());
            assert_eq!(
                store.get(blob.key, SIZE as u64)?.as_deref(),
                expected,
                "owner {slot}"
            );
        }
    }
    let stamp = |now: Instant| now.duration_since(gate_start).as_nanos();
    let mut trace = Sha256::new();
    for blob in blobs {
        trace.update(blob.key);
    }
    Ok(json!({
        "workload": "repair-stall-cost-v1", "fixture_sha256": format!("{:x}", trace.finalize()),
        "queued_objects": OBJECTS, "queued_bytes": OBJECTS * SIZE, "objects_per_group": OBJECTS / 2,
        "poll_interval_ms": POLL.as_millis(), "observations": observations,
        "gate_arrival_since_spawn_ns": gate_start.duration_since(started).as_nanos(),
        "gate_hold_ns": held.as_nanos(),
        "healthy_first_verified_copy_ns": stamp(first_verified), "first_healthy_digest": key,
        "healthy_first_committed_completion_ns": stamp(first_retired),
        "healthy_completion_during_gate": first_retired < gate_end,
        "drained_ns": stamp(finished), "committed_by_group": final_counts, "reopened_pending": 0,
        "router": {
            "user_ticks_from_readiness": after.user - before.user,
            "system_ticks_from_readiness": after.system - before.system,
            "observed_lifetime_hwm_kib": after.hwm,
        },
    }))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let mut args = env::args_os().skip(1);
    let service = fs::canonicalize(args.next().ok_or("usage: stall-cost SERVICE")?)?;
    if args.next().is_some() {
        return Err("usage: stall-cost SERVICE".into());
    }
    let report = timeout(Duration::from_secs(35), trial(&service, &fixture()))
        .await
        .map_err(|_| "stall-cost fixture deadline")??;
    println!("{report}");
    Ok(())
}

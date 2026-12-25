//! Paired cost of draining a known durable repair queue.
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "../ram-load/local.rs"]
mod local;
#[allow(dead_code)]
#[path = "../growth-load/process.rs"]
mod process;
#[allow(dead_code)]
#[path = "../verify-load/procfs.rs"]
mod procfs;
mod sample;

use forge_service::store::Store;
use local::{Server, TrialDir};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Arc,
    time::Duration,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    time::{Instant, sleep, timeout},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
type Key = [u8; 32];
const BYTES: usize = 4 << 20;
const MAX_BYTES: u64 = 96 << 20;
const MAX_OBJECTS: u64 = 32;
const MAX_PARTS: u64 = 8192;
const OBJECTS: usize = 16;
const SEED: u64 = 0xc6be_1042_7175_3fda;
const RUN_LIMIT: Duration = Duration::from_secs(60);
const DRAIN_LIMIT: Duration = Duration::from_secs(15);
const SAMPLE_INTERVAL: Duration = Duration::from_millis(1050);

fn key(bytes: &[u8]) -> Key {
    Sha256::digest(bytes).into()
}

struct Blob {
    bytes: Vec<u8>,
    key: Key,
}

impl Blob {
    fn new(ordinal: usize) -> Self {
        let mut bytes = Vec::with_capacity(BYTES);
        let seed = SEED ^ ((ordinal as u64) << 32);
        for index in 1..=(BYTES as u64 / 8) {
            let mut word = seed.wrapping_add(index.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            word = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            word = (word ^ (word >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            bytes.extend((word ^ (word >> 31)).to_le_bytes());
        }
        Self {
            key: key(&bytes),
            bytes,
        }
    }
}

fn open(path: &Path) -> Result<Store> {
    Ok(Store::open(path, MAX_BYTES, MAX_OBJECTS, MAX_PARTS)?)
}

fn command(binary: &Path, root: &Path, local_verify: bool) -> Command {
    let mut command = Server::command(binary, root);
    command
        .stderr(Stdio::null())
        .env("FORGE_MAX_BYTES", MAX_BYTES.to_string())
        .env("FORGE_MAX_OBJECTS", MAX_OBJECTS.to_string())
        .env("FORGE_MAX_PARTS", MAX_PARTS.to_string());
    if local_verify {
        command.env("FORGE_LOCAL_VERIFY", "1");
    }
    command
}

fn seed_owner(path: &Path, blobs: &[Blob]) -> Result<Key> {
    fs::create_dir(path)?;
    let mut store = open(path)?;
    for blob in blobs {
        store.put(blob.key, &blob.bytes)?;
    }
    if store.inventory_summary()?.objects != blobs.len() as u64 {
        return Err("unexpected seeded owner object count".into());
    }
    Ok(store.ensure_member_id()?)
}

fn seed_debt(dir: &Path, ports: [u16; 3], ids: [Key; 3], debts: &[(Key, u64)]) -> Result<()> {
    fs::create_dir(dir)?;
    let [a, b, c] = ports;
    let plan = format!("forge-static-v1\n[[{a},{b},{c}]]\n");
    let plan = format!("{plan}{:x}\n", Sha256::digest(plan.as_bytes()));
    let mut membership = b"forge-members-v1\0".to_vec();
    membership.extend(1u64.to_le_bytes());
    membership.extend(ids.into_iter().flatten());
    let checksum = Sha256::new()
        .chain_update(plan.as_bytes())
        .chain_update(&membership)
        .finalize();
    membership.extend(checksum);
    fs::write(dir.join("placement.v1"), plan)?;
    fs::write(dir.join("members.v1"), &membership)?;
    let mut authority = open(dir)?;
    authority.accept_placement(1, key(&membership))?;
    authority.queue_repairs(debts)?;
    if authority.pending_repairs(None)? != debts {
        return Err("seeded repair queue differs from the sorted exact fixture".into());
    }
    Ok(())
}

fn queue_count(report: &Value, max: usize) -> Result<usize> {
    let entries = report["entries"].as_u64().ok_or("missing debt count")?;
    let groups = report["groups"].as_array().ok_or("missing repair groups")?;
    let [group] = groups.as_slice() else {
        return Err("expected one repair group".into());
    };
    let logical = entries
        .checked_mul(BYTES as u64)
        .ok_or("repair bytes overflow")?;
    if report["version"] != 1
        || report["generation"] != "1"
        || entries > max as u64
        || group["group"] != 0
        || group["entries"] != entries
        || group["logical_bytes"] != logical
        || report["logical_bytes"] != logical
    {
        return Err("repair status disagrees with fixture".into());
    }
    Ok(entries as usize)
}

async fn drain(
    binary: &Path,
    root: &Arc<TrialDir>,
    authority: &Path,
    initial: usize,
) -> Result<usize> {
    let mut previous = initial;
    let mut observations = 0;
    loop {
        // repair-status reads a local Unix socket, keeping TCP traffic in the
        // interval attributable to the authority and the owners.
        let mut command = Server::command(binary, &root.0);
        command.arg("repair-status").arg(authority);
        let mut child = process::Process::start_in(&mut command, root)?;
        match timeout(Duration::from_secs(3), child.wait()).await? {
            Ok(out) => {
                let remaining = queue_count(&serde_json::from_str(&out)?, previous)?;
                observations += 1;
                if remaining == 0 {
                    return Ok(observations);
                }
                previous = remaining;
            }
            Err(error) => {
                let message = error.to_string();
                if !message.contains("repair status busy")
                    && !message.contains("action store busy or unavailable")
                {
                    return Err(error.into());
                }
            }
        }
        sleep(SAMPLE_INTERVAL).await;
    }
}

fn verify(authority: &Path, paths: &[PathBuf; 3], blobs: &[Blob]) -> Result<()> {
    let authority = open(authority)?;
    if !authority.pending_repairs(None)?.is_empty() {
        return Err("debt returned after reopening the authority".into());
    }
    for (index, path) in paths.iter().enumerate() {
        let owner = open(path)?;
        if owner.inventory_summary()?.objects != blobs.len() as u64 {
            return Err(format!("unexpected object count on owner {index}").into());
        }
        for (ordinal, blob) in blobs.iter().enumerate() {
            if owner.get(blob.key, BYTES as u64)?.as_deref() != Some(&blob.bytes) {
                return Err(format!("incorrect object {ordinal} on owner {index}").into());
            }
        }
    }
    Ok(())
}

async fn trial(
    binary: &Path,
    blobs: &[Blob],
    debts: &[(Key, u64)],
    pair: usize,
    local_verify: bool,
    loopback: bool,
) -> Result<()> {
    let root = Arc::new(TrialDir::new()?);
    let paths = std::array::from_fn(|i| root.0.join(format!("owner-{i}")));
    let mut owners = Vec::new();
    let (mut ports, mut ids, mut pids) = ([0; 3], [[0; 32]; 3], [0; 3]);
    for (i, path) in paths.iter().enumerate() {
        ids[i] = seed_owner(path, if i == 2 { &[] } else { blobs })?;
        let mut child = command(binary, &root.0, local_verify);
        child.arg(path).arg("0");
        let (owner, address, _) = Server::start(child, &root, None).await?;
        ports[i] = address.port();
        pids[i] = owner.pid();
        owners.push(owner);
    }
    let authority = root.0.join("authority");
    seed_debt(&authority, ports, ids, debts)?;
    let [a, b, c] = ports;
    let mut child = command(binary, &root.0, local_verify);
    child
        .env("FORGE_MIRROR_ACKS", "2")
        .arg("cluster")
        .arg(&authority)
        .arg("0")
        .arg(format!("{a},{b},{c}"));

    let before = sample::Snapshot::capture(None, pids, loopback)?;
    let started = Instant::now();
    let (mut router, ready, observations) = timeout(DRAIN_LIMIT, async {
        let (router, _, _) = Server::start(child, &root, None).await?;
        let ready = started.elapsed();
        let observations = drain(binary, &root, &authority, blobs.len()).await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>((router, ready, observations))
    })
    .await
    .map_err(|_| "repair drain deadline expired")??;
    let elapsed = started.elapsed();
    let after = sample::Snapshot::capture(Some(router.pid()), pids, loopback)?;
    let resources = after.since(&before)?;
    router.running()?;
    router.stop().await?;
    for mut owner in owners {
        owner.running()?;
        owner.stop().await?;
    }
    verify(&authority, &paths, blobs)?;
    println!(
        "{}",
        json!({
            "type": "trial", "pair": pair, "local_verify_requested": local_verify,
            "authority_start_to_observed_drain_ns": elapsed.as_nanos() as u64,
            "authority_start_to_ready_ns": ready.as_nanos() as u64,
            "status_samples": observations, "debts_seeded": debts.len(),
            "logical_repaired_bytes": blobs.len() * BYTES, "verified_replica_copies": blobs.len() * 3,
            "resources": resources,
        })
    );
    Ok(())
}

async fn run(binary: &Path, quick: bool, isolated_loopback: bool) -> Result<()> {
    let (count, pairs) = if quick { (4, 1) } else { (OBJECTS, 5) };
    let blobs: Vec<_> = (0..count).map(Blob::new).collect();
    let mut debts: Vec<_> = blobs.iter().map(|blob| (blob.key, BYTES as u64)).collect();
    debts.sort_unstable();
    if debts.windows(2).any(|rows| rows[0].0 == rows[1].0) {
        return Err("duplicate fixture digest".into());
    }
    let mut fixture = Sha256::new();
    for (key, size) in &debts {
        fixture.update(key);
        fixture.update(size.to_le_bytes());
    }
    let loopback = isolated_loopback && procfs::loopback().is_some();
    println!(
        "{}",
        json!({
            "type": "workload", "version": "repair-cost-v1", "pairs": pairs, "objects": count,
            "object_bytes": BYTES, "seed": format!("0x{SEED:016x}"), "fixture_sha256": format!("{:x}", fixture.finalize()),
            "binary_sha256": local::binary_hash(binary)?, "host": local::machine(), "empty_member": 2,
            "isolated_loopback_requested": isolated_loopback, "loopback_available": loopback,
        })
    );
    for pair in 0..pairs {
        for mode in [pair % 2 != 0, pair % 2 == 0] {
            trial(binary, &blobs, &debts, pair + 1, mode, loopback).await?;
        }
    }
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let usage = "usage: repair-cost FORGE_SERVICE [--quick] [--isolated-loopback]";
    let mut args = env::args_os().skip(1);
    let binary = args.next().ok_or(usage)?;
    let (mut quick, mut isolated) = (false, false);
    for arg in args {
        match arg.to_str() {
            Some("--quick") if !quick => quick = true,
            Some("--isolated-loopback") if !isolated => isolated = true,
            _ => return Err(usage.into()),
        }
    }
    let binary = Path::new(&binary).canonicalize()?;
    if !binary.metadata()?.is_file() {
        return Err("expected a regular forge-service executable".into());
    }
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        result = timeout(RUN_LIMIT, run(&binary, quick, isolated)) => result?,
        _ = terminate.recv() => Err("interrupted by SIGTERM".into()),
        result = tokio::signal::ctrl_c() => {
            result?;
            Err("interrupted by SIGINT".into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_debt_matches_the_seeded_count_and_bytes() {
        let mut report = json!({"version": 1, "generation": "1", "entries": 1,
            "logical_bytes": BYTES, "groups": [{"group": 0, "entries": 1, "logical_bytes": BYTES}]});
        assert_eq!(queue_count(&report, 2).unwrap(), 1);
        assert!(queue_count(&report, 0).is_err());
        report["logical_bytes"] = json!(BYTES + 1);
        assert!(queue_count(&report, 2).is_err());
    }
}

//! Read diagnostics through the active authority's existing redb handle.
use super::{Cluster, Ports, large, live::Router, members::Members, read_base, read_layout};
use crate::Backend;
use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT, RepairSnapshot, Store};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    error::Error,
    fs,
    io::{self, Write},
    os::{linux::net::SocketAddrExt, unix::fs::MetadataExt, unix::net::SocketAddr},
    path::Path,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream, unix::SocketAddr as TokioAddr},
    time::{Instant, sleep, timeout},
};

const DEADLINE: Duration = Duration::from_secs(2);
const MAX_REPORT: u64 = 4096;
const VERSION: u64 = 1;
const SAMPLE_INTERVAL: Duration = Duration::from_secs(1);
const SCAN_LIMIT: Duration = Duration::from_secs(1);
const REVISION_MISMATCH: &str = "repair status revision differs from committed membership";

pub(super) fn fingerprint(membership: &Members, base: &[Ports]) -> Result<String, Box<dyn Error>> {
    // The canonical encoding also binds the base layout and placement replay.
    Ok(format!("{:x}", Sha256::digest(membership.encode(base)?)))
}

fn endpoint(dir: &Path) -> io::Result<(TokioAddr, u32)> {
    local_endpoint(dir, "repair-status")
}

pub(super) fn local_endpoint(dir: &Path, purpose: &str) -> io::Result<(TokioAddr, u32)> {
    let metadata = fs::metadata(dir)?;
    let (local, _) = UnixStream::pair()?;
    let uid = local.peer_cred()?.uid();
    // Device and inode let directory aliases resolve to the same address.
    // Linux releases abstract names on close, including after a process crash.
    let name = format!(
        "forge-{purpose}-v1-{uid}-{}-{}",
        metadata.dev(),
        metadata.ino()
    );
    Ok((SocketAddr::from_abstract_name(name)?.into(), uid))
}

pub(super) fn start(dir: &Path, router: &Router) -> Result<(), Box<dyn Error>> {
    let route = router.snapshot();
    if route.cluster.spool.is_some()
        && (!route.cluster.tolerate_one
            || route.cluster.local_actions().is_err()
            || route.cluster.debt.is_some()
            || route.follower.is_some())
    {
        return Err("large repair status requires a local two-ack authority".into());
    }
    drop(route);
    let (addr, uid) = endpoint(dir)?;
    let mut listener = UnixListener::bind_addr(&addr);
    let router = router.clone();
    tokio::spawn(async move {
        loop {
            let error = match listener {
                Ok(bound) => serve(bound, uid, &router).await,
                Err(error) => error,
            };
            eprintln!("repair status listener unavailable, retrying ({error})");
            // A conflicting abstract address belongs to its current binder.
            // Retry without touching the filesystem or delaying service startup.
            listener = loop {
                sleep(SAMPLE_INTERVAL).await;
                if let Ok(bound) = UnixListener::bind_addr(&addr) {
                    break Ok(bound);
                }
            };
        }
    });
    Ok(())
}

async fn serve(listener: UnixListener, uid: u32, router: &Router) -> io::Error {
    let mut next_sample = Instant::now();
    loop {
        let (mut stream, _) = match listener.accept().await {
            Ok(pair) => pair,
            Err(error) => return error,
        };
        if !stream.peer_cred().is_ok_and(|peer| peer.uid() == uid) {
            continue;
        }
        let route = router.snapshot();
        let generation = route.generation;
        let mut report = if Instant::now() < next_sample {
            json!({ "error": "repair status busy" })
        } else {
            next_sample = Instant::now() + SAMPLE_INTERVAL;
            let router = route.cluster.clone();
            let deadline = std::time::Instant::now() + SCAN_LIMIT;
            // Wait for the blocking scan even if the client times out. A
            // disconnected client must never free a sampling slot early.
            match tokio::task::spawn_blocking(move || sample(&router, generation, deadline)).await {
                Ok(Ok(report)) => {
                    json!({ "membership_fingerprint": route.fingerprint, "report": report })
                }
                Ok(Err(message)) => json!({ "error": message }),
                Err(_) => json!({ "error": "repair status worker failed" }),
            }
        };
        // The local identity handshake is independent of repair sampling.
        report["action_pin"] = json!(route.action_pin);
        report["follower_pin"] = json!(route.follower_pin);
        let bytes = report.to_string();
        let _ = timeout(DEADLINE, stream.write_all(bytes.as_bytes())).await;
    }
}

fn with_authority<T>(
    router: &Cluster,
    read: impl FnOnce(&Store) -> io::Result<T>,
) -> Result<T, &'static str> {
    let store = router
        .local_actions()
        .map_err(|_| "expected local authority")?
        .store
        .try_read()
        .map_err(|_| "action store busy or unavailable")?;
    let Backend::Standard(store) = &*store else {
        return Err("unexpected retaining action store");
    };
    read(store).map_err(|_| "repair snapshot unavailable")
}

fn sample(
    router: &Cluster,
    generation: u64,
    deadline: std::time::Instant,
) -> Result<Value, &'static str> {
    let reader = with_authority(router, Store::repair_reader)?;
    if std::time::Instant::now() >= deadline {
        return Err("repair snapshot timed out");
    }
    // redb can read the root page while opening the revision. Keep both
    // that operation and the scan outside the foreground store lock.
    let snapshot = reader
        .snapshot()
        .map_err(|_| "repair snapshot unavailable")?;
    with_authority(router, |store| store.confirm_repair_reader(&reader))?;
    let counts = snapshot
        .counts(router.shards.len(), deadline, |key| router.shard(key))
        .map_err(|error| match error.kind() {
            io::ErrorKind::InvalidData => "corrupt repair queue",
            io::ErrorKind::TimedOut => "repair snapshot timed out",
            _ => "repair snapshot unavailable",
        })?;
    let entries: u64 = counts.iter().map(|group| group.entries).sum();
    let logical_bytes: u64 = counts.iter().map(|group| group.logical_bytes).sum();
    let groups: Vec<_> = counts
        .iter()
        .enumerate()
        .map(|(i, count)| json!({ "group": i, "entries": count.entries, "logical_bytes": count.logical_bytes }))
        .collect();
    Ok(json!({
        "version": VERSION,
        "generation": generation.to_string(),
        "entries": entries,
        "capacity": RepairSnapshot::CAPACITY,
        "logical_bytes": logical_bytes,
        "groups": groups,
    }))
}

pub(crate) async fn status(dir: &str) -> Result<(), Box<dyn Error>> {
    let report = read_status(dir).await?;
    writeln!(io::stdout().lock(), "{report}")?;
    Ok(())
}

fn status_membership(dir: &str) -> Result<(Vec<Ports>, Members), Box<dyn Error>> {
    let root = Path::new(dir);
    // The base layout is immutable and membership is published by rename.
    // A paused CLI must not hold the placement lock across router restart.
    // Only this diagnostic accepts both formats. Edge and offline entry
    // points keep their existing profile-specific readers.
    if let Ok(base) = read_layout(dir) {
        let members = Members::snapshot(root, &base)?;
        return Ok((base, members));
    }
    let base = read_base(root, large::manifest)?;
    let members = Members::snapshot_profile(root, &base, true)?;
    Ok((base, members))
}

async fn read_status(dir: &str) -> Result<Value, Box<dyn Error>> {
    let root = Path::new(dir);
    let (base, members) = status_membership(dir)?;
    let expected = fingerprint(&members, &base)?;
    let report = fetch_report(root, members.generation, &expected).await?;
    let limit = if members.large {
        LARGE_OBJECT_LIMIT
    } else {
        OBJECT_LIMIT
    };
    validate_totals(&report, members.ports(&base)?.len(), limit as u64)?;
    Ok(report)
}

fn validate_totals(report: &Value, count: usize, size_limit: u64) -> Result<(), &'static str> {
    const INVALID: &str = "invalid repair status totals";
    let capacity = RepairSnapshot::CAPACITY;
    let groups = report["groups"].as_array().ok_or(INVALID)?;
    if !(1..=8).contains(&count)
        || report["capacity"].as_u64() != Some(capacity)
        || groups.len() != count
    {
        return Err(INVALID);
    }
    let (mut entries, mut bytes) = (0_u64, 0_u64);
    for (index, group) in groups.iter().enumerate() {
        let items = group["entries"].as_u64().ok_or(INVALID)?;
        let logical = group["logical_bytes"].as_u64().ok_or(INVALID)?;
        if group["group"].as_u64() != Some(index as u64)
            || items > capacity
            || logical > items.checked_mul(size_limit).ok_or(INVALID)?
        {
            return Err(INVALID);
        }
        entries = entries.checked_add(items).ok_or(INVALID)?;
        bytes = bytes.checked_add(logical).ok_or(INVALID)?;
    }
    if entries > capacity
        || report["entries"].as_u64() != Some(entries)
        || report["logical_bytes"].as_u64() != Some(bytes)
    {
        return Err(INVALID);
    }
    Ok(())
}

async fn fetch_report(
    root: &Path,
    generation: u64,
    expected_fingerprint: &str,
) -> Result<Value, Box<dyn Error>> {
    let mut reply = envelope(root).await?;
    if let Some(error) = reply["error"].as_str() {
        return Err(error.to_owned().into());
    }
    if reply["membership_fingerprint"].as_str() != Some(expected_fingerprint) {
        return Err(REVISION_MISMATCH.into());
    }
    // The binding travels on the private socket. Preserve the public JSON schema.
    let report = reply
        .get_mut("report")
        .map(Value::take)
        .ok_or(REVISION_MISMATCH)?;
    if report["version"] != VERSION
        || report["generation"].as_str() != Some(generation.to_string().as_str())
    {
        return Err(REVISION_MISMATCH.into());
    }
    Ok(report)
}

pub(super) async fn confirm(root: &Path, expected: &str) -> Result<(), Box<dyn Error>> {
    confirm_route(root, expected, None).await
}

pub(super) async fn confirm_route(
    root: &Path,
    expected: &str,
    follower: Option<&str>,
) -> Result<(), Box<dyn Error>> {
    let observed = envelope(root).await?;
    if observed["action_pin"].as_str() != Some(expected)
        || follower.is_some() && observed["follower_pin"].as_str() != follower
    {
        return Err("action authority differs from edge placement or port".into());
    }
    Ok(())
}

async fn envelope(root: &Path) -> Result<Value, Box<dyn Error>> {
    let (addr, uid) = endpoint(root)?;
    let reply = timeout(DEADLINE, async {
        let socket = UnixStream::connect_addr(&addr).await.map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("cannot contact the live action authority: {e}"),
            )
        })?;
        if socket.peer_cred()?.uid() != uid {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "unexpected action authority UID",
            ));
        }
        let mut bytes = Vec::new();
        socket.take(MAX_REPORT + 1).read_to_end(&mut bytes).await?;
        if bytes.len() as u64 > MAX_REPORT {
            return Err(io::Error::other("oversized repair status reply"));
        }
        Ok(serde_json::from_slice::<Value>(&bytes)?)
    })
    .await??;
    Ok(reply)
}

#[cfg(test)]
#[path = "repair_status/large.rs"]
mod large_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;

    #[tokio::test]
    async fn repair_status_rejects_replaced_directory_at_same_generation() {
        let scratch = Dir::new();
        let actions = scratch.0.join("actions");
        let replacement = scratch.0.join("replacement");
        let base = [[9101, 9102, 9103]];
        for (dir, ids) in [
            (&actions, vec![[1; 32], [2; 32], [3; 32]]),
            (&replacement, vec![[4; 32], [5; 32], [6; 32]]),
        ] {
            fs::create_dir(dir).unwrap();
            super::super::bind_layout(dir, &base).unwrap();
            Members {
                large: false,
                ids,
                generation: 1,
                added: vec![],
            }
            .publish(dir, &base)
            .unwrap();
        }
        let saved = Members::snapshot(&actions, &base).unwrap();
        let saved_fingerprint = fingerprint(&saved, &base).unwrap();
        let live = Members::snapshot(&replacement, &base).unwrap();
        assert_eq!(saved.generation, live.generation);
        // Build the reply independently from the replacement's published bytes.
        let live_fingerprint = format!(
            "{:x}",
            Sha256::digest(fs::read(replacement.join("members.v1")).unwrap())
        );
        assert_ne!(saved_fingerprint, live_fingerprint);
        let (addr, _) = endpoint(&replacement).unwrap();
        let listener = UnixListener::bind_addr(&addr).unwrap();
        fs::rename(&actions, scratch.0.join("retired")).unwrap();
        fs::rename(&replacement, &actions).unwrap();

        let public = json!({ "version": 1, "generation": "1", "entries": 0, "capacity": 65536,
            "logical_bytes": 0, "groups": [{ "group": 0, "entries": 0, "logical_bytes": 0 }] });
        let wire =
            json!({ "membership_fingerprint": live_fingerprint, "report": public }).to_string();
        let responder = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                socket.write_all(wire.as_bytes()).await.unwrap();
            }
        });
        let rejected = fetch_report(&actions, saved.generation, &saved_fingerprint)
            .await
            .unwrap_err();
        assert_eq!(
            rejected.to_string(),
            "repair status revision differs from committed membership"
        );
        let current = Members::snapshot(&actions, &base).unwrap();
        let current_fingerprint = fingerprint(&current, &base).unwrap();
        let accepted = fetch_report(&actions, current.generation, &current_fingerprint)
            .await
            .unwrap();
        assert_eq!(accepted, public);
        responder.await.unwrap();
    }
}

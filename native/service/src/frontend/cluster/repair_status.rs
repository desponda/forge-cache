//! Read diagnostics through the active authority's existing redb handle.
use super::{Cluster, members, read_layout};
use crate::Backend;
use forge_service::store::{RepairSnapshot, Store};
use serde_json::{Value, json};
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

fn endpoint(dir: &Path) -> io::Result<(TokioAddr, u32)> {
    let metadata = fs::metadata(dir)?;
    let (local, _) = UnixStream::pair()?;
    let uid = local.peer_cred()?.uid();
    // Device and inode let directory aliases resolve to the same address.
    // Linux releases abstract names on close, including after a process crash.
    let name = format!(
        "forge-repair-status-v1-{uid}-{}-{}",
        metadata.dev(),
        metadata.ino()
    );
    Ok((SocketAddr::from_abstract_name(name)?.into(), uid))
}

pub(super) fn start(dir: &Path, generation: u64, router: &Cluster) -> io::Result<()> {
    let (addr, uid) = endpoint(dir)?;
    let mut listener = UnixListener::bind_addr(&addr);
    let router = router.clone();
    tokio::spawn(async move {
        loop {
            let error = match listener {
                Ok(bound) => serve(bound, uid, generation, &router).await,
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

async fn serve(listener: UnixListener, uid: u32, generation: u64, router: &Cluster) -> io::Error {
    let mut next_sample = Instant::now();
    loop {
        let (mut stream, _) = match listener.accept().await {
            Ok(pair) => pair,
            Err(error) => return error,
        };
        if !stream.peer_cred().is_ok_and(|peer| peer.uid() == uid) {
            continue;
        }
        let report = if Instant::now() < next_sample {
            json!({ "error": "repair status busy" })
        } else {
            next_sample = Instant::now() + SAMPLE_INTERVAL;
            let router = router.clone();
            let deadline = std::time::Instant::now() + SCAN_LIMIT;
            // Wait for the blocking scan even if the client times out. A
            // disconnected client must never free a sampling slot early.
            match tokio::task::spawn_blocking(move || sample(&router, generation, deadline)).await {
                Ok(Ok(report)) => report,
                Ok(Err(message)) => json!({ "error": message }),
                Err(_) => json!({ "error": "repair status worker failed" }),
            }
        };
        let bytes = report.to_string();
        let _ = timeout(DEADLINE, stream.write_all(bytes.as_bytes())).await;
    }
}

fn with_authority<T>(
    router: &Cluster,
    read: impl FnOnce(&Store) -> io::Result<T>,
) -> Result<T, &'static str> {
    let store = router
        .actions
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
    let root = Path::new(dir);
    // The base layout is immutable and membership is published by rename.
    // A paused CLI must not hold the placement lock across router restart.
    let base = read_layout(dir)?;
    let members = members::Members::snapshot(root, &base)?;
    let (addr, uid) = endpoint(root)?;
    let report = timeout(DEADLINE, async {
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
    if let Some(error) = report["error"].as_str() {
        return Err(error.to_owned().into());
    }
    let generation = report["generation"].as_str().and_then(|s| s.parse().ok());
    if report["version"] != VERSION || generation != Some(members.generation) {
        return Err("repair status revision differs from committed membership".into());
    }
    writeln!(io::stdout().lock(), "{report}")?;
    Ok(())
}

//! Paired real-process ByteStream upload and lookup benchmark.
#![forbid(unsafe_code)]

// Reuse the bounded child lifetime and private directory guard.
#[allow(dead_code)]
#[path = "../ram-load/local.rs"]
mod local;
mod traffic;
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(clippy::doc_lazy_continuation)] // Upstream protobuf comments.
pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/api.rs"));
}

use local::{Server, TrialDir};
use serde_json::{Value, json};
use std::{
    env, fs,
    net::SocketAddrV4,
    path::Path,
    process::{Command, Stdio},
    sync::Arc,
    time::Duration,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    time::timeout,
};
use traffic::{Blob, Operation, client, measure, read_exact, warm};
use wire::build::bazel::remote::execution::v2 as api;
use wire::google::bytestream;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const TRIAL_LIMIT: Duration = Duration::from_secs(40);
const RUN_LIMIT: Duration = Duration::from_secs(180);
const MAX_BYTES: usize = 64 << 20;
const PAIRS: usize = 5;

#[derive(Clone, Copy)]
struct Case {
    bytes: usize,
    objects: usize,
    clients: usize,
}

const CASES: [Case; 4] = [
    Case {
        bytes: 4 << 10,
        objects: 48,
        clients: 1,
    },
    Case {
        bytes: 4 << 10,
        objects: 48,
        clients: 3,
    },
    Case {
        bytes: 2 << 20,
        objects: 12,
        clients: 1,
    },
    Case {
        bytes: 2 << 20,
        objects: 12,
        clients: 3,
    },
];

fn command(binary: &Path, root: &Path) -> Command {
    let mut command = Server::command(binary, root);
    command
        .stderr(Stdio::null())
        .env("FORGE_MAX_BYTES", MAX_BYTES.to_string())
        .env("FORGE_MAX_OBJECTS", "128")
        .env("FORGE_MAX_PARTS", "4096");
    command
}

fn memory(pids: [u32; 4]) -> Result<Value> {
    let mut rss = [0; 4];
    let mut high_water = [0; 4];
    for (i, pid) in pids.into_iter().enumerate() {
        let status = fs::read_to_string(format!("/proc/{pid}/status"))?;
        rss[i] = kib(&status, "VmRSS:").ok_or("missing VmRSS")?;
        high_water[i] = kib(&status, "VmHWM:").ok_or("missing VmHWM")?;
    }
    Ok(json!({ "rss_kib": rss, "lifetime_hwm_kib": high_water }))
}

fn kib(status: &str, key: &str) -> Option<u64> {
    let mut words = status
        .lines()
        .find_map(|line| line.strip_prefix(key))?
        .split_whitespace();
    let value = words.next()?.parse().ok()?;
    (words.next()? == "kB" && words.next().is_none() && value > 0).then_some(value)
}

async fn verify(owners: [SocketAddrV4; 3], blobs: &[Blob], committed: &[usize]) -> Result<()> {
    for (peer, address) in owners.into_iter().enumerate() {
        let mut owner = client(address).await?;
        for &id in committed {
            read_exact(&mut owner, &blobs[id])
                .await
                .map_err(|error| format!("owner {peer}, object {id}: {error}"))?;
        }
    }
    Ok(())
}

async fn trial(
    binary: &Path,
    case: Case,
    blobs: &Arc<[Blob]>,
    pair: usize,
    parallel: bool,
) -> Result<()> {
    let root = Arc::new(TrialDir::new()?);
    let mut owners = Vec::new();
    let mut addresses = Vec::new();
    for member in 0..3 {
        let store = root.0.join(format!("owner-{member}"));
        fs::create_dir(&store)?;
        let mut child = command(binary, &root.0);
        child.arg(store).arg("0");
        let (server, address, _) = Server::start(child, &root, None).await?;
        owners.push(server);
        addresses.push(address);
    }
    let [a, b, c]: [SocketAddrV4; 3] = addresses.try_into().expect("three owners");
    let authority = root.0.join("authority");
    fs::create_dir(&authority)?;
    let mut child = command(binary, &root.0);
    child
        .env("FORGE_MIRROR_ACKS", "3")
        .arg("cluster")
        .arg(authority)
        .arg("0")
        .arg(format!("{},{},{}", a.port(), b.port(), c.port()));
    if parallel {
        child.env("FORGE_CLUSTER_PARALLEL", "1");
    }
    let (mut router, router_address, _) = Server::start(child, &root, None).await?;
    let mut lanes = Vec::new();
    for _ in 0..case.clients {
        lanes.push(client(router_address).await?);
    }
    warm(&mut lanes, case.objects as u32, case.bytes).await?;
    let pids = [
        router.pid(),
        owners[0].pid(),
        owners[1].pid(),
        owners[2].pid(),
    ];
    let before = memory(pids)?;
    let writes = measure(&lanes, blobs, Operation::Write).await?;
    let after_write = memory(pids)?;
    let statuses = measure(&lanes, blobs, Operation::Status).await?;
    let lookups = measure(&lanes, blobs, Operation::Lookup).await?;
    let after_lookup = memory(pids)?;

    let verification = verify([a, b, c], blobs, &writes.successes).await;
    let valid = verification.is_ok()
        && writes.successes.len() == case.objects
        && statuses.successes.len() == case.objects
        && lookups.successes.len() == case.objects;
    router.running()?;
    router.stop().await?;
    for mut owner in owners {
        owner.running()?;
        owner.stop().await?;
    }
    println!(
        "{}",
        json!({
            "type": "trial", "pair": pair, "parallel_requested": parallel,
            "blob_bytes": case.bytes, "objects": case.objects, "clients": case.clients,
            "write": writes.report, "query_write_status": statuses.report, "find_missing": lookups.report,
            "memory": { "before": before, "after_write": after_write, "after_lookup": after_lookup },
            "verified_replica_copies": verification.is_ok().then_some(writes.successes.len() * 3),
            "verification_error": verification.err().map(|error| error.to_string()),
            "valid": valid,
        })
    );
    if !valid {
        return Err("healthy trial did not complete and verify every operation".into());
    }
    Ok(())
}

async fn run(binary: &Path, pairs: usize) -> Result<()> {
    println!(
        "{}",
        json!({
            "type": "workload", "version": "wave-load-v1", "pairs": pairs, "data_seed": 42,
            "binary_sha256": local::binary_hash(binary)?, "host": local::machine(),
            "acknowledgements": 3, "frame_bytes": traffic::FRAME, "owner_limit_bytes": MAX_BYTES,
            "memory_order": ["router", "owner_0", "owner_1", "owner_2"],
        })
    );
    for case in CASES {
        let blobs: Arc<[Blob]> = (0..case.objects)
            .map(|i| Blob::new(case.bytes, i as u32))
            .collect();
        for pair in 0..pairs {
            let parallel_first = pair % 2 != 0;
            for parallel in [parallel_first, !parallel_first] {
                timeout(TRIAL_LIMIT, trial(binary, case, &blobs, pair + 1, parallel))
                    .await
                    .map_err(|_| {
                        format!(
                            "trial deadline: pair {} bytes {} clients {} parallel {parallel}",
                            pair + 1,
                            case.bytes,
                            case.clients
                        )
                    })??;
            }
        }
    }
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let (binary, pairs) = match args.as_slice() {
        [binary] => (binary, PAIRS),
        [binary, quick] if quick == "--quick" => (binary, 1),
        _ => return Err("usage: wave-load FORGE_SERVICE [--quick]".into()),
    };
    if !cfg!(target_os = "linux") {
        return Err("wave-load requires Linux /proc memory counters".into());
    }
    let binary = Path::new(binary).canonicalize()?;
    if !binary.metadata()?.is_file() {
        return Err("expected a regular forge-service executable".into());
    }
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        result = timeout(RUN_LIMIT, run(&binary, pairs)) => result?,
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
    fn fixture_fits_per_trial_limits() {
        for case in CASES {
            assert!(case.objects.is_multiple_of(case.clients));
            assert!(case.clients < 4);
            assert!((case.objects + case.clients) * case.bytes < MAX_BYTES);
        }
    }

    #[test]
    fn proc_memory_requires_named_rss_and_positive_kib() {
        let status = "VmHWM:\t1500 kB\nVmRSS:\t1200 kB\n";
        assert_eq!(kib(status, "VmRSS:"), Some(1200));
        assert_eq!(kib(status, "VmHWM:"), Some(1500));
        assert_eq!(kib("VmRSS: 1 MB", "VmRSS:"), None);
        assert_eq!(kib("VmRSS: 0 kB", "VmRSS:"), None);
    }
}

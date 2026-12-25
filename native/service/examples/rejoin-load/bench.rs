#[allow(dead_code)] // Reuse the bounded server lifecycle and private directories.
#[path = "../ram-load/local.rs"]
mod local;
#[allow(dead_code)] // Reuse direct-child cleanup and bounded status output.
#[path = "../growth-load/process.rs"]
mod process;
#[path = "traffic.rs"]
mod traffic;

use local::{Server, TrialDir};
use serde_json::{Value, json};
use std::{
    env, fs,
    net::SocketAddrV4,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::Duration,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    task::JoinSet,
    time::{Instant, sleep, timeout},
};
use traffic::{BYTES, Blob, LANES, SEED};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const USAGE: &str = "rejoin-load FORGE_SERVICE [--quick]";
const OWNER_COUNT: usize = 6;
const RETURNING_OWNER: usize = 0;
const RUN_LIMIT: Duration = Duration::from_secs(48);
const PHASE_LIMIT: Duration = Duration::from_secs(8);
const REPAIR_LIMIT: Duration = Duration::from_secs(14);
const VERIFY_LIMIT: Duration = Duration::from_secs(8);
const POLL: Duration = Duration::from_millis(150);

struct Node {
    server: Server,
    address: SocketAddrV4,
}

async fn start(command: Command, root: &Arc<TrialDir>, name: &str) -> Result<Node> {
    let (server, address, _) = Server::start(command, root, None)
        .await
        .map_err(|e| format!("start {name}: {e}"))?;
    Ok(Node { server, address })
}

fn command(binary: &Path, root: &Path) -> Command {
    let mut command = Server::command(binary, root);
    command
        .env("FORGE_MAX_BYTES", (8 << 20).to_string())
        .env("FORGE_MAX_OBJECTS", "256")
        .env("FORGE_MAX_PARTS", "1024");
    command
}

fn enable_repair(command: &mut Command) {
    command
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_EDGE_REPAIR", "1");
}

async fn owner(binary: &Path, root: &Arc<TrialDir>, store: &Path, port: u16) -> Result<Node> {
    let mut command = command(binary, &root.0);
    command.arg(store).arg(port.to_string());
    let node = start(command, root, "storage owner").await?;
    if port != 0 && node.address.port() != port {
        return Err("owner did not return on its enrolled port".into());
    }
    Ok(node)
}

fn triple(owners: &[Option<Node>]) -> String {
    owners
        .iter()
        .map(|node| node.as_ref().unwrap().address.port().to_string())
        .collect::<Vec<_>>()
        .join(",")
}

async fn edge(
    binary: &Path,
    root: &Arc<TrialDir>,
    actions: &Path,
    authority: SocketAddrV4,
) -> Result<Node> {
    let mut command = command(binary, &root.0);
    enable_repair(&mut command);
    command
        .arg("cluster-edge")
        .arg(actions)
        .arg("0")
        .arg(authority.port().to_string());
    start(command, root, "cluster edge").await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Queue([u64; 2]);

impl Queue {
    fn parse(value: &Value) -> Result<Self> {
        let groups = value["groups"]
            .as_array()
            .ok_or("repair status groups missing")?;
        if value["version"] != 1 || groups.len() != 2 {
            return Err("unexpected repair status schema".into());
        }
        let mut counts = [0; 2];
        for (i, group) in groups.iter().enumerate() {
            let count = group["entries"]
                .as_u64()
                .ok_or("repair group count missing")?;
            let bytes = count
                .checked_mul(BYTES as u64)
                .ok_or("repair bytes overflow")?;
            if group["group"] != i || group["logical_bytes"].as_u64() != Some(bytes) {
                return Err("repair status group or logical bytes differ from fixture".into());
            }
            counts[i] = count;
        }
        let total = counts[0]
            .checked_add(counts[1])
            .ok_or("repair count overflow")?;
        let total_bytes = total
            .checked_mul(BYTES as u64)
            .ok_or("repair bytes overflow")?;
        if value["entries"].as_u64() != Some(total)
            || value["logical_bytes"].as_u64() != Some(total_bytes)
        {
            return Err("repair status totals differ from group rows".into());
        }
        Ok(Self(counts))
    }

    fn covers_offline(&self, accepted: u64, attempts: u64) -> bool {
        self.0[1] == 0 && (accepted..=attempts).contains(&self.0[0])
    }
}

// The live status sampler admits one snapshot per second. Only a busy
// response may be retried. Validate the very first completed snapshot.
async fn queue(binary: &Path, root: &Path, actions: &Path) -> Result<Queue> {
    timeout(Duration::from_secs(4), async {
        loop {
            match sample(binary, root, actions).await {
                Err(e) if e.to_string().contains("repair status busy") => sleep(POLL).await,
                result => return result,
            }
        }
    })
    .await
    .map_err(|_| "repair snapshot deadline exceeded")?
}

async fn sample(binary: &Path, root: &Path, actions: &Path) -> Result<Queue> {
    let mut command = command(binary, root);
    command.arg("repair-status").arg(actions);
    let mut process = process::Process::start(&mut command, root)?;
    let stdout = timeout(Duration::from_secs(3), process.wait()).await??;
    Queue::parse(&serde_json::from_str(&stdout)?)
}

async fn await_drain(
    binary: &Path,
    root: &Path,
    actions: &Path,
    budget: Duration,
) -> Result<Instant> {
    timeout(budget, async {
        loop {
            match queue(binary, root, actions).await {
                Ok(Queue([0, 0])) => return Ok(Instant::now()),
                Ok(Queue([_, 0])) => {}
                Ok(_) => return Err("unexpected repair debt in the healthy group".into()),
                Err(e) => return Err(e),
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| "repair convergence deadline exceeded")?
}

async fn verify(owners: &[Option<Node>], blobs: Vec<Blob>) -> Result<usize> {
    let mut tasks = JoinSet::new();
    for (i, node) in owners.iter().enumerate() {
        let address = node.as_ref().unwrap().address;
        let assigned: Vec<_> = blobs
            .iter()
            .filter(|blob| blob.group() == i / 3)
            .cloned()
            .collect();
        tasks.spawn(async move {
            let mut client = traffic::connect(address)
                .await
                .map_err(|e| format!("owner {i}: {e}"))?;
            for blob in &assigned {
                traffic::read_exact(&mut client, blob)
                    .await
                    .map_err(|e| format!("owner {i}, acknowledged object {}: {e}", blob.id))?;
            }
            Ok::<_, String>(assigned.len())
        });
    }
    let mut copies = 0;
    while let Some(result) = tasks.join_next().await {
        copies += result??;
    }
    if copies != blobs.len() * 3 {
        return Err("missing direct replica verification".into());
    }
    Ok(copies)
}

fn phase(name: &str, result: &traffic::Phase, calls: usize) {
    println!(
        "{}",
        json!({
            "type":"phase", "phase":name, "acceptableOutcomes":result.passed(calls), "traffic":result.report(),
        })
    );
}

async fn run(binary: &Path, calls: usize) -> Result<()> {
    let dataset = traffic::corpus(calls)?;
    println!(
        "{}",
        json!({
            "type":"workload", "name":"forge-rejoin-load-v1", "binarySha256":local::binary_hash(binary)?,
            "workloadSha256":traffic::fingerprint(&dataset), "host":local::machine(), "seed":SEED,
            "objectBytes":BYTES, "callsPerPhase":calls, "groups":2, "membersPerGroup":3,
            "edges":2, "clients":LANES, "mirrorAcks":2, "edgeRepair":true,
        })
    );

    let root = Arc::new(TrialDir::new()?);
    let actions = root.0.join("authority");
    fs::create_dir(&actions)?;
    let paths: [PathBuf; OWNER_COUNT] = std::array::from_fn(|i| root.0.join(format!("owner-{i}")));
    let mut owners = Vec::with_capacity(OWNER_COUNT);
    for store in &paths {
        fs::create_dir(store)?;
        owners.push(Some(owner(binary, &root, store, 0).await?));
    }
    let mut launch = command(binary, &root.0);
    enable_repair(&mut launch);
    launch
        .arg("cluster")
        .arg(&actions)
        .arg("0")
        .arg(triple(&owners[..3]))
        .arg(triple(&owners[3..]));
    let authority = start(launch, &root, "action authority").await?;
    let edges = [
        edge(binary, &root, &actions, authority.address).await?,
        edge(binary, &root, &actions, authority.address).await?,
    ];
    let mut connections = Vec::new();
    for lane in 0..LANES {
        connections.push(traffic::warmed_client(edges[lane % 2].address, &dataset[0][..2]).await?);
    }
    let clients: [traffic::Client; LANES] = connections.try_into().expect("four connections");

    let healthy = timeout(PHASE_LIMIT, traffic::measure(&clients, &dataset[0])).await??;
    phase("healthy", &healthy, calls);
    await_drain(binary, &root.0, &actions, Duration::from_secs(4)).await?;

    let mut stopping = owners[RETURNING_OWNER].take().unwrap();
    let restart_port = stopping.address.port();
    stopping.server.running()?;
    let stopped_at = Instant::now();
    stopping.server.stop().await?;
    let offline = timeout(PHASE_LIMIT, traffic::measure(&clients, &dataset[1])).await??;
    phase("owner_offline", &offline, calls);

    let affected = offline
        .acknowledged()
        .filter(|blob| blob.group() == 0)
        .count() as u64;
    let snapshot = queue(binary, &root.0, &actions).await?;
    let covered = snapshot.covers_offline(affected, (calls / 2) as u64);
    let mut degraded_status = Vec::new();
    for (edge, client) in clients.iter().take(2).enumerate() {
        let result = match offline.degraded_probe(edge) {
            Some(blob) => traffic::confirm(&mut client.clone(), blob)
                .await
                .map_err(|e| e.to_string()),
            None => Err("no positively acknowledged degraded write on this edge".into()),
        };
        degraded_status.push(result.err());
    }

    let restart_started = Instant::now();
    let restart = async {
        let node = owner(binary, &root, &paths[RETURNING_OWNER], restart_port).await?;
        Ok::<_, Box<dyn std::error::Error>>((node, Instant::now()))
    };
    let writing = timeout(PHASE_LIMIT, traffic::measure(&clients, &dataset[2]));
    let ((returned, ready), recovery) = tokio::try_join!(restart, async { writing.await? })?;
    owners[RETURNING_OWNER] = Some(returned);
    phase("owner_rejoining", &recovery, calls);

    let drained = await_drain(binary, &root.0, &actions, REPAIR_LIMIT).await?;
    let acknowledged: Vec<_> = [&healthy, &offline, &recovery]
        .into_iter()
        .flat_map(traffic::Phase::acknowledged)
        .cloned()
        .collect();
    let verification = timeout(VERIFY_LIMIT, verify(&owners, acknowledged)).await?;
    let (copies, error) = match verification {
        Ok(copies) => (Some(copies), None),
        Err(error) => (None, Some(error.to_string())),
    };
    let passed = [&healthy, &offline, &recovery]
        .iter()
        .all(|p| p.passed(calls))
        && covered
        && degraded_status.iter().all(Option::is_none)
        && error.is_none();

    for mut node in edges
        .into_iter()
        .chain([authority])
        .chain(owners.into_iter().flatten())
    {
        node.server.running()?;
        node.server.stop().await?;
    }
    println!(
        "{}",
        json!({
            "type":"recovery", "passed":passed,
            "offlineDebtByGroup":snapshot.0, "offlineDebtCoversAcknowledgements":covered,
            "offlineAcknowledgedInReturningGroup":affected,
            "degradedStatusErrorsByEdge":degraded_status,
            "ownerStopToReadyMs":(ready - stopped_at).as_secs_f64() * 1000.0,
            "ownerStartToReadyMs":(ready - restart_started).as_secs_f64() * 1000.0,
            "ownerReadyToObservedDrainMs":(drained - ready).as_secs_f64() * 1000.0,
        "rejoiningCompletionsBeforeReady":recovery.completed_before(ready.into_std()),
            "verifiedReplicaCopies":copies,
            "verifiedAcknowledgedWritesByPhase":copies.map(|_| [
                healthy.acknowledged().count(), offline.acknowledged().count(), recovery.acknowledged().count()
            ]),
            "verificationError":error,
        })
    );
    if passed {
        Ok(())
    } else {
        Err("rejoin-load verification failed".into())
    }
}

#[tokio::main(flavor = "current_thread")]
pub async fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let (binary, calls) = match args.as_slice() {
        [help] if help == "--help" => {
            println!("{USAGE}");
            return Ok(());
        }
        [binary] => (binary, 32),
        [binary, quick] if quick == "--quick" => (binary, 8),
        _ => return Err(USAGE.into()),
    };
    let binary = PathBuf::from(binary).canonicalize()?;
    if !binary.is_file() {
        return Err("expected a regular forge-service executable".into());
    }
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        biased;
        status = tokio::signal::ctrl_c() => { status?; Err("rejoin-load interrupted".into()) }
        _ = terminate.recv() => Err("rejoin-load terminated".into()),
        result = timeout(RUN_LIMIT, run(&binary, calls)) => result.map_err(|_| "rejoin-load run deadline exceeded")?,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_snapshot_matches_fixture_bytes_and_bounds_the_owed_group() {
        let response = json!({"version":1, "entries":3, "logical_bytes":3 * BYTES,
        "groups":[
            {"group":0, "entries":3, "logical_bytes":3 * BYTES},
            {"group":1, "entries":0, "logical_bytes":0},
        ]});
        let queue = Queue::parse(&response).unwrap();
        assert!(queue.covers_offline(2, 4));
        assert!(!queue.covers_offline(4, 5));
        assert!(!queue.covers_offline(2, 2));
        assert!(!Queue([3, 1]).covers_offline(3, 4));
        let mut wrong = response;
        wrong["groups"][0]["logical_bytes"] = json!(1);
        assert!(Queue::parse(&wrong).is_err());
    }
}

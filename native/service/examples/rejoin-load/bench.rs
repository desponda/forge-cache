#[allow(dead_code)] // Reuse the bounded server lifecycle and private directories.
#[path = "../ram-load/local.rs"]
mod local;
#[path = "pressure.rs"]
mod pressure;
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
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    signal::unix::{SignalKind, signal},
    task::JoinSet,
    time::{Instant, sleep, timeout},
};
use traffic::{BYTES, Blob, LANES, SEED};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const USAGE: &str =
    "rejoin-load FORGE_SERVICE [--quick | --isolation | --pressure | --pressure-local]";
const OWNER_COUNT: usize = 6;
const RETURNING_OWNER: usize = 0;
const SECOND_RETURNING_OWNER: usize = 3;
const ISOLATION_CALLS: usize = 192;
const METRIC_POLL: Duration = Duration::from_millis(50);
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

async fn owner(
    binary: &Path,
    root: &Arc<TrialDir>,
    store: &Path,
    port: u16,
    local_verify: bool,
) -> Result<Node> {
    let mut command = command(binary, &root.0);
    if local_verify {
        command.env("FORGE_LOCAL_VERIFY", "1");
    }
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
async fn queue(binary: &Path, root: &Arc<TrialDir>, actions: &Path) -> Result<Queue> {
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

async fn sample(binary: &Path, root: &Arc<TrialDir>, actions: &Path) -> Result<Queue> {
    let mut command = command(binary, &root.0);
    command.arg("repair-status").arg(actions);
    let mut process = process::Process::start_in(&mut command, root)?;
    let stdout = timeout(Duration::from_secs(3), process.wait()).await??;
    Queue::parse(&serde_json::from_str(&stdout)?)
}

async fn await_drain(
    binary: &Path,
    root: &Arc<TrialDir>,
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

struct Trial {
    root: Arc<TrialDir>,
    actions: PathBuf,
    paths: [PathBuf; OWNER_COUNT],
    owners: Vec<Option<Node>>,
    authority: Node,
    edges: [Node; 2],
    metrics: Option<SocketAddrV4>,
}

impl Trial {
    async fn start(binary: &Path, observe_metrics: bool, local_verify: bool) -> Result<Self> {
        let root = Arc::new(TrialDir::new()?);
        let actions = root.0.join("authority");
        fs::create_dir(&actions)?;
        let paths = std::array::from_fn(|i| root.0.join(format!("owner-{i}")));
        let mut owners = Vec::with_capacity(OWNER_COUNT);
        for store in &paths {
            fs::create_dir(store)?;
            owners.push(Some(owner(binary, &root, store, 0, local_verify).await?));
        }
        let mut launch = command(binary, &root.0);
        enable_repair(&mut launch);
        if local_verify {
            launch.env("FORGE_LOCAL_VERIFY", "1");
        }
        launch
            .arg("cluster")
            .arg(&actions)
            .arg("0")
            .arg(triple(&owners[..3]))
            .arg(triple(&owners[3..]));
        let (authority, metrics) = if observe_metrics {
            launch.env("FORGE_INVENTORY_PORT", "0");
            let (server, address, metrics) = Server::start(launch, &root, Some(" inventory="))
                .await
                .map_err(|e| format!("start action authority: {e}"))?;
            (Node { server, address }, metrics)
        } else {
            (start(launch, &root, "action authority").await?, None)
        };
        let edges = [
            edge(binary, &root, &actions, authority.address).await?,
            edge(binary, &root, &actions, authority.address).await?,
        ];
        Ok(Self {
            root,
            actions,
            paths,
            owners,
            authority,
            edges,
            metrics,
        })
    }
}

async fn warmed_clients(edges: &[Node; 2], probes: &[Blob]) -> Result<[traffic::Client; LANES]> {
    let mut connections = Vec::with_capacity(LANES);
    for lane in 0..LANES {
        connections.push(traffic::warmed_client(edges[lane % 2].address, probes).await?);
    }
    Ok(connections.try_into().expect("four connections"))
}

async fn stop_trial(edges: [Node; 2], authority: Node, owners: Vec<Option<Node>>) -> Result<()> {
    for mut node in edges
        .into_iter()
        .chain([authority])
        .chain(owners.into_iter().flatten())
    {
        node.server.running()?;
        node.server.stop().await?;
    }
    Ok(())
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

    let Trial {
        root,
        actions,
        paths,
        mut owners,
        authority,
        edges,
        ..
    } = Trial::start(binary, false, false).await?;
    let clients = warmed_clients(&edges, &dataset[0][..2]).await?;

    let healthy = timeout(PHASE_LIMIT, traffic::measure(&clients, &dataset[0])).await??;
    phase("healthy", &healthy, calls);
    await_drain(binary, &root, &actions, Duration::from_secs(4)).await?;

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
    let snapshot = queue(binary, &root, &actions).await?;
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
        let node = owner(binary, &root, &paths[RETURNING_OWNER], restart_port, false).await?;
        Ok::<_, Box<dyn std::error::Error>>((node, Instant::now()))
    };
    let writing = timeout(PHASE_LIMIT, traffic::measure(&clients, &dataset[2]));
    let ((returned, ready), recovery) = tokio::try_join!(restart, async { writing.await? })?;
    owners[RETURNING_OWNER] = Some(returned);
    phase("owner_rejoining", &recovery, calls);

    let drained = await_drain(binary, &root, &actions, REPAIR_LIMIT).await?;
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

    stop_trial(edges, authority, owners).await?;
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

#[derive(Debug, PartialEq, Eq)]
struct RepairCounters {
    completed: [u64; 2],
    failed: [u64; 2],
}

impl RepairCounters {
    fn parse(body: &str) -> Result<Self> {
        let counters = |name: &str| -> Result<[u64; 2]> {
            let mut counts = [0; 2];
            for (group, value) in counts.iter_mut().enumerate() {
                let prefix = format!("forge_mirror_repair_{name}_total{{group=\"{group}\"}} ");
                let mut rows = body.lines().filter_map(|line| line.strip_prefix(&prefix));
                *value = rows
                    .next()
                    .ok_or_else(|| format!("missing {prefix}"))?
                    .parse()?;
                if rows.next().is_some() {
                    return Err(format!("duplicate {prefix}").into());
                }
            }
            Ok(counts)
        };
        Ok(Self {
            completed: counters("completions")?,
            failed: counters("failures")?,
        })
    }

    fn check_isolated(&self, expected: u64) -> Result<bool> {
        let [blocked, returned] = self.completed;
        if blocked != 0 || returned > expected {
            return Err(format!("unexpected repair completions {:?}", self.completed).into());
        }
        Ok(returned == expected)
    }
}

async fn repair_counters(address: SocketAddrV4) -> Result<RepairCounters> {
    timeout(Duration::from_secs(2), async {
        const LIMIT: u64 = 16 << 10;
        let mut socket = TcpStream::connect(address).await?;
        socket
            .write_all(format!("GET /metrics HTTP/1.0\r\nHost: {address}\r\n\r\n").as_bytes())
            .await?;
        let mut bytes = Vec::new();
        socket.take(LIMIT + 1).read_to_end(&mut bytes).await?;
        if bytes.len() as u64 > LIMIT {
            return Err("repair metrics exceeded response limit".into());
        }
        let (headers, body) = std::str::from_utf8(&bytes)?
            .split_once("\r\n\r\n")
            .ok_or("malformed repair metrics response")?;
        if headers
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            != Some("200")
        {
            return Err("repair metrics request failed".into());
        }
        RepairCounters::parse(body)
    })
    .await?
}

async fn run_isolation(binary: &Path) -> Result<()> {
    let [blobs, ..] = traffic::corpus(ISOLATION_CALLS)?;
    let per_group = (ISOLATION_CALLS / 2) as u64;
    println!(
        "{}",
        json!({
            "type":"workload", "name":"forge-rejoin-isolation-v1", "binarySha256":local::binary_hash(binary)?,
            "workloadSha256":traffic::fingerprint(&[blobs.clone(), vec![], vec![]]), "host":local::machine(),
            "seed":SEED, "objectBytes":BYTES, "calls":ISOLATION_CALLS, "groups":2, "membersPerGroup":3,
            "edges":2, "clients":LANES, "mirrorAcks":2, "edgeRepair":true,
        })
    );
    let Trial {
        root,
        actions,
        paths,
        mut owners,
        authority,
        edges,
        metrics,
    } = Trial::start(binary, true, false).await?;
    let address = metrics.ok_or("missing authority metrics address")?;
    let clients = warmed_clients(&edges, &blobs[..2]).await?;
    let mut ports = [0; 2];
    for (group, member) in [RETURNING_OWNER, SECOND_RETURNING_OWNER]
        .into_iter()
        .enumerate()
    {
        let mut stopped = owners[member].take().unwrap();
        stopped.server.running()?;
        ports[group] = stopped.address.port();
        stopped.server.stop().await?;
    }
    let offline = timeout(PHASE_LIMIT, traffic::measure(&clients, &blobs)).await??;
    phase("both_groups_offline", &offline, ISOLATION_CALLS);
    if !offline.passed(ISOLATION_CALLS) || offline.acknowledged().count() != ISOLATION_CALLS {
        return Err("isolation requires every fixture write to be acknowledged".into());
    }
    let initial = queue(binary, &root, &actions).await?;
    if initial != Queue([per_group; 2]) {
        return Err(format!("unexpected initial isolation debt {initial:?}").into());
    }
    for (client, blob) in clients.iter().zip(&blobs[..2]) {
        traffic::confirm(&mut client.clone(), blob).await?;
    }
    let before = repair_counters(address).await?;
    if before.completed != [0, 0] {
        return Err("repair completed while both members were offline".into());
    }
    owners[SECOND_RETURNING_OWNER] = Some(
        owner(
            binary,
            &root,
            &paths[SECOND_RETURNING_OWNER],
            ports[1],
            false,
        )
        .await?,
    );
    let ready = Instant::now();
    let (drained, at_drain) = timeout(REPAIR_LIMIT, async {
        loop {
            let counters = repair_counters(address).await?;
            if counters.check_isolated(per_group)? {
                return Ok::<_, Box<dyn std::error::Error>>((Instant::now(), counters));
            }
            sleep(METRIC_POLL).await;
        }
    })
    .await
    .map_err(|_| "second group did not drain while first stayed offline")??;
    let isolated = queue(binary, &root, &actions).await?;
    if isolated != Queue([per_group, 0]) {
        return Err(format!("unexpected debt at isolated drain {isolated:?}").into());
    }
    let stalled_attempts = at_drain.failed[0]
        .checked_sub(before.failed[0])
        .ok_or("blocked-group failure counter regressed")?;

    owners[RETURNING_OWNER] =
        Some(owner(binary, &root, &paths[RETURNING_OWNER], ports[0], false).await?);
    await_drain(binary, &root, &actions, REPAIR_LIMIT).await?;
    let copies = timeout(VERIFY_LIMIT, verify(&owners, blobs)).await??;
    stop_trial(edges, authority, owners).await?;
    println!(
        "{}",
        json!({
            "type":"isolation", "passed":true,
            "initialDebtByGroup":initial.0, "debtAtSecondGroupDrain":isolated.0,
            "finalDebtByGroup":[0,0], "verifiedReplicaCopies":copies,
            "group1ReadyToObservedDrainMs":(drained - ready).as_secs_f64() * 1000.0,
            "group0RepairFailuresFromBeforeGroup1Restart":stalled_attempts,
        })
    );
    Ok(())
}

enum Profile {
    Traffic(usize),
    Isolation,
    Pressure { local_verify: bool },
}

#[tokio::main(flavor = "current_thread")]
pub async fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let (binary, profile) = match args.as_slice() {
        [help] if help == "--help" => {
            println!("{USAGE}");
            return Ok(());
        }
        [binary] => (binary, Profile::Traffic(32)),
        [binary, quick] if quick == "--quick" => (binary, Profile::Traffic(8)),
        [binary, isolation] if isolation == "--isolation" => (binary, Profile::Isolation),
        [binary, pressure] if pressure == "--pressure" => (
            binary,
            Profile::Pressure {
                local_verify: false,
            },
        ),
        [binary, pressure] if pressure == "--pressure-local" => {
            (binary, Profile::Pressure { local_verify: true })
        }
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
        result = timeout(RUN_LIMIT, async {
            match profile {
                Profile::Traffic(calls) => run(&binary, calls).await,
                Profile::Isolation => run_isolation(&binary).await,
                Profile::Pressure { local_verify } => pressure::run(&binary, local_verify).await,
            }
        }) => result.map_err(|_| "rejoin-load run deadline exceeded")?,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isolated_drain_requires_all_returned_group_completions_and_none_elsewhere() {
        let counts = |blocked, returned| RepairCounters {
            completed: [blocked, returned],
            failed: [2, 1],
        };
        assert!(!counts(0, 95).check_isolated(96).unwrap());
        assert!(counts(0, 96).check_isolated(96).unwrap());
        assert!(counts(1, 96).check_isolated(96).is_err());
        assert!(counts(0, 97).check_isolated(96).is_err());
        let body = concat!(
            "forge_mirror_repair_completions_total{group=\"0\"} 0\n",
            "forge_mirror_repair_completions_total{group=\"1\"} 96\n",
            "forge_mirror_repair_failures_total{group=\"0\"} 2\n",
            "forge_mirror_repair_failures_total{group=\"1\"} 1\n",
        );
        assert_eq!(RepairCounters::parse(body).unwrap(), counts(0, 96));
        assert!(RepairCounters::parse(&format!("{body}{body}")).is_err());
        assert!(RepairCounters::parse(body.lines().next().unwrap()).is_err());
    }

    #[test]
    fn isolation_corpus_has_equal_debt_and_both_groups_on_every_lane() {
        let [blobs, ..] = traffic::corpus(ISOLATION_CALLS).unwrap();
        for lane in 0..LANES {
            let lane_counts =
                blobs
                    .iter()
                    .skip(lane)
                    .step_by(LANES)
                    .fold([0; 2], |mut counts, blob| {
                        counts[blob.group()] += 1;
                        counts
                    });
            assert_eq!(lane_counts, [24; 2]);
        }
        assert_eq!([blobs[0].group(), blobs[1].group()], [0, 1]);
    }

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

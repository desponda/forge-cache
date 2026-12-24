//! Real-owner mixed-hit/miss FindMissingBlobs benchmark for static shard groups.
#![forbid(unsafe_code)]

#[allow(dead_code)] // Reuse bounded direct-child supervision and private roots.
#[path = "../ram-load/local.rs"]
mod local;
mod measure;
mod workload;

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
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::Duration,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    time::timeout,
};
use wire::build::bazel::remote::execution::v2 as api;
use workload::{ITEMS, MISSES, SEED, TRACE_ROWS, Trace};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const USAGE: &str = "group-load FORGE_SERVICE [--quick] [--trials=1..8]";
const CONCURRENT_CLIENTS: usize = 8;
const CASE_LIMIT: Duration = Duration::from_secs(45);
const PHASE_LIMIT: Duration = Duration::from_secs(25);

struct Options {
    path: PathBuf,
    calls: usize,
    trials: usize,
}

impl Options {
    fn parse(mut args: impl Iterator<Item = std::ffi::OsString>) -> Result<Self> {
        let path = PathBuf::from(args.next().ok_or(USAGE)?).canonicalize()?;
        if !path.is_file() {
            return Err("expected a regular forge-service executable".into());
        }
        let mut result = Self {
            path,
            calls: 384,
            trials: 1,
        };
        for arg in args {
            match arg.to_str().ok_or(USAGE)? {
                "--quick" => result.calls = 64,
                flag if flag.starts_with("--trials=") => {
                    result.trials = flag["--trials=".len()..].parse()?;
                    if !(1..=8).contains(&result.trials) {
                        return Err(USAGE.into());
                    }
                }
                _ => return Err(USAGE.into()),
            }
        }
        Ok(result)
    }

    fn command(&self, root: &Path) -> Command {
        let mut command = Server::command(&self.path, root);
        command
            .env("FORGE_MAX_BYTES", (1 << 20).to_string())
            .env("FORGE_MAX_OBJECTS", "256")
            .env("FORGE_MAX_PARTS", "256");
        command
    }
}

struct Node {
    role: String,
    process: Server,
}

async fn start(
    nodes: &mut Vec<Node>,
    root: &Arc<TrialDir>,
    command: Command,
    role: String,
) -> Result<SocketAddrV4> {
    let (process, address, _) = Server::start(command, root, None)
        .await
        .map_err(|e| format!("start {role}: {e}"))?;
    nodes.push(Node { role, process });
    Ok(address)
}

fn memory(nodes: &[Node]) -> Result<Value> {
    if !cfg!(target_os = "linux") {
        return Ok(Value::Null);
    }
    let mut values = serde_json::Map::new();
    for node in nodes {
        let pid = node.process.pid();
        let status = fs::read_to_string(format!("/proc/{pid}/status"))
            .map_err(|error| format!("sample {} PID {pid}: {error}", node.role))?;
        values.insert(
            node.role.clone(),
            json!({
                "pid": pid, "rssKiB": kib(&status, "VmRSS:").ok_or("missing VmRSS")?,
                "lifetimeHwmKiB": kib(&status, "VmHWM:").ok_or("missing VmHWM")?,
            }),
        );
    }
    Ok(Value::Object(values))
}

fn kib(status: &str, key: &str) -> Option<u64> {
    let mut words = status
        .lines()
        .find_map(|line| line.strip_prefix(key))?
        .split_whitespace();
    let value = words.next()?.parse().ok()?;
    (words.next()? == "kB" && words.next().is_none()).then_some(value)
}

async fn phase(
    nodes: &[Node],
    address: SocketAddrV4,
    trace: &Arc<Trace>,
    calls: usize,
    lanes: usize,
) -> Result<Value> {
    let mut clients = Vec::with_capacity(lanes);
    for _ in 0..lanes {
        clients.push(workload::connect(address).await?);
    }
    measure::warm(&mut clients, trace).await?;
    let before = memory(nodes)?;
    let traffic = measure::run(clients, trace, calls).await?;
    let after = memory(nodes)?;
    Ok(json!({
        "passed":traffic["passed"], "clients":lanes, "traffic":traffic,
        "memoryBefore":before, "memoryAfter":after,
    }))
}

async fn topology(
    options: &Options,
    trace: &Arc<Trace>,
    groups: usize,
    repeat: usize,
) -> Result<Vec<Value>> {
    let root = Arc::new(TrialDir::new()?);
    let mut nodes = Vec::new();
    let mut triples = Vec::new();
    for group in 0..groups {
        let mut ports = Vec::new();
        for member in 0..3 {
            let role = format!("owner-{group}-{member}");
            let dir = root.0.join(&role);
            fs::create_dir(&dir)?;
            let mut command = options.command(&root.0);
            command.arg(dir).arg("0");
            let address = start(&mut nodes, &root, command, role).await?;
            trace
                .seed(&mut workload::connect(address).await?, groups, group)
                .await?;
            ports.push(address.port().to_string());
        }
        triples.push(ports.join(","));
    }

    let authority = root.0.join("router");
    fs::create_dir(&authority)?;
    let mut command = options.command(&root.0);
    command
        .env("FORGE_CLUSTER_PARALLEL", "1")
        .env("FORGE_MIRROR_ACKS", "3")
        .arg("cluster")
        .arg(authority)
        .arg("0")
        .args(triples);
    let address = start(&mut nodes, &root, command, "router".into()).await?;

    let mut results = Vec::new();
    let clients = if repeat % 2 == 1 {
        [1, CONCURRENT_CLIENTS]
    } else {
        [CONCURRENT_CLIENTS, 1]
    };
    for lanes in clients {
        let result = match timeout(
            PHASE_LIMIT,
            phase(&nodes, address, trace, options.calls, lanes),
        )
        .await
        {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => json!({"passed":false, "clients":lanes, "error": error.to_string()}),
            Err(_) => {
                json!({"passed":false, "clients":lanes, "error":"measurement phase deadline exceeded"})
            }
        };
        results.push(result);
    }

    while let Some(mut node) = nodes.pop() {
        node.process
            .running()
            .map_err(|error| format!("{}: {error}", node.role))?;
        node.process
            .stop()
            .await
            .map_err(|error| format!("stop {}: {error}", node.role))?;
    }
    Ok(results)
}

async fn run(options: &Options) -> Result<()> {
    let trace = Arc::new(Trace::build()?);
    println!(
        "{}",
        json!({
            "type":"workload", "name":"forge-group-load-v1", "binarySha256":local::binary_hash(&options.path)?,
            "host":local::machine(), "traceSha256":trace.fingerprint(), "seed":SEED,
            "traceRows":TRACE_ROWS, "digestsPerCall":ITEMS, "missesPerCall":MISSES, "callsPerPhase":options.calls,
            "parallelRequested":true, "replicaAcks":3, "trialCount":options.trials,
        })
    );
    let mut passed = true;
    for repeat in 1..=options.trials {
        let groups = if repeat % 2 == 1 {
            [1, 2, 4]
        } else {
            [4, 2, 1]
        };
        for groups in groups {
            let trials = match timeout(CASE_LIMIT, topology(options, &trace, groups, repeat)).await
            {
                Ok(Ok(trials)) => trials,
                Ok(Err(error)) => vec![json!({"passed":false, "error":error.to_string()})],
                Err(_) => vec![json!({"passed":false, "error":"topology deadline exceeded"})],
            };
            for outcome in trials {
                passed &= outcome["passed"] == true;
                println!(
                    "{}",
                    json!({"type":"trial", "repeat":repeat, "groups":groups, "result":outcome})
                );
            }
        }
    }
    if passed {
        Ok(())
    } else {
        Err("group-load verification failed".into())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = env::args_os().skip(1).peekable();
    if args.peek().is_some_and(|arg| arg == "--help") {
        println!("{USAGE}");
        return Ok(());
    }
    let options = Options::parse(args)?;
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        biased;
        status = tokio::signal::ctrl_c() => { status?; Err("group-load interrupted".into()) }
        _ = terminate.recv() => Err("group-load terminated".into()),
        result = run(&options) => result,
    }
}

//! Fixed-load comparison of a cluster router and independently addressed edges.
#![forbid(unsafe_code)]

#[allow(dead_code)] // Reuse direct-child supervision from the RAM fixture.
#[path = "../ram-load/local.rs"]
mod local;
mod report;
mod workload;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(clippy::doc_lazy_continuation)] // Upstream protobuf comments.
pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/api.rs"));
}

use local::{Server, TrialDir};
use report::Rss;
use serde_json::{Value, json};
use std::{
    env, fs,
    net::SocketAddrV4,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    signal::unix::{SignalKind, signal},
    time::{MissedTickBehavior, interval_at, timeout},
};
use workload::{Corpus, LANES, OBJECT_BYTES, Op, SEED, connect, lane_endpoint};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const USAGE: &str = "edge-load FORGE_SERVICE [--groups=1|2] [--repeats=1..8] [--quick] [--parallel] [--read-fallback] [--router-only]";
const TRIAL_LIMIT: Duration = Duration::from_secs(120);
const SAMPLE_INTERVAL: Duration = Duration::from_millis(25);

struct Options {
    binary: PathBuf,
    groups: usize,
    repeats: usize,
    cycles: usize,
    parallel: bool,
    read_fallback: bool,
    router_only: bool,
}

impl Options {
    fn parse(mut args: impl Iterator<Item = std::ffi::OsString>) -> Result<Self> {
        let binary = PathBuf::from(args.next().ok_or(USAGE)?).canonicalize()?;
        if !binary.is_file() {
            return Err("FORGE_SERVICE must name an existing executable file".into());
        }
        let mut options = Self {
            binary,
            groups: 1,
            repeats: 1,
            cycles: 32,
            parallel: false,
            read_fallback: false,
            router_only: false,
        };
        for arg in args {
            let arg = arg.to_str().ok_or(USAGE)?;
            match arg {
                "--groups=1" => options.groups = 1,
                "--groups=2" => options.groups = 2,
                "--quick" => options.cycles = 2,
                "--parallel" => options.parallel = true,
                "--read-fallback" => options.read_fallback = true,
                "--router-only" => options.router_only = true,
                arg if arg.starts_with("--repeats=") => {
                    options.repeats = arg["--repeats=".len()..].parse()?;
                    if !(1..=8).contains(&options.repeats) {
                        return Err(USAGE.into());
                    }
                }
                _ => return Err(USAGE.into()),
            }
        }
        Ok(options)
    }

    fn command(&self, root: &Path) -> Command {
        let mut command = Server::command(&self.binary, root);
        command
            .env("FORGE_MAX_BYTES", (32 << 20).to_string())
            .env("FORGE_MAX_OBJECTS", "1024")
            .env("FORGE_MAX_PARTS", "4096");
        command
    }

    fn front(&self, root: &Path) -> Command {
        let mut command = self.command(root);
        if self.parallel {
            command.env("FORGE_CLUSTER_PARALLEL", "1");
        }
        if self.read_fallback {
            command.env("FORGE_CLUSTER_READ_FALLBACK", "1");
        }
        command
    }
}

struct Node {
    role: String,
    proc: Server,
    address: SocketAddrV4,
}

async fn start(
    nodes: &mut Vec<Node>,
    root: &Arc<TrialDir>,
    role: String,
    command: Command,
) -> Result<SocketAddrV4> {
    let (proc, address, _) = Server::start(command, root, None)
        .await
        .map_err(|error| format!("start {role}: {error}"))?;
    nodes.push(Node {
        role,
        proc,
        address,
    });
    Ok(address)
}

async fn trial(options: &Options, corpus: &Arc<Corpus>, edges: usize) -> Result<Value> {
    let root = Arc::new(TrialDir::new()?);
    let authority = root.0.join("authority");
    fs::create_dir(&authority)?;

    let mut nodes = Vec::new();
    for owner in 0..options.groups * 3 {
        let role = format!("owner-{owner}");
        let path = root.0.join(&role);
        fs::create_dir(&path)?;
        let mut command = options.command(&root.0);
        command.arg(path).arg("0");
        start(&mut nodes, &root, role, command).await?;
    }
    let triples: Vec<_> = nodes
        .as_chunks::<3>()
        .0
        .iter()
        .map(|members| {
            format!(
                "{},{},{}",
                members[0].address.port(),
                members[1].address.port(),
                members[2].address.port()
            )
        })
        .collect();
    let mut router = options.front(&root.0);
    router.arg("cluster").arg(&authority).arg("0").args(triples);
    let authority_addr = start(&mut nodes, &root, "authority".into(), router).await?;
    corpus.seed(connect(authority_addr).await?).await?;

    let mut endpoints = Vec::new();
    let mut roles = Vec::new();
    for edge in 0..edges {
        let mut command = options.front(&root.0);
        command
            .arg("cluster-edge")
            .arg(&authority)
            .arg("0")
            .arg(authority_addr.port().to_string());
        let role = format!("edge-{edge}");
        endpoints.push(start(&mut nodes, &root, role.clone(), command).await?);
        roles.push(role);
    }
    if endpoints.is_empty() {
        endpoints.push(authority_addr);
        roles.push("authority".to_owned());
    }

    let mut lanes = Vec::with_capacity(LANES);
    for lane in 0..LANES {
        // Start one distinct HTTP/2 channel per client, including when clients
        // share an endpoint. Clones within a lane share that channel.
        lanes.push(connect(endpoints[lane_endpoint(lane, endpoints.len())]).await?);
    }
    corpus.warm(&lanes).await?;
    let mut processes: Vec<_> = nodes
        .iter()
        .map(|node| (node.role.clone(), node.proc.pid()))
        .collect();
    processes.push(("client".into(), std::process::id()));
    let mut rss = Rss::new(processes);
    rss.sample()?;

    let started = Instant::now();
    let measure = workload::measure(corpus, lanes, endpoints.len());
    tokio::pin!(measure);
    let mut ticker = interval_at(
        tokio::time::Instant::now() + SAMPLE_INTERVAL,
        SAMPLE_INTERVAL,
    );
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let samples = loop {
        tokio::select! {
            biased;
            result = &mut measure => break result?,
            _ = ticker.tick(), if cfg!(target_os = "linux") => rss.sample()?,
        }
    };
    let elapsed = started.elapsed();
    rss.sample()?;
    for node in &mut nodes {
        node.proc
            .running()
            .map_err(|error| format!("{}: {error}", node.role))?;
    }
    while let Some(node) = nodes.pop() {
        node.proc
            .stop()
            .await
            .map_err(|error| format!("stop {}: {error}", node.role))?;
    }
    let expected = LANES * corpus.cycles * Op::ALL.len();
    let passed = samples.len() == expected && samples.iter().all(|sample| sample.error.is_none());
    Ok(json!({
        "passed": passed,
        "expectedCalls": expected,
        "traffic": report::traffic(&samples, elapsed, &roles),
        "rss": rss.report(),
    }))
}

async fn run(options: &Options) -> Result<()> {
    let corpus = Arc::new(Corpus::new(options.cycles));
    let binary_hash = local::binary_hash(&options.binary)?;
    let workload_hash = corpus.checksum();
    let machine = local::machine();
    let mut passed = true;
    for repeat in 1..=options.repeats {
        let modes: &[usize] = if options.router_only {
            &[0]
        } else if repeat % 2 == 1 {
            &[0, 1, 2, 4]
        } else {
            &[4, 2, 1, 0]
        };
        for &edges in modes {
            let result = match timeout(TRIAL_LIMIT, trial(options, &corpus, edges)).await {
                Ok(Ok(result)) => result,
                Ok(Err(error)) => json!({"passed": false, "error": error.to_string()}),
                Err(_) => json!({"passed": false, "error": "trial deadline exceeded"}),
            };
            passed &= result["passed"] == true;
            println!(
                "{}",
                json!({
                    "workload":"forge-edge-load-v1", "binarySha256":binary_hash, "workloadSha256":workload_hash,
                    "machine": machine, "repeat": repeat, "seed": SEED, "edgeEndpoints": edges,
                    "clientEndpoints": edges.max(1), "clientCount":LANES, "groups":options.groups,
                    "cyclesPerClient":options.cycles, "objectBytes":OBJECT_BYTES,
                    "parallel":options.parallel, "readFallback":options.read_fallback,
                    "sampleIntervalMs": cfg!(target_os = "linux").then_some(SAMPLE_INTERVAL.as_millis()),
                    "result":result,
                })
            );
        }
    }
    if passed {
        Ok(())
    } else {
        Err("one or more edge-load trials failed".into())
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
        status = tokio::signal::ctrl_c() => { status?; Err("edge-load interrupted".into()) }
        _ = terminate.recv() => Err("edge-load terminated".into()),
        result = run(&options) => result,
    }
}

//! Same-binary BatchReadBlobs width and duplicate-coalescing comparison.
#![forbid(unsafe_code)]

#[allow(dead_code)] // Reuse bounded child lifetime and private fixture roots.
#[path = "../ram-load/local.rs"]
mod local;
#[allow(dead_code)] // Reuse group-load's closed-loop worker and latency accounting.
#[path = "../group-load/measure.rs"]
mod measure;

mod mixed;
mod restart;
mod verdict;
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
use workload::{Fixture, HITS, ITEMS, SEED, Shape, TRACE_ROWS, Trace};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const USAGE: &str = "readwidth-load FORGE_SERVICE [--quick] [--on-first] [--restart]";
const RUN_LIMIT: Duration = Duration::from_secs(55);
const PHASE_LIMIT: Duration = Duration::from_secs(8);
const OWNER_LIMIT: usize = 8 << 20;

struct Options {
    binary: PathBuf,
    bytes: usize,
    calls: usize,
    on_first: bool,
    restart: bool,
}

impl Options {
    fn parse(mut args: impl Iterator<Item = std::ffi::OsString>) -> Result<Self> {
        let binary = PathBuf::from(args.next().ok_or(USAGE)?).canonicalize()?;
        if !binary.is_file() {
            return Err("expected a regular forge-service executable".into());
        }
        let mut result = Self {
            binary,
            bytes: 32 << 10,
            calls: 32,
            on_first: false,
            restart: false,
        };
        for arg in args {
            match arg.to_str().ok_or(USAGE)? {
                "--quick" => {
                    result.bytes = 8 << 10;
                    result.calls = 8;
                }
                "--on-first" => result.on_first = true,
                "--restart" => result.restart = true,
                _ => return Err(USAGE.into()),
            }
        }
        Ok(result)
    }

    fn command(&self, root: &Path) -> Command {
        let mut command = Server::command(&self.binary, root);
        command
            .env("FORGE_MAX_BYTES", OWNER_LIMIT.to_string())
            .env("FORGE_MAX_OBJECTS", "256")
            .env("FORGE_MAX_PARTS", "1024");
        command
    }
}

struct Node {
    role: String,
    server: Server,
    address: SocketAddrV4,
}

async fn start(command: Command, root: &Arc<TrialDir>, role: String) -> Result<Node> {
    let (server, address, _) = Server::start(command, root, None)
        .await
        .map_err(|e| format!("start {role}: {e}"))?;
    Ok(Node {
        role,
        server,
        address,
    })
}

fn kib(status: &str, field: &str) -> Option<u64> {
    let mut fields = status
        .lines()
        .find_map(|line| line.strip_prefix(field))?
        .split_whitespace();
    let number = fields.next()?.parse().ok()?;
    (fields.next()? == "kB" && fields.next().is_none()).then_some(number)
}

fn memory(owners: &[Node], router: &Node) -> Result<Value> {
    if !cfg!(target_os = "linux") {
        return Ok(Value::Null);
    }
    let processes = std::iter::once(router)
        .chain(owners)
        .map(|node| (node.role.as_str(), node.server.pid()))
        .chain([("client", std::process::id())]);
    let mut values = serde_json::Map::new();
    let mut total = 0u64;
    for (role, pid) in processes {
        let text = fs::read_to_string(format!("/proc/{pid}/status"))
            .map_err(|e| format!("sample {role} PID {pid}: {e}"))?;
        let rss = kib(&text, "VmRSS:").ok_or("missing VmRSS")?;
        let high_water = kib(&text, "VmHWM:").ok_or("missing VmHWM")?;
        total += rss;
        values.insert(
            role.to_owned(),
            json!({"pid":pid, "rssKiB":rss, "lifetimeHwmKiB":high_water}),
        );
    }
    Ok(json!({"processes":values, "rssTotalKiB":total}))
}

async fn phase(
    router: &Node,
    owners: &[Node],
    trace: &Arc<Trace>,
    clients: usize,
    calls: usize,
    bytes: usize,
) -> Result<Value> {
    let mut lanes = Vec::with_capacity(clients);
    for query in trace.queries.iter().take(clients) {
        let mut client = workload::connect(router.address).await?;
        query.call(&mut client).await?;
        lanes.push(client);
    }
    trace.take_item_refusals();
    let before = memory(owners, router)?;
    let traffic = measure::run(lanes, trace, calls).await?;
    let after = memory(owners, router)?;
    let verified = traffic["verified"]
        .as_u64()
        .ok_or("missing measurement count")?;
    let seconds = traffic["seconds"]
        .as_f64()
        .ok_or("missing measurement duration")?;
    Ok(json!({
        "passed":traffic["passed"], "traffic":traffic,
        "refusedResponseItems":trace.take_item_refusals(),
        "verifiedPayloadMiBPerSecond":(verified * HITS as u64 * bytes as u64) as f64 / (1 << 20) as f64 / seconds,
        "memoryBefore":before, "memoryAfter":after,
    }))
}

async fn topology(
    options: &Options,
    fixture: &Fixture,
    traces: &[(Shape, Arc<Trace>); 2],
    groups: usize,
) -> Result<bool> {
    let root = Arc::new(TrialDir::new()?);
    let mut owners = Vec::new();
    let mut triples = Vec::new();
    let mut paths = Vec::new();
    for group in 0..groups {
        let mut ports = Vec::with_capacity(3);
        for member in 0..3 {
            let role = format!("owner-{group}-{member}");
            let dir = root.0.join(&role);
            fs::create_dir(&dir)?;
            let mut command = options.command(&root.0);
            command.arg(&dir).arg("0");
            paths.push(dir);
            let node = start(command, &root, role).await?;
            fixture
                .seed(&mut workload::connect(node.address).await?, groups, group)
                .await?;
            ports.push(node.address.port().to_string());
            owners.push(node);
        }
        triples.push(ports.join(","));
    }

    let mut passed = true;
    for parallel in [options.on_first, !options.on_first] {
        let directory = root.0.join(if parallel { "on" } else { "off" });
        fs::create_dir(&directory)?;
        let mut command = options.command(&root.0);
        command
            .env("FORGE_CLUSTER_PARALLEL", if parallel { "1" } else { "0" })
            .env("FORGE_MIRROR_ACKS", "3")
            .arg("cluster")
            .arg(directory)
            .arg("0")
            .args(&triples);
        let mut router = start(command, &root, "router".into()).await?;
        fixture
            .verify_lengths(&mut workload::connect(router.address).await?)
            .await?;
        for (shape, trace) in traces {
            for clients in [1, 8] {
                let outcome = match timeout(
                    PHASE_LIMIT,
                    phase(
                        &router,
                        &owners,
                        trace,
                        clients,
                        options.calls,
                        options.bytes,
                    ),
                )
                .await
                {
                    Ok(Ok(outcome)) => outcome,
                    Ok(Err(error)) => json!({"passed":false, "error":error.to_string()}),
                    Err(_) => json!({"passed":false, "error":"phase deadline exceeded"}),
                };
                passed &= outcome["passed"] == true;
                println!(
                    "{}",
                    json!({
                        "type":"trial", "groups":groups, "clients":clients,
                        "parallel":parallel, "shape":shape.name(), "result":outcome,
                    })
                );
            }
        }
        router.server.running()?;
        router.server.stop().await?;
    }
    for mut node in owners {
        node.server.running()?;
        node.server.stop().await?;
    }
    println!("{}", verdict::verify(&paths)?);
    Ok(passed)
}

async fn run(options: &Options) -> Result<()> {
    if options.restart {
        return restart::run(&options.binary, options.calls == 8, options.on_first).await;
    }
    let fixture = Fixture::build(options.bytes)?;
    let traces = [
        (Shape::Unique, Arc::new(fixture.trace(Shape::Unique))),
        (Shape::Repeated, Arc::new(fixture.trace(Shape::Repeated))),
    ];
    println!(
        "{}",
        json!({
            "type":"workload", "name":"forge-readwidth-load-v1",
            "binarySha256":local::binary_hash(&options.binary)?, "host":local::machine(),
            "traceSha256":{"unique":traces[0].1.fingerprint(), "repeated":traces[1].1.fingerprint()},
            "callsPerPhase":options.calls, "seed":SEED, "traceRows":TRACE_ROWS,
            "itemsPerCall":ITEMS, "hitsPerCall":HITS, "blobBytes":options.bytes,
            "replicaAcks":3, "parallelFirst":options.on_first, "ownerByteLimit":OWNER_LIMIT,
        })
    );
    let mut passed = true;
    for groups in [1, 2, 4] {
        match topology(options, &fixture, &traces, groups).await {
            Ok(result) => passed &= result,
            Err(error) => {
                passed = false;
                println!(
                    "{}",
                    json!({"type":"topology_error", "groups":groups, "error":error.to_string()})
                );
            }
        }
    }
    if !passed {
        return Err("readwidth-load verification failed".into());
    }
    Ok(())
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
        status = tokio::signal::ctrl_c() => { status?; Err("readwidth-load interrupted".into()) }
        _ = terminate.recv() => Err("readwidth-load terminated".into()),
        result = timeout(RUN_LIMIT, run(&options)) => result.map_err(|_| "readwidth-load run deadline exceeded")?,
    }
}

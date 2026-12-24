#![forbid(unsafe_code)]

#[path = "../../../tests/support/cas_dir.rs"]
mod cas_dir;
#[path = "../../src/codec.rs"]
mod codec;
mod fixture;
mod process;
mod traffic;
#[allow(clippy::doc_lazy_continuation)] // Upstream protobuf comments.
pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/api.rs"));
}

use fixture::{Blob, Fixture};
use process::Process;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    env, fs, io,
    net::{Ipv4Addr, TcpListener},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::Duration,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::watch,
    task::JoinSet,
    time::{Instant, sleep, timeout},
};
use traffic::{Fault, Lane, client, get, put};
use wire::build::bazel::remote::execution::v2 as api;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const ITEMS: usize = 4096; // The service's protobuf preflight uses this limit.
const START: Duration = Duration::from_secs(5);
const PREFILL_LIMIT: Duration = Duration::from_secs(18);
const PREFILL_BUDGET: usize = 144;

struct Cluster {
    binary: PathBuf,
    root: cas_dir::Dir,
    authority: PathBuf,
    owners: Vec<PathBuf>,
}

impl Cluster {
    fn new(binary: PathBuf) -> io::Result<Self> {
        let root = cas_dir::Dir::new();
        fs::set_permissions(&root.0, fs::Permissions::from_mode(0o700))?;
        let authority = root.0.join("authority");
        let owners: Vec<_> = (0..9).map(|i| root.0.join(format!("owner-{i}"))).collect();
        for path in owners.iter().chain([&authority]) {
            fs::create_dir(path)?;
        }
        Ok(Self {
            binary,
            root,
            authority,
            owners,
        })
    }

    fn command(&self) -> Command {
        let mut command = Command::new(&self.binary);
        command
            .env_clear()
            .env("FORGE_MAX_BYTES", (32 << 20).to_string())
            .env("FORGE_MAX_OBJECTS", "1024")
            .env("FORGE_MAX_PARTS", "4096");
        command
    }

    async fn owner(&self, i: usize, port: u16, prefill_source: bool) -> Result<(Process, u16)> {
        let mut command = self.command();
        command.arg(&self.owners[i]).arg(port.to_string());
        if prefill_source {
            command.env("FORGE_PREFILL_SOURCE", "1");
        }
        self.start(&mut command, port).await
    }

    async fn router(&self, port: u16, ports: &[u16]) -> Result<(Process, u16)> {
        let (groups, remainder) = ports.as_chunks::<3>();
        assert!(remainder.is_empty());
        let mut command = self.command();
        command
            .env("FORGE_MIRROR_ACKS", "2")
            .arg("cluster")
            .arg(&self.authority)
            .arg(port.to_string())
            .args(groups.iter().map(|group| triple(group)));
        self.start(&mut command, port).await
    }

    async fn start(&self, command: &mut Command, port: u16) -> Result<(Process, u16)> {
        let mut process = Process::start(command, &self.root.0)?;
        let port = timeout(START, process.ready(port)).await??;
        Ok((process, port))
    }

    fn migration(&self, operation: &str, incoming: &[u16]) -> Command {
        let mut command = self.command();
        command
            .arg(operation)
            .arg(&self.authority)
            .arg("2")
            .arg(triple(incoming));
        command
    }

    async fn finish(&self, incoming: &[u16]) -> Result<String> {
        let mut command = self.migration("finish-growth", incoming);
        command.args(&self.owners);
        let mut process = Process::start(&mut command, &self.root.0)?;
        Ok(timeout(Duration::from_secs(12), process.wait()).await??)
    }

    async fn prefill(&self, incoming: &[u16], degraded: bool) -> Result<CopyWindow> {
        let mut command = self.migration("prefill", incoming);
        command
            .env("FORGE_PREFILL_MIB_PER_SECOND", "1")
            .arg(PREFILL_BUDGET.to_string())
            .args(&self.owners[6..]);
        if degraded {
            command.env("FORGE_PREFILL_DEFER", "1");
        }
        let started = Instant::now();
        let mut process = Process::start(&mut command, &self.root.0)?;
        let segment = self.owners[6].join("payload.v1.seg");
        Ok(timeout(PREFILL_LIMIT, watch_copy(&mut process, &segment, started)).await??)
    }
}

fn triple(ports: &[u16]) -> String {
    let [a, b, c] = ports else {
        unreachable!("expected a triple")
    };
    format!("{a},{b},{c}")
}

struct CopyWindow {
    started: Instant,
    first: (Instant, u64),
    last: (Instant, u64),
    ended: Instant,
    report: String,
}

async fn watch_copy(
    process: &mut Process,
    segment: &Path,
    started: Instant,
) -> io::Result<CopyWindow> {
    let mut first = None;
    let mut last = (started, 0);
    loop {
        let size = match segment.metadata() {
            Ok(metadata) => metadata.len(),
            Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
            Err(error) => return Err(error),
        };
        let now = Instant::now();
        let status = process.poll()?;
        if status.is_none() && size > last.1 {
            last = (now, size);
            first.get_or_insert(last);
        }
        if let Some(status) = status {
            let report = process.report(status)?.trim().to_owned();
            if let Some(first) = first.filter(|first| last.1 > first.1) {
                return Ok(CopyWindow {
                    started,
                    first,
                    last,
                    ended: now,
                    report,
                });
            }
            return Err(io::Error::other(format!(
                "no sustained stage progress: {report}"
            )));
        }
        sleep(process::POLL).await;
    }
}

fn field(report: &str, key: &str) -> Result<usize> {
    let mut values = report
        .split_ascii_whitespace()
        .filter_map(|part| part.split_once('='))
        .filter(|(name, _)| *name == key)
        .map(|(_, value)| value);
    let value = values
        .next()
        .ok_or_else(|| format!("missing {key} in {report}"))?;
    assert!(values.next().is_none(), "duplicate {key} in {report}");
    Ok(value.parse()?)
}

async fn stop_all(router: &mut Process, owners: &mut [Process]) -> Result<()> {
    router.terminate()?;
    timeout(START, router.wait()).await??;
    for owner in owners.iter_mut() {
        owner.terminate()?;
    }
    for owner in owners {
        timeout(START, owner.wait()).await??;
    }
    Ok(())
}

async fn wait_for_copy(port: u16, blobs: &[&Blob]) -> Result<()> {
    let mut missing = blobs.to_vec();
    let mut owner = client(port);
    timeout(Duration::from_secs(8), async {
        while !missing.is_empty() {
            let mut retry = Vec::new();
            for blob in missing {
                match get(&mut owner, blob).await {
                    Ok(()) => {}
                    Err(Fault::Item(5)) => retry.push(blob),
                    Err(error) => return Err(error),
                }
            }
            missing = retry;
            if !missing.is_empty() {
                sleep(Duration::from_millis(50)).await;
            }
        }
        Ok(())
    })
    .await??;
    Ok(())
}

async fn verify_after_growth(router: u16, ports: &[u16], expected: &[&Blob]) -> Result<()> {
    let mut router = client(router);
    let mut owners: Vec<_> = ports.iter().copied().map(client).collect();
    for &blob in expected {
        get(&mut router, blob).await?;
        let group = if blob.moves { 2 } else { blob.group };
        for owner in &mut owners[3 * group..3 * group + 3] {
            get(owner, blob).await?;
        }
        if !blob.moves {
            for target in &mut owners[6..] {
                match get(target, blob).await {
                    Err(Fault::Item(5)) => {}
                    other => return Err(format!("staying digest on new group: {other:?}").into()),
                }
            }
        }
    }
    Ok(())
}

fn ns(start: Instant, end: Instant) -> u64 {
    end.duration_since(start).as_nanos() as u64
}

fn window(lanes: &[Lane], start: Instant, end: Instant, require_success: bool) -> Value {
    let reports: Vec<_> = lanes.iter().map(|lane| lane.report(start, end)).collect();
    if require_success {
        for report in &reports {
            assert!(
                report["successes"].as_u64().unwrap() > 0,
                "lane made no progress: {report}"
            );
        }
    }
    json!({"elapsed_ns": ns(start, end), "lanes": reports})
}

async fn run(binary: PathBuf, degraded: bool) -> Result<Value> {
    let fixture = Arc::new(Fixture::new());
    let cluster = Cluster::new(binary)?;
    let mut owners = Vec::new();
    let mut ports = Vec::new();
    for i in 0..6 {
        let (owner, port) = cluster.owner(i, 0, true).await?;
        owners.push(owner);
        ports.push(port);
    }
    let (mut router, router_port) = cluster.router(0, &ports).await?;
    let reservations = (0..3)
        .map(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)))
        .collect::<io::Result<Vec<_>>>()?;
    for socket in &reservations {
        ports.push(socket.local_addr()?.port());
    }
    assert_eq!(
        ports
            .iter()
            .copied()
            .chain([router_port])
            .collect::<BTreeSet<_>>()
            .len(),
        10
    );

    let mut foreground = client(router_port);
    let mut acknowledged: Vec<_> = fixture.seed.iter().flatten().chain(&fixture.hot).collect();
    for blob in &acknowledged {
        put(&mut foreground, blob).await?;
    }

    let (stop, runs) = watch::channel(false);
    let mut tasks = JoinSet::new();
    let traffic_started = Instant::now();
    for group in 0..2 {
        for writes in [false, true] {
            tasks.spawn(traffic::lane(
                router_port,
                Arc::clone(&fixture),
                group,
                writes,
                runs.clone(),
            ));
        }
    }
    sleep(Duration::from_millis(500)).await;
    let baseline_end = Instant::now();

    if degraded {
        owners[0].terminate()?;
        timeout(START, owners[0].wait()).await??;
    }
    let owner_stopped = Instant::now();
    let copy = cluster.prefill(&ports[6..], degraded).await?;
    let deferred_sources = if degraded {
        let count = field(&copy.report, "deferred_sources")?;
        assert_eq!(count, 1, "prefill did not defer exactly the stopped source");
        count
    } else {
        0
    };
    let copied = field(&copy.report, "copied")?;
    assert!((1..=PREFILL_BUDGET).contains(&copied));
    let prefill_bytes = field(&copy.report, "logical_bytes")?;
    assert!(
        (copied * fixture::FRESH_BYTES..=copied * fixture::SEED_BYTES).contains(&prefill_bytes)
    );

    if degraded {
        owners[0] = cluster.owner(0, ports[0], true).await?.0;
    }
    let rejoined = Instant::now();
    sleep(Duration::from_millis(500)).await;
    let traffic_ended = Instant::now();
    stop.send(true)?;
    let mut lanes = Vec::new();
    while let Some(result) = tasks.join_next().await {
        lanes.push(result??);
    }
    lanes.sort_unstable_by_key(|lane| (lane.group, lane.writes));

    let baseline = window(&lanes, traffic_started, baseline_end, true);
    let overlap = window(&lanes, copy.first.0, copy.last.0, true);
    let outage = degraded.then(|| window(&lanes, owner_stopped, rejoined, true));
    let resumed = window(&lanes, rejoined, traffic_ended, true);
    let overall = window(&lanes, traffic_started, Instant::now(), true);

    let mut attempted_moves = fixture.seed.iter().map(Vec::len).sum::<usize>();
    let mut rejoin_check = Vec::new();
    for lane in lanes.iter().filter(|lane| lane.writes) {
        let blobs = &fixture.fresh[lane.group];
        attempted_moves += blobs[..lane.attempts()]
            .iter()
            .filter(|blob| blob.moves)
            .count();
        for id in lane.acknowledged() {
            acknowledged.push(&blobs[id]);
            if lane.group == 0 {
                rejoin_check.push(&blobs[id]);
            }
        }
    }
    // These moving digests could not have been staged by the completed live pass.
    for blob in &fixture.late {
        put(&mut foreground, blob).await?;
        get(&mut foreground, blob).await?;
        acknowledged.push(blob);
        attempted_moves += 1;
    }
    let repair_started = Instant::now();
    if degraded {
        wait_for_copy(ports[0], &rejoin_check).await?;
    }
    let repair_check_ns = degraded.then(|| ns(repair_started, Instant::now()));
    // Verify the same key immediately before stopping and after running the new generation.
    let probe = &fixture.seed[0][0];
    get(&mut foreground, probe).await?;
    let cutover_started = Instant::now();
    stop_all(&mut router, &mut owners).await?;
    let stopped = Instant::now();
    let finish_report = cluster.finish(&ports[6..]).await?;
    let finished = Instant::now();
    let known_moves = acknowledged.iter().filter(|blob| blob.moves).count();
    assert_eq!(field(&finish_report, "generation")?, 2);
    assert_eq!(field(&finish_report, "copies")?, 3);
    let moved = field(&finish_report, "moved_objects")?;
    let moved_bytes = field(&finish_report, "logical_bytes")?;
    let known_move_bytes: usize = acknowledged
        .iter()
        .filter(|blob| blob.moves)
        .map(|blob| blob.bytes.len())
        .sum();
    assert!((known_moves..=attempted_moves).contains(&moved));
    assert_eq!(
        moved_bytes,
        known_move_bytes + (moved - known_moves) * fixture::FRESH_BYTES
    );
    let caught_up = field(&finish_report, "caught_up")?;
    assert!((fixture.late.len()..=moved).contains(&caught_up));
    assert_eq!(copied + caught_up, moved, "prefill and finish disagree");

    drop(reservations);
    for (i, &port) in ports.iter().enumerate() {
        let owner = cluster.owner(i, port, false).await?.0;
        if i < owners.len() {
            owners[i] = owner;
        } else {
            owners.push(owner);
        }
    }
    router = cluster.router(router_port, &ports).await?.0;
    get(&mut client(router_port), probe).await?;
    let available = Instant::now();

    verify_after_growth(router_port, &ports, &acknowledged).await?;
    stop_all(&mut router, &mut owners).await?;

    Ok(json!({
        "schema_version": 1,
        "workload": "growth-load",
        "outage": degraded,
        "owner_outage": outage,
        "baseline": baseline,
        "prefill_overlap": overlap,
        "after_rejoin": resumed,
        "foreground": overall,
        "prefill": {
            "elapsed_ns": ns(copy.started, copy.ended),
            "first_segment_bytes": copy.first.1,
            "last_segment_bytes": copy.last.1,
            "copied": copied,
            "logical_bytes": prefill_bytes,
            "deferred_sources": deferred_sources,
            "report": copy.report,
        },
        "returning_owner_check_ns": repair_check_ns,
        "cutover": {
            "downtime_ns": ns(cutover_started, available),
            "shutdown_ns": ns(cutover_started, stopped),
            "finish_ns": ns(stopped, finished),
            "startup_and_probe_ns": ns(finished, available),
        },
        "moved_objects": moved,
        "moved_logical_bytes_per_replica": moved_bytes,
        "caught_up": caught_up,
        "verified_acknowledged": acknowledged.len(),
        "verified_acknowledged_bytes": acknowledged.iter().map(|blob| blob.bytes.len()).sum::<usize>(),
    }))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let (binary, degraded) = match args.as_slice() {
        [binary] => (binary, true),
        [binary, mode] if mode == "--healthy-control" => (binary, false),
        _ => return Err("usage: growth-load FORGE_SERVICE [--healthy-control]".into()),
    };
    let binary = Path::new(binary).canonicalize()?;
    let mut terminate = signal(SignalKind::terminate())?;
    let report = tokio::select! {
        report = timeout(Duration::from_secs(75), run(binary, degraded)) => report??,
        _ = terminate.recv() => return Err("interrupted by SIGTERM".into()),
        result = tokio::signal::ctrl_c() => {
            result?;
            return Err("interrupted by SIGINT".into());
        }
    };
    println!("{report}");
    Ok(())
}

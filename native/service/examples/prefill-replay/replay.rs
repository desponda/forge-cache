#[path = "fixture.rs"]
mod fixture;
#[allow(dead_code)]
#[path = "../prefill-load/oracle.rs"]
mod oracle;
#[allow(dead_code)]
#[path = "../growth-load/process.rs"]
mod process;
#[path = "traffic.rs"]
mod traffic;

#[allow(dead_code, clippy::doc_lazy_continuation)]
pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/api.rs"));
}
use self::wire::build::bazel::remote::execution::v2 as api;
use fixture::{Fixture, LATE_COUNT, OBJECT_BYTES, PER_CLASS};
use process::Process;
use serde_json::{Value, json};
use std::{
    env, fs, io,
    net::{Ipv4Addr, TcpListener},
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};
use tokio::{
    signal::unix::{SignalKind, signal},
    time::{sleep, timeout},
};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const BUDGET: usize = 224;
const RATE: usize = 2;
const READY: Duration = Duration::from_secs(10);
const COMMAND: Duration = Duration::from_secs(45);

struct Root(PathBuf);

impl AsRef<std::path::Path> for Root {
    fn as_ref(&self) -> &std::path::Path {
        &self.0
    }
}

impl Root {
    fn new() -> io::Result<Self> {
        let mut builder = fs::DirBuilder::new();
        builder.mode(0o700);
        let temp = env::temp_dir().canonicalize()?;
        for slot in 0..128 {
            let path = temp.join(format!(
                "forge-prefill-replay-{}-{slot}",
                std::process::id()
            ));
            match builder.create(&path) {
                Ok(()) => return Ok(Self(path)),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::other(
            "unable to reserve a private fixture directory",
        ))
    }

    fn dir(&self, name: &str) -> io::Result<PathBuf> {
        let path = self.0.join(name);
        fs::create_dir(&path)?;
        Ok(path)
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Lab {
    binary: PathBuf,
    root: std::sync::Arc<Root>,
    action: PathBuf,
    stores: Vec<PathBuf>,
}

impl Lab {
    fn new(binary: PathBuf) -> Result<Self> {
        let root = std::sync::Arc::new(Root::new()?);
        let action = root.dir("actions")?;
        let stores = (0..9)
            .map(|i| root.dir(&format!("owner-{i}")))
            .collect::<io::Result<_>>()?;
        Ok(Self {
            binary,
            root,
            action,
            stores,
        })
    }

    fn command(&self) -> Command {
        let mut command = Command::new(&self.binary);
        command.env_clear();
        command.env("FORGE_MAX_BYTES", (32 << 20).to_string());
        command.env("FORGE_MAX_OBJECTS", "1024");
        command.env("FORGE_MAX_PARTS", "4096");
        command
    }

    async fn owner(&self, index: usize, port: u16, prefill_source: bool) -> Result<(Process, u16)> {
        let mut command = self.command();
        command.arg(&self.stores[index]).arg(port.to_string());
        if prefill_source {
            command.env("FORGE_PREFILL_SOURCE", "1");
        }
        self.start(&mut command, port).await
    }

    async fn router(&self, port: u16, groups: &[String]) -> Result<(Process, u16)> {
        let mut command = self.command();
        command
            .env("FORGE_MIRROR_ACKS", "3")
            .arg("cluster")
            .arg(&self.action)
            .arg(port.to_string())
            .args(groups);
        self.start(&mut command, port).await
    }

    async fn start(&self, command: &mut Command, port: u16) -> Result<(Process, u16)> {
        let mut process = Process::start_in(command, &self.root)?;
        let port = timeout(READY, process.ready(port)).await??;
        Ok((process, port))
    }

    fn transfer(&self, op: &str, triple: &str) -> Command {
        let mut command = self.command();
        command
            .env("FORGE_PREFILL_MIB_PER_SECOND", RATE.to_string())
            .arg(op)
            .arg(&self.action)
            .arg("2")
            .arg(triple);
        command
    }

    fn prefill(&self, triple: &str, budget: usize) -> io::Result<Process> {
        Process::start_in(
            self.transfer("prefill", triple)
                .arg(budget.to_string())
                .args(&self.stores[6..]),
            &self.root,
        )
    }
}

fn triple(ports: &[u16]) -> String {
    ports
        .iter()
        .map(u16::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn elapsed_ns(start: Instant) -> u64 {
    start.elapsed().as_nanos() as u64
}

fn check_prefill(output: &str, objects: usize, exhausted: bool, elapsed: u64) -> Result<Value> {
    let prefix = format!(
        "copied={objects} logical_bytes={} budget_exhausted={exhausted} pages=",
        objects * OBJECT_BYTES
    );
    let pages: u64 = output
        .trim()
        .strip_prefix(&prefix)
        .filter(|value| !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()))
        .ok_or_else(|| format!("unexpected prefill counters: {}", output.trim()))?
        .parse()?;
    Ok(
        json!({"objects": objects, "logicalBytes": objects * OBJECT_BYTES, "pages": pages, "elapsedNs": elapsed}),
    )
}

fn copy_progress(prefill: &mut Process, segment: &Path) -> Result<Option<u64>> {
    if let Some(status) = prefill.poll()? {
        let output = prefill.report(status)?;
        return Err(format!(
            "prefill exited before the foreground boundary: {}",
            output.trim()
        )
        .into());
    }
    match fs::metadata(segment) {
        Ok(metadata) => Ok(Some(metadata.len())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn first_pass(
    lab: &Lab,
    triple: &str,
    fixture: &Fixture,
    client: &traffic::Client,
) -> Result<(Value, Value)> {
    let start = Instant::now();
    let mut child = lab.prefill(triple, BUDGET)?;
    let segment = lab.stores[6].join("payload.v1.seg");
    let report = timeout(COMMAND, async {
        timeout(Duration::from_secs(15), async {
            while copy_progress(&mut child, &segment)?.unwrap_or(0) == 0 {
                sleep(Duration::from_millis(25)).await;
            }
            Ok::<_, Box<dyn std::error::Error>>(())
        })
        .await??;
        let during =
            traffic::foreground(fixture, client, || copy_progress(&mut child, &segment)).await?;
        let before = during["segmentLengthAtStart"].as_u64().unwrap_or(0);
        let after = during["segmentLengthAtEnd"].as_u64().unwrap_or(0);
        if before == 0 || after <= before {
            return Err("foreground window did not bracket destination growth".into());
        }
        let output = child.wait().await?;
        let first = check_prefill(&output, BUDGET, true, elapsed_ns(start))?;
        Ok::<_, Box<dyn std::error::Error>>((during, first))
    })
    .await;
    report?
}

async fn measure(binary: PathBuf) -> Result<Value> {
    let fixture = Fixture::new().await?;
    let lab = Lab::new(binary)?;
    let mut owners = Vec::new();
    let mut ports = Vec::new();
    for index in 0..6 {
        let (owner, port) = lab.owner(index, 0, true).await?;
        owners.push(owner);
        ports.push(port);
    }
    let mut groups = ports
        .as_chunks::<3>()
        .0
        .iter()
        .map(|group| triple(group))
        .collect::<Vec<_>>();
    let (router, port) = lab.router(0, &groups).await?;
    let seed = fixture.groups.iter().flatten().collect::<Vec<_>>();
    let mut client = traffic::client(port);
    traffic::upload(&mut client, &seed).await?;
    traffic::audit(&mut client, &seed, |_| true).await?;

    let reserved = (0..3)
        .map(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)))
        .collect::<io::Result<Vec<_>>>()?;
    let incoming = reserved
        .iter()
        .map(|listener| listener.local_addr().map(|address| address.port()))
        .collect::<io::Result<Vec<_>>>()?;
    let baseline = traffic::foreground(&fixture, &client, || Ok(None)).await?;
    let added = triple(&incoming);
    let (during, first) = first_pass(&lab, &added, &fixture, &client).await?;

    let late = fixture.late.iter().collect::<Vec<_>>();
    traffic::upload(&mut client, &late).await?;
    traffic::audit(&mut client, &late, |_| true).await?;
    let resume_start = Instant::now();
    let resume_report = timeout(COMMAND, lab.prefill(&added, 4096)?.wait()).await??;
    let resumed = check_prefill(
        &resume_report,
        2 * PER_CLASS - BUDGET,
        false,
        elapsed_ns(resume_start),
    )?;
    drop(client);
    drop(router);
    owners.clear();

    let all = seed.iter().chain(&late).copied().collect::<Vec<_>>();
    let moved = all.iter().filter(|blob| blob.moves).count();
    let finish_start = Instant::now();
    let mut finish = Process::start_in(
        lab.transfer("finish-growth", &added).args(&lab.stores),
        &lab.root,
    )?;
    let response = timeout(COMMAND, finish.wait()).await??;
    let finish_ns = elapsed_ns(finish_start);
    let expected = format!(
        "generation=2 scanned_entries={} moved_objects={moved} logical_bytes={} copies=3 caught_up={LATE_COUNT}",
        all.len() * 3,
        moved * OBJECT_BYTES
    );
    if response.trim() != expected {
        return Err(format!("unexpected reconciliation result: {}", response.trim()).into());
    }

    drop(reserved);
    ports.extend(incoming);
    for (index, &owner_port) in ports.iter().enumerate() {
        owners.push(lab.owner(index, owner_port, false).await?.0);
    }
    groups.push(added);
    let (_expanded, _) = lab.router(port, &groups).await?;
    traffic::audit(&mut traffic::client(port), &all, |_| true).await?;
    for &owner_port in &ports[6..] {
        traffic::audit(&mut traffic::client(owner_port), &all, |blob| blob.moves).await?;
    }
    Ok(json!({
        "workload": "native-prefill-impact-v1", "weights": [1, 1, 2],
        "lanes": traffic::LANES, "windowMs": traffic::WINDOW_MS, "objectBytes": OBJECT_BYTES,
        "seededObjects": seed.len(), "prefillMiBPerSecond": RATE,
        "baseline": baseline, "during": during, "firstPass": first, "resumed": resumed,
        "reconciliation": {"elapsedNs": finish_ns, "caughtUpObjects": LATE_COUNT,
            "caughtUpLogicalBytes": LATE_COUNT * OBJECT_BYTES, "movedObjects": moved,
            "movedLogicalBytes": moved * OBJECT_BYTES},
        "verifiedPayloads": all.len()
    }))
}

pub async fn run() -> Result<()> {
    let mut args = env::args_os().skip(1);
    let binary = args
        .next()
        .filter(|_| args.next().is_none())
        .ok_or("usage: prefill-replay FORGE_SERVICE")?;
    let binary = Path::new(&binary).canonicalize()?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let report = tokio::select! {
        result = timeout(Duration::from_secs(180), measure(binary)) => result??,
        _ = terminate.recv() => return Err("interrupted by SIGTERM".into()),
        _ = interrupt.recv() => return Err("interrupted by SIGINT".into()),
    };
    println!("{report}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefill_reply_must_match_checkpoint_plan() {
        let valid = "copied=224 logical_bytes=14680064 budget_exhausted=true pages=3\n";
        assert_eq!(check_prefill(valid, 224, true, 42).unwrap()["pages"], 3);
        assert!(check_prefill(valid, 32, false, 42).is_err());
        assert!(check_prefill(&valid.replace("pages=3", "pages=3 extra"), 224, true, 42).is_err());
    }
}

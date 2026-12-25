#[path = "fixture.rs"]
mod fixture;
#[path = "traffic.rs"]
mod traffic;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    include!(concat!(env!("OUT_DIR"), "/api.rs"));
}

use crate::support::{Exit, Service, TestRoot};
use fixture::{
    Blob, FAULT_ROWS, Fixture, OBJECT_BYTES, PAGE_ROWS, SEED_COUNT, capture, check_page,
};
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use serde_json::{Map, Value, json};
use std::{
    io::{self, Read, Write},
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};
use tokio::{
    signal::unix::{SignalKind, signal},
    time::{sleep, timeout},
};
use wire::build::bazel::remote::execution::v2 as api;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const TOTAL: Duration = Duration::from_secs(90);
const READY: Duration = Duration::from_secs(10);
const COMMAND: Duration = Duration::from_secs(15);
const STOP: Duration = Duration::from_secs(3);
const STDOUT_LIMIT: usize = 262_144;

fn require(condition: bool, message: &str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(message.to_owned().into())
    }
}

#[derive(Clone, Copy)]
enum Mode {
    Serial,
    Parallel,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Self::Serial => "serial",
            Self::Parallel => "parallel",
        }
    }
}

struct Lab {
    root: TestRoot,
    owners: [PathBuf; 3],
    action: PathBuf,
    binary: PathBuf,
    deadline: Instant,
}

impl Lab {
    fn new(binary: PathBuf, deadline: Instant) -> Result<Self> {
        let root = TestRoot::new()?;
        let owners = [
            root.store("owner-0")?,
            root.store("owner-1")?,
            root.store("owner-2")?,
        ];
        let action = root.store("actions")?;
        Ok(Self {
            root,
            owners,
            action,
            binary,
            deadline,
        })
    }

    fn command(&self) -> Command {
        let mut command = Command::new(&self.binary);
        command
            .env_clear()
            .env("FORGE_MAX_BYTES", (32 << 20).to_string())
            .env("FORGE_MAX_OBJECTS", "1024")
            .env("FORGE_MAX_PARTS", "8192");
        command
    }

    fn start_owner(&self, owner: usize, port: u16) -> Result<Service> {
        let mut command = self.command();
        command
            .arg(self.owners[owner].canonicalize()?)
            .arg(port.to_string())
            .env("FORGE_PREFILL_SOURCE", "1");
        let process = self.root.start_until(command, READY, self.deadline)?;
        require(
            port == 0 || process.ready.address.port() == port,
            "owner reopened on wrong port",
        )?;
        Ok(process)
    }

    fn start_router(&self, [a, b, c]: [u16; 3]) -> Result<Service> {
        let mut command = self.command();
        command
            .arg("cluster")
            .arg(self.action.canonicalize()?)
            .arg("0")
            .arg(format!("{a},{b},{c}"))
            .env("FORGE_MIRROR_ACKS", "3");
        Ok(self.root.start_until(command, READY, self.deadline)?)
    }

    async fn scrub(
        &self,
        mode: Mode,
        limit: usize,
        cursor: &str,
    ) -> Result<(Instant, Instant, Exit, Vec<u8>)> {
        let remaining = self
            .deadline
            .saturating_duration_since(Instant::now())
            .min(COMMAND);
        require(!remaining.is_zero(), "scrub command deadline expired")?;
        let mut command = self.command();
        command
            .arg("scrub")
            .arg(self.action.canonicalize()?)
            .args(["1", "0", &limit.to_string(), cursor])
            .env(
                "FORGE_SCRUB_PARALLEL",
                match mode {
                    Mode::Serial => "0",
                    Mode::Parallel => "1",
                },
            );
        let (mut reader, writer) = io::pipe()?;
        fcntl_setfl(&reader, fcntl_getfl(&reader)? | OFlags::NONBLOCK)?;
        let begin = Instant::now();
        let (result, stdout) = timeout(remaining, async {
            let mut report = self.root.start_report(command, writer)?;
            let mut stdout = Vec::new();
            let mut buffer = [0; 8192];
            let mut eof = false;
            let mut exit = None;
            loop {
                for _ in 0..8 {
                    match reader.read(&mut buffer) {
                        Ok(0) => {
                            eof = true;
                            break;
                        }
                        Ok(n) if stdout.len() + n <= STDOUT_LIMIT => {
                            stdout.extend_from_slice(&buffer[..n])
                        }
                        Ok(_) => return Err(io::Error::other("scrub report exceeds 256 KiB")),
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                        Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                        Err(error) => return Err(error),
                    }
                }
                if exit.is_none() {
                    exit = report.try_wait()?;
                }
                if eof && let Some(exit) = exit {
                    return Ok((exit, stdout));
                }
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await??;
        Ok((begin, Instant::now(), result, stdout))
    }

    fn capture(&self, count: usize) -> Result<fixture::Capture> {
        let owners: Vec<_> = self.owners[..count].iter().map(PathBuf::as_path).collect();
        capture(&owners, &self.action, self.deadline)
    }
}

struct Page {
    begin: Instant,
    end: Instant,
    report: Value,
}

async fn page(lab: &Lab, mode: Mode, limit: usize, cursor: &str) -> Result<Page> {
    let (begin, end, exit, output) = lab.scrub(mode, limit, cursor).await?;
    if !exit.status.success() || !exit.stderr.is_empty() {
        return Err(format!("scrub failed at {cursor}: {exit:?}").into());
    }
    Ok(Page {
        begin,
        end,
        report: serde_json::from_slice(&output)?,
    })
}

async fn walk(
    lab: &Lab,
    mode: Mode,
    entries: &[&Blob],
    ports: [u16; 3],
    limit: usize,
    cursor: &str,
) -> Result<Vec<Page>> {
    let mut cursor = cursor.to_owned();
    let mut pages = Vec::new();
    let count = entries.len().div_ceil(limit);
    for (i, expected) in entries.chunks(limit).enumerate() {
        let result = page(lab, mode, limit, &cursor).await?;
        cursor = check_page(&result.report, expected, ports, i + 1 == count, &cursor)?.to_owned();
        pages.push(result);
    }
    Ok(pages)
}

async fn measure(
    lab: &Lab,
    mode: Mode,
    router: &traffic::Client,
    fixture: &Fixture,
    ports: [u16; 3],
) -> Result<Value> {
    let entries = fixture::sorted(fixture.seed.iter());
    let (pages, active) = traffic::with_readers(
        router,
        &fixture.seed,
        walk(lab, mode, &entries, ports, PAGE_ROWS, "start"),
    )
    .await?;
    require(pages.len() == 8, "scrub did not cover eight timed pages")?;
    let begin = pages[1].begin;
    let end = pages.last().unwrap().end;
    let elapsed = end - begin;
    require(
        !elapsed.is_zero() && elapsed <= COMMAND,
        "invalid active scrub comparison window",
    )?;
    let mut foreground = active.summarize(begin, end)?;
    let inner: Vec<_> = pages[1..]
        .iter()
        .map(|page| (page.begin, page.end))
        .collect();
    let overlap = active.overlap(&inner);
    require(
        overlap.iter().all(|&count| count > 0),
        "foreground lane made no verified progress during a scrub command",
    )?;
    foreground["commandOverlapByLane"] = json!(overlap);
    let (control_begin, control) = traffic::with_readers(router, &fixture.seed, async {
        let begin = Instant::now();
        let ms = elapsed.as_nanos().div_ceil(1_000_000) as u64;
        sleep(Duration::from_millis(ms + 2)).await;
        Ok(begin)
    })
    .await?;
    let baseline = control.summarize(control_begin, control_begin + elapsed)?;
    let wall = end - pages[0].begin;
    let wall_ns = wall.as_nanos() as u64;
    let logical = SEED_COUNT * OBJECT_BYTES;
    let verified = 3 * logical;
    let rate = |count| count as f64 * 1e9 / wall_ns as f64;
    Ok(json!({
        "baseline": baseline, "foreground": foreground,
        "scrub": {
            "wallNs": wall_ns,
            "pageNs": pages.iter().map(|page| (page.end - page.begin).as_nanos() as u64).collect::<Vec<_>>(),
            "checked": SEED_COUNT, "logicalBytes": logical, "verifiedCopyLogicalBytes": verified,
            "objectsPerSecond": rate(SEED_COUNT), "logicalBytesPerSecond": rate(logical),
            "verifiedCopyLogicalBytesPerSecond": rate(verified),
        },
    }))
}

fn crash(service: &mut Service) -> Result<()> {
    let exit = service.crash(STOP)?;
    require(
        exit.status.signal() == Some(9),
        &format!("owner did not exit on SIGKILL: {exit:?}"),
    )
}

async fn refused(lab: &Lab, cursor: &str) -> Result<()> {
    let (_, _, exit, stdout) = lab.scrub(Mode::Parallel, FAULT_ROWS, cursor).await?;
    require(
        exit.status.code() == Some(1)
            && stdout.is_empty()
            && [
                "scrub inventory RPC failed for group 0",
                "scrub inventory RPC timed out for group 0",
            ]
            .iter()
            .any(|expected| exit.stderr.contains(expected)),
        &format!("expected bounded group 0 inventory refusal, got {exit:?}"),
    )
}

async fn faults(
    lab: &Lab,
    owners: &mut [Service; 3],
    router: &mut traffic::Client,
    ports: [u16; 3],
    fixture: &Fixture,
) -> Result<Value> {
    for (i, port) in ports.into_iter().enumerate() {
        let partial: Vec<_> = fixture
            .partial
            .iter()
            .filter(|blob| blob.present(i))
            .collect();
        traffic::upload(&mut traffic::client(port), &partial).await?;
    }
    let before = lab.capture(3)?;
    let ledger = fixture.ledger();
    let head = page(lab, Mode::Serial, FAULT_ROWS, "start").await?.report;
    let cursor = check_page(&head, &ledger[..FAULT_ROWS], ports, false, "start")?;
    let parallel = page(lab, Mode::Parallel, FAULT_ROWS, "start").await?.report;
    require(head == parallel, "serial and parallel scrub head differs")?;
    require(lab.capture(3)? == before, "head check changed files")?;

    crash(&mut owners[1])?;
    crash(&mut owners[2])?;
    let survived = lab.capture(1)?;
    refused(lab, cursor).await?;
    traffic::audit(router, &[&fixture.seed[0]], |_| true).await?;
    require(
        lab.capture(1)? == survived,
        "simultaneous outage changed surviving files",
    )?;

    owners[1] = lab.start_owner(1, ports[1])?;
    let two_live = lab.capture(2)?;
    refused(lab, cursor).await?;
    require(
        lab.capture(2)? == two_live,
        "partial rejoin changed surviving files",
    )?;

    owners[2] = lab.start_owner(2, ports[2])?;
    let recovered = lab.capture(3)?;
    let resumed = walk(
        lab,
        Mode::Parallel,
        &ledger[FAULT_ROWS..],
        ports,
        FAULT_ROWS,
        cursor,
    )
    .await?;
    require(
        lab.capture(3)? == recovered,
        "resumed scrub changed recovered files",
    )?;
    let partial: Vec<_> = fixture.partial.iter().collect();
    for (i, port) in ports.into_iter().enumerate() {
        traffic::audit(&mut traffic::client(port), &partial, |blob| blob.present(i)).await?;
    }

    let partial_copies: u32 = fixture
        .partial
        .iter()
        .map(|blob| blob.mask.count_ones())
        .sum();
    let mut missing = 0;
    for result in std::iter::once(&head).chain(resumed.iter().map(|page| &page.report)) {
        for entry in result["replicas"]
            .as_array()
            .ok_or("missing scrub replicas")?
        {
            missing += entry["missing"].as_u64().ok_or("missing replica count")?;
        }
    }
    require(
        missing == (partial.len() * 3) as u64 - u64::from(partial_copies),
        "partial copy ledger mismatch",
    )?;
    let pages: Vec<_> = resumed.iter().map(|page| &page.report["scanned"]).collect();
    Ok(json!({
        "partialDigests": partial.len(), "partialCopies": partial_copies, "missingCopies": missing,
        "simultaneousStoppedOwners": 2, "failedResumes": 2, "beforeLossRows": head["scanned"],
        "resumedPageRows": pages, "unchangedFiles": true,
    }))
}

async fn replay(binary: PathBuf, modes: [Mode; 2], deadline: Instant) -> Result<Value> {
    let fixture = Fixture::new().await?;
    let lab = Lab::new(binary, deadline)?;
    let mut owners = [
        lab.start_owner(0, 0)?,
        lab.start_owner(1, 0)?,
        lab.start_owner(2, 0)?,
    ];
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let mut router = lab.start_router(ports)?;
    let mut client = traffic::client(router.ready.address.port());
    let seed: Vec<_> = fixture.seed.iter().collect();
    traffic::upload(&mut client, &seed).await?;
    let before = lab.capture(3)?;
    let mut cases = Map::new();
    for mode in modes {
        cases.insert(
            mode.name().into(),
            measure(&lab, mode, &client, &fixture, ports).await?,
        );
    }
    require(
        lab.capture(3)? == before,
        "timed paired sweeps changed files",
    )?;
    let fault = faults(&lab, &mut owners, &mut client, ports, &fixture).await?;
    crash(&mut router)?;
    for owner in &mut owners {
        crash(owner)?;
    }
    Ok(json!({
        "workload": "native-scrub-load-v2",
        "seedCount": SEED_COUNT, "objectBytes": OBJECT_BYTES, "throughputPageRows": PAGE_ROWS,
        "faultPageRows": FAULT_ROWS, "lanes": traffic::LANES, "thinkMs": traffic::THINK_MS,
        "order": modes.map(Mode::name), "withinModeOrder": ["scrub", "baseline"],
        "cases": cases, "fault": fault,
    }))
}

pub async fn run() -> Result<()> {
    const USAGE: &str = "usage: scrub-replay BINARY [serial-first|parallel-first]";
    let mut args = std::env::args_os().skip(1);
    let binary = args.next().ok_or(USAGE)?;
    let order = args.next();
    require(args.next().is_none(), USAGE)?;
    let modes = match order.as_deref() {
        None => [Mode::Serial, Mode::Parallel],
        Some(order) if order == "serial-first" => [Mode::Serial, Mode::Parallel],
        Some(order) if order == "parallel-first" => [Mode::Parallel, Mode::Serial],
        _ => return Err(USAGE.into()),
    };
    let binary = Path::new(&binary).canonicalize()?;
    require(binary.is_file(), "service binary is not a regular file")?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let deadline = Instant::now() + TOTAL;
    let report = tokio::select! {
        result = timeout(TOTAL, replay(binary, modes, deadline)) => result.map_err(|_| "scrub load exceeded 90 seconds")??,
        _ = interrupt.recv() => return Err("interrupted by SIGINT".into()),
        _ = terminate.recv() => return Err("interrupted by SIGTERM".into()),
    };
    writeln!(io::stdout().lock(), "{report}")?;
    Ok(())
}

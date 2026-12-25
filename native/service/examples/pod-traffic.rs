//! Bounded foreground CAS traffic for the disposable k3s guest.
#![forbid(unsafe_code)]

#[path = "pod-traffic/wire.rs"]
mod wire;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use serde_json::{Value, json};
use std::{
    env, fmt, fs,
    future::Future,
    io::{self, Write},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::{Instant, sleep_until};
use tonic::Code;
use wire::{Blob, Client, READ_BATCH};

const USAGE: &str =
    "pod-traffic PORT FIRST SECONDS STOP_FILE (FIRST >= 48, SECONDS 1..=90, STOP_FILE absolute)";
const BLOB_BYTES: usize = 128 << 10;
const SEEDS: usize = 32;
const MAX_WRITES: u64 = 128;
const MAX_ROUNDS: u64 = 180;
const INTERVAL: Duration = Duration::from_millis(500);
const STARTUP: Duration = Duration::from_secs(8);
const AUDIT: Duration = Duration::from_secs(12);

type Result<T> = std::result::Result<T, Failure>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Timing {
    OnTime,
    Late,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Failure {
    Deadline,
    Outage(Code),
    Pressure,
    Rpc(Code),
    Integrity(&'static str),
    Local(&'static str),
}

impl Failure {
    fn is_outage(self) -> bool {
        matches!(self, Self::Deadline | Self::Outage(_))
    }

    fn is_transient(self) -> bool {
        self.is_outage() || self == Self::Pressure
    }

    fn label(self) -> &'static str {
        match self {
            Self::Deadline => "deadline",
            Self::Outage(_) => "transport",
            Self::Pressure => "pressure",
            Self::Rpc(_) => "rpc",
            Self::Integrity(_) => "integrity",
            Self::Local(_) => "local",
        }
    }

    fn code(self) -> Option<i32> {
        match self {
            Self::Outage(code) | Self::Rpc(code) => Some(code as i32),
            Self::Pressure => Some(Code::ResourceExhausted as i32),
            Self::Deadline => Some(Code::DeadlineExceeded as i32),
            Self::Integrity(_) | Self::Local(_) => None,
        }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Integrity(reason) | Self::Local(reason) => out.write_str(reason),
            failure => write!(out, "{} {:?}", failure.label(), failure.code()),
        }
    }
}

struct Options {
    port: u16,
    first: u64,
    window: Duration,
    marker: PathBuf,
}

impl Options {
    fn parse(args: &[&str]) -> Option<Self> {
        let [port, first, seconds, marker] = *args else {
            return None;
        };
        let port = port.parse::<u16>().ok().filter(|port| *port != 0)?;
        let first = first.parse::<u64>().ok().filter(|first| *first >= 48)?;
        first.checked_add(MAX_WRITES - 1)?;
        let seconds = seconds
            .parse::<u64>()
            .ok()
            .filter(|seconds| (1..=90).contains(seconds))?;
        let marker = PathBuf::from(marker);
        marker.is_absolute().then_some(Self {
            port,
            first,
            marker,
            window: Duration::from_secs(seconds),
        })
    }
}

fn stop_requested(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(true),
        Ok(_) => Err(Failure::Local("stop marker must be a regular file")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err(Failure::Local("cannot inspect stop marker")),
    }
}

fn log(row: Value) -> Result<()> {
    let mut output = io::stdout().lock();
    writeln!(output, "{row}")
        .and_then(|()| output.flush())
        .map_err(|_| Failure::Local("cannot write traffic receipt"))
}

fn micros(duration: Duration) -> u64 {
    duration.as_micros() as u64
}

#[derive(Default)]
struct Samples {
    successes: Vec<u64>,
    late: Vec<u64>,
    failures: Vec<u64>,
}

impl Samples {
    fn report(&self) -> Value {
        fn timing(samples: &[u64]) -> Value {
            let mut sorted = samples.to_vec();
            sorted.sort_unstable();
            let at = |percent: usize| {
                let rank = (sorted.len() * percent).div_ceil(100);
                rank.checked_sub(1).map(|index| sorted[index])
            };
            json!({ "count": sorted.len(), "p50_us": at(50), "p95_us": at(95), "p99_us": at(99) })
        }
        json!({
            "ok": timing(&self.successes),
            "late": timing(&self.late),
            "failed": timing(&self.failures),
        })
    }
}

#[derive(Default)]
struct Outages {
    active: Option<Instant>,
    started: u64,
    recovered: u64,
}

impl Outages {
    fn observe(&mut self, failure: Failure, at: Instant) {
        if failure.is_outage() && self.active.is_none() {
            self.active = Some(at);
            self.started += 1;
        }
    }

    fn recover(&mut self, at: Instant) -> Option<u64> {
        let started = self.active.take()?;
        self.recovered += 1;
        Some(micros(at.duration_since(started)))
    }
}

struct Acknowledged {
    index: u64,
    digest: String,
    read_back: bool,
}

struct Run {
    start: Instant,
    outage: Outages,
    rounds: u64,
    seed_sweeps: u64,
    attempted_writes: u64,
    attempts_without_ack: u64,
    audited: usize,
    ledger: Vec<Acknowledged>,
    connect: Samples,
    seed: Samples,
    write: Samples,
    readback: Samples,
}

#[derive(Clone, Copy)]
enum Operation {
    Connect,
    Seed,
    Write,
    Readback,
    AuditSeed,
    AuditAck,
}

impl Operation {
    fn label(self) -> &'static str {
        match self {
            Self::Connect => "connect",
            Self::Seed => "seed_read",
            Self::Write => "write",
            Self::Readback => "readback",
            Self::AuditSeed => "audit_seed",
            Self::AuditAck => "audit_ack",
        }
    }
}

impl Run {
    fn new(start: Instant) -> Self {
        Self {
            start,
            outage: Outages::default(),
            rounds: 0,
            seed_sweeps: 0,
            attempted_writes: 0,
            attempts_without_ack: 0,
            audited: 0,
            ledger: Vec::new(),
            connect: Samples::default(),
            seed: Samples::default(),
            write: Samples::default(),
            readback: Samples::default(),
        }
    }

    fn event(&self, mut row: Value) -> Result<()> {
        row["schema"] = json!("forge-pod-traffic-v1");
        row["t_us"] = json!(micros(self.start.elapsed()));
        log(row)
    }

    async fn attempt<T>(
        &mut self,
        phase: &'static str,
        op: Operation,
        first_index: Option<u64>,
        request: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let start = Instant::now();
        let result = request.await;
        self.record_attempt(
            phase,
            op,
            first_index,
            start.elapsed(),
            result
                .as_ref()
                .map(|_| Timing::OnTime)
                .map_err(|error| *error),
        )?;
        result
    }

    fn record_attempt(
        &mut self,
        phase: &'static str,
        op: Operation,
        first_index: Option<u64>,
        elapsed: Duration,
        result: Result<Timing>,
    ) -> Result<()> {
        let elapsed = micros(elapsed);
        if phase == "traffic" {
            let samples = match op {
                Operation::Connect => &mut self.connect,
                Operation::Seed => &mut self.seed,
                Operation::Write => &mut self.write,
                Operation::Readback => &mut self.readback,
                Operation::AuditSeed | Operation::AuditAck => unreachable!(),
            };
            match result {
                Err(error) => {
                    samples.failures.push(elapsed);
                    self.outage.observe(error, Instant::now());
                }
                Ok(Timing::OnTime) => samples.successes.push(elapsed),
                Ok(Timing::Late) => samples.late.push(elapsed),
            }
        }
        let outcome = match result {
            Ok(Timing::OnTime) => "ok",
            Ok(Timing::Late) => "late",
            Err(error) => error.label(),
        };
        self.event(json!({
            "event": "attempt", "phase": phase, "op": op.label(),
            "index": first_index, "latency_us": elapsed,
            "outcome": outcome, "grpc_code": result.err().and_then(Failure::code),
        }))
    }

    async fn seed_sweep(
        &mut self,
        phase: &'static str,
        op: Operation,
        client: &mut Client,
        seeds: &[Blob],
        deadline: Instant,
    ) -> Result<()> {
        for (batch, blobs) in seeds.chunks(READ_BATCH).enumerate() {
            self.attempt(
                phase,
                op,
                Some((batch * READ_BATCH) as u64),
                wire::read(client, blobs, deadline),
            )
            .await?;
        }
        Ok(())
    }

    fn acknowledge(&mut self, index: u64, digest: String) -> Result<()> {
        // Record a valid server acknowledgement before its readback attempt.
        self.event(
            json!({ "event": "ack", "index": index, "sha256": digest, "bytes": BLOB_BYTES }),
        )?;
        self.ledger.push(Acknowledged {
            index,
            digest,
            read_back: false,
        });
        Ok(())
    }

    fn record_write_result(
        &mut self,
        index: u64,
        digest: String,
        elapsed: Duration,
        result: Result<Timing>,
    ) -> Result<()> {
        self.record_attempt("traffic", Operation::Write, Some(index), elapsed, result)?;
        if let Err(error) = result {
            self.attempts_without_ack += 1;
            self.event(json!({
                "event": "unacknowledged", "index": index, "sha256": digest, "outcome": error.label(),
            }))?;
            return Err(error);
        }
        self.acknowledge(index, digest)
    }

    async fn read_pending(&mut self, client: &mut Client, deadline: Instant) -> Result<()> {
        let Some(index) = self
            .ledger
            .last()
            .filter(|entry| !entry.read_back)
            .map(|entry| entry.index)
        else {
            return Ok(());
        };
        let blob = Blob::at(index);
        self.attempt(
            "traffic",
            Operation::Readback,
            Some(index),
            wire::read(client, &[blob], deadline),
        )
        .await?;
        self.ledger
            .last_mut()
            .expect("pending acknowledgement")
            .read_back = true;
        self.event(json!({ "event": "readback", "index": index }))
    }

    async fn traffic_round(
        &mut self,
        options: &Options,
        client: &mut Client,
        seeds: &[Blob],
        deadline: Instant,
    ) -> Result<()> {
        self.seed_sweep("traffic", Operation::Seed, client, seeds, deadline)
            .await?;
        self.seed_sweeps += 1;
        if let Some(elapsed) = self.outage.recover(Instant::now()) {
            self.event(json!({ "event": "read_recovered", "outage_us": elapsed, "number": self.outage.recovered }))?;
        }
        self.read_pending(client, deadline).await?;
        if self.attempted_writes == MAX_WRITES
            || stop_requested(&options.marker)?
            || Instant::now() >= deadline
        {
            return Ok(());
        }
        let index = options.first + self.attempted_writes;
        let blob = Blob::at(index);
        let digest = blob.digest.hash.clone();
        self.attempted_writes += 1;
        // Emit the digest before dispatch. A cancelled or incomplete exchange is
        // never included in the acknowledgement ledger or retried at this index.
        self.event(json!({ "event": "write_begin", "index": index, "sha256": digest }))?;
        let start = Instant::now();
        let result = wire::upload(client, blob, deadline).await;
        self.record_write_result(index, digest, start.elapsed(), result)?;
        self.read_pending(client, deadline).await
    }

    fn audit_batch(&self) -> Result<Vec<Blob>> {
        let end = (self.audited + READ_BATCH).min(self.ledger.len());
        self.ledger[self.audited..end]
            .iter()
            .map(|entry| {
                let blob = Blob::at(entry.index);
                if entry.digest != blob.digest.hash {
                    return Err(Failure::Integrity("ledger digest disagrees with fixture"));
                }
                Ok(blob)
            })
            .collect()
    }

    async fn audit(&mut self, options: &Options, seeds: &[Blob]) -> Result<()> {
        let deadline = Instant::now() + AUDIT;
        // Open a fresh channel for the final qualification.
        let mut client = self
            .attempt(
                "audit",
                Operation::Connect,
                None,
                wire::connect(options.port, deadline),
            )
            .await?;
        self.seed_sweep("audit", Operation::AuditSeed, &mut client, seeds, deadline)
            .await?;
        while self.audited < self.ledger.len() {
            let blobs = self.audit_batch()?;
            let first = self.ledger[self.audited].index;
            self.attempt(
                "audit",
                Operation::AuditAck,
                Some(first),
                wire::read(&mut client, &blobs, deadline),
            )
            .await?;
            self.audited += blobs.len();
        }
        if self.ledger.is_empty() || self.seed_sweeps == 0 {
            return Err(Failure::Integrity(
                "no acknowledged foreground write or completed foreground seed sweep",
            ));
        }
        Ok(())
    }

    fn summary(&self, result: Result<&str>) -> Result<()> {
        self.event(json!({
            "event": "summary", "passed": result.is_ok(), "stop": result.ok(),
            "failure": result.err().map(|error| error.to_string()),
            "rounds": self.rounds, "foreground_seed_sweeps": self.seed_sweeps,
            "writes_attempted": self.attempted_writes, "writes_unacknowledged": self.attempts_without_ack,
            "writes_acknowledged": self.ledger.len(),
            "writes_read_back_in_traffic": self.ledger.iter().filter(|entry| entry.read_back).count(),
            "writes_verified_in_final_audit": self.audited,
            "acknowledged_bytes": self.ledger.len() * BLOB_BYTES,
            "outages": self.outage.started, "read_recoveries": self.outage.recovered,
            "outage_open_at_traffic_stop": self.outage.active.is_some(),
            "traffic_rpc_latency": {
                "connect": self.connect.report(), "seed_read": self.seed.report(),
                "write": self.write.report(), "readback": self.readback.report(),
            },
        }))
    }
}

async fn run(state: &mut Run, options: &Options) -> Result<&'static str> {
    if stop_requested(&options.marker)? {
        return Err(Failure::Local("stop file already exists before startup"));
    }
    let startup_end = state.start + STARTUP;
    let seeds: Vec<_> = (0..SEEDS as u64).map(Blob::at).collect();
    let mut initial = state
        .attempt(
            "startup",
            Operation::Connect,
            None,
            wire::connect(options.port, startup_end),
        )
        .await?;
    state
        .seed_sweep(
            "startup",
            Operation::Seed,
            &mut initial,
            &seeds,
            startup_end,
        )
        .await?;
    let mut channel = Some(initial);
    state.event(json!({
        "event": "ready", "port": options.port, "seed_objects": SEEDS,
        "first_write": options.first, "max_writes": MAX_WRITES, "window_seconds": options.window.as_secs(),
    }))?;
    let deadline = Instant::now() + options.window;
    let stop = loop {
        if stop_requested(&options.marker)? {
            break "marker";
        }
        let round_start = Instant::now();
        if round_start >= deadline || state.rounds == MAX_ROUNDS {
            break "time_cap";
        }
        state.rounds += 1;
        let result = async {
            if channel.is_none() {
                channel = Some(
                    state
                        .attempt(
                            "traffic",
                            Operation::Connect,
                            None,
                            wire::connect(options.port, deadline),
                        )
                        .await?,
                );
            }
            let client = channel.as_mut().expect("connected channel");
            state.traffic_round(options, client, &seeds, deadline).await
        }
        .await;
        if let Err(error) = result {
            if !error.is_transient() {
                return Err(error);
            }
            if error.is_outage() {
                channel = None;
            }
        }
        sleep_until(deadline.min(round_start + INTERVAL)).await;
    };
    state.event(json!({ "event": "traffic_stopped", "reason": stop }))?;
    state.audit(options, &seeds).await?;
    Ok(stop)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    let args: Vec<_> = env::args().skip(1).collect();
    let flags: Vec<_> = args.iter().map(String::as_str).collect();
    if flags == ["--help"] {
        println!("{USAGE}");
        return std::process::ExitCode::SUCCESS;
    }
    let Some(options) = Options::parse(&flags) else {
        eprintln!("{USAGE}");
        return std::process::ExitCode::FAILURE;
    };
    let mut state = Run::new(Instant::now());
    let result = run(&mut state, &options).await;
    match state.summary(result).and(result) {
        Ok(_) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("pod-traffic: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
#[path = "pod-traffic/tests.rs"]
mod tests;

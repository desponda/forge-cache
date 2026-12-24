//! Paired router memory comparison. Keep proof state and process peaks isolated.
#![forbid(unsafe_code)]

#[allow(dead_code)] // Reuse the bounded child lifecycle from the RAM fixture.
#[path = "../ram-load/local.rs"]
mod local;
mod report;
mod traffic;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(clippy::doc_lazy_continuation)] // Upstream protobuf comments.
pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/api.rs"));
}

use local::{Server, TrialDir};
use report::Memory;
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
use traffic::{Blob, Phase, Profile, connect};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const USAGE: &str =
    "router-memory BASELINE_FORGE_SERVICE CANDIDATE_FORGE_SERVICE [--quick] [--pairs=1..8]";
const TRIAL_LIMIT: Duration = Duration::from_secs(90);
const SEED_LIMIT: Duration = Duration::from_secs(120);
const SAMPLE_PERIOD: Duration = Duration::from_millis(10);
const OWNER_BYTES: u64 = 96 << 20;

struct Options {
    binaries: [PathBuf; 2],
    pairs: usize,
    profile: Profile,
}

impl Options {
    fn parse(mut args: impl Iterator<Item = std::ffi::OsString>) -> Result<Self> {
        let binary = |arg: std::ffi::OsString| -> Result<PathBuf> {
            let path = PathBuf::from(arg).canonicalize()?;
            if !path.is_file() {
                return Err("expected a regular forge-service executable".into());
            }
            Ok(path)
        };
        let binaries = [
            binary(args.next().ok_or(USAGE)?)?,
            binary(args.next().ok_or(USAGE)?)?,
        ];
        let mut pairs = None;
        let mut quick = false;
        for arg in args {
            match arg.to_str().ok_or(USAGE)? {
                "--quick" => quick = true,
                option if option.starts_with("--pairs=") => {
                    let count = option["--pairs=".len()..].parse()?;
                    if !(1..=8).contains(&count) {
                        return Err(USAGE.into());
                    }
                    pairs = Some(count);
                }
                _ => return Err(USAGE.into()),
            }
        }
        Ok(Self {
            binaries,
            pairs: pairs.unwrap_or(if quick { 1 } else { 3 }),
            profile: Profile::new(quick),
        })
    }
}

fn command(binary: &Path, dir: &Path) -> Command {
    let mut command = Server::command(binary, dir);
    command
        .env("FORGE_MAX_BYTES", OWNER_BYTES.to_string())
        .env("FORGE_MAX_OBJECTS", "32")
        .env("FORGE_MAX_PARTS", "8192");
    command
}

struct Owners {
    root: Arc<TrialDir>,
    paths: [PathBuf; 3],
}

impl Owners {
    fn new() -> Result<Self> {
        let root = Arc::new(TrialDir::new()?);
        let paths = std::array::from_fn(|index| root.0.join(format!("owner-{index}")));
        for path in &paths {
            fs::create_dir(path)?;
        }
        Ok(Self { root, paths })
    }

    async fn start(&self, baseline: &Path) -> Result<OwnerProcs> {
        let mut processes = Vec::with_capacity(3);
        let mut ports = Vec::with_capacity(3);
        for (index, path) in self.paths.iter().enumerate() {
            let mut command = command(baseline, &self.root.0);
            command.arg(path).arg("0");
            let (server, address, _) = Server::start(command, &self.root, None)
                .await
                .map_err(|e| format!("start owner {index}: {e}"))?;
            processes.push(server);
            ports.push(address);
        }
        Ok(OwnerProcs {
            processes,
            addresses: ports.try_into().expect("three owners"),
        })
    }

    async fn seed(&self, baseline: &Path, blobs: &[Blob]) -> Result<()> {
        let owners = self.start(baseline).await?;
        for address in owners.addresses {
            traffic::seed_owner(address, blobs).await?;
        }
        owners.stop().await
    }
}

struct OwnerProcs {
    processes: Vec<Server>,
    addresses: [SocketAddrV4; 3],
}

impl OwnerProcs {
    fn triple(&self) -> String {
        let [a, b, c] = self.addresses.map(|address| address.port());
        format!("{a},{b},{c}")
    }

    async fn stop(mut self) -> Result<()> {
        for mut owner in self.processes.drain(..) {
            owner.running()?;
            owner.stop().await?;
        }
        Ok(())
    }
}

async fn router(
    binary: &Path,
    root: &Arc<TrialDir>,
    authority: &Path,
    owners: &OwnerProcs,
) -> Result<(Server, SocketAddrV4)> {
    let mut command = command(binary, &root.0);
    command
        .arg("cluster")
        .arg(authority)
        .arg("0")
        .arg(owners.triple());
    let (server, address, _) = Server::start(command, root, None).await?;
    Ok((server, address))
}

async fn trial(
    owners: &Owners,
    baseline: &Path,
    candidate: &Path,
    phase: Phase,
    profile: Profile,
    blobs: &[Blob],
) -> Result<Value> {
    let owners = owners.start(baseline).await?;
    let root = Arc::new(TrialDir::new()?);
    let authority = root.0.join("authority");
    fs::create_dir(&authority)?;
    if matches!(phase, Phase::Lookup) {
        // Persist the fixture actions through the baseline. The measured
        // router starts after the setup owner's action handles are closed.
        let (mut setup, address) = router(baseline, &root, &authority, &owners).await?;
        traffic::seed_actions(address, blobs).await?;
        setup.running()?;
        setup.stop().await?;
    }

    let (mut router, address) = router(candidate, &root, &authority, &owners).await?;
    let mut channels = Vec::with_capacity(profile.lanes);
    for _ in 0..profile.lanes {
        channels.push(connect(address).await?);
    }
    if matches!(phase, Phase::Warm) {
        traffic::prime(channels[0].clone(), blobs).await?;
    }
    let mut labels = vec![("router".into(), router.pid())];
    labels.extend(
        owners
            .processes
            .iter()
            .enumerate()
            .map(|(index, server)| (format!("owner-{index}"), server.pid())),
    );
    labels.push(("client".into(), std::process::id()));
    let mut memory = Memory::new(labels);
    memory.sample()?;
    let started = Instant::now();
    let workload = traffic::measure(phase, profile, channels, blobs);
    tokio::pin!(workload);
    let mut sampler = interval_at(tokio::time::Instant::now() + SAMPLE_PERIOD, SAMPLE_PERIOD);
    sampler.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let samples = loop {
        tokio::select! {
            biased;
            result = &mut workload => break result?,
            _ = sampler.tick(), if cfg!(target_os = "linux") => memory.sample()?,
        }
    };
    let elapsed = started.elapsed();
    memory.sample()?;
    let complete = samples.len() == profile.calls(phase)
        && samples.iter().all(|sample| sample.error.is_none());
    // A successful publication must also be observable in the action cache.
    let publication_error = if complete && matches!(phase, Phase::Publish) {
        traffic::check_actions(address, blobs)
            .await
            .err()
            .map(|error| error.to_string())
    } else {
        None
    };
    router.running()?;
    router.stop().await?;
    owners.stop().await?;
    Ok(json!({
        "passed": complete && publication_error.is_none(),
        "expectedCalls": profile.calls(phase),
        "traffic": report::traffic(&samples, elapsed),
        "memory": memory.report(),
        "publicationCheckError": publication_error,
    }))
}

fn comparison(old: &Value, new: &Value) -> Value {
    let delta = |path| {
        let before = old.pointer(path).and_then(Value::as_f64);
        let after = new.pointer(path).and_then(Value::as_f64);
        before.zip(after).map(|(old, new)| new - old)
    };
    json!({
        "wallSeconds": delta("/traffic/seconds"),
        "p95Ms": delta("/traffic/latencyMs/p95"),
        "routerPeakSampledRssKiB": delta("/memory/processes/router/peakSampledRssKiB"),
        "routerSampledRiseKiB": delta("/memory/processes/router/sampledRiseKiB"),
        "routerHwmIncreaseKiB": delta("/memory/processes/router/hwmIncreaseKiB"),
    })
}

async fn run(options: &Options) -> Result<()> {
    let [baseline, candidate] = &options.binaries;
    let hashes = [
        local::binary_hash(baseline)?,
        local::binary_hash(candidate)?,
    ];
    let profile = options.profile;
    let blobs = traffic::corpus(profile)?;
    println!(
        "{}",
        json!({
            "type": "workload", "name": "forge-router-memory-v1",
            "baselineSha256": hashes[0], "candidateSha256": hashes[1],
            "ownerBinary": "baseline", "lookupSetupBinary": "baseline",
            "pairedRepeats": options.pairs, "blobBytes": profile.bytes, "lanes": profile.lanes,
            "sliceBytes": traffic::SLICE, "proofBlockBytes": traffic::FRAME, "warmRounds": profile.warm_rounds,
            "sampleIntervalMs": cfg!(target_os = "linux").then_some(SAMPLE_PERIOD.as_millis()),
            "workloadSha256": traffic::fingerprint(&blobs, profile), "seed": traffic::SEED, "host": local::machine(),
        })
    );
    let owners = Owners::new()?;
    timeout(SEED_LIMIT, owners.seed(baseline, &blobs)).await??;
    let mut passed = true;
    for pair in 1..=options.pairs {
        let order = if pair % 2 == 1 { [0, 1] } else { [1, 0] };
        for phase in Phase::ALL {
            let mut results = [Value::Null, Value::Null];
            for index in order {
                let binary = &options.binaries[index];
                let result = match timeout(
                    TRIAL_LIMIT,
                    trial(&owners, baseline, binary, phase, profile, &blobs),
                )
                .await
                {
                    Ok(Ok(result)) => result,
                    Ok(Err(error)) => json!({"passed": false, "error": error.to_string()}),
                    Err(_) => {
                        json!({"passed": false, "error": "router-memory trial deadline exceeded"})
                    }
                };
                passed &= result["passed"] == true;
                println!(
                    "{}",
                    json!({
                        "type":"trial", "pair": pair, "phase":phase.name(),
                        "variant": if index == 0 {"baseline"} else {"candidate"},
                        "binarySha256": hashes[index], "result": result,
                    })
                );
                results[index] = result;
            }
            if results.iter().all(|result| result["passed"] == true) {
                println!(
                    "{}",
                    json!({
                        "type":"comparison", "pair":pair, "phase":phase.name(),
                        "candidateMinusBaseline":comparison(&results[0], &results[1]),
                    })
                );
            }
        }
    }
    if passed {
        Ok(())
    } else {
        Err("router-memory verification failed".into())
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
        status = tokio::signal::ctrl_c() => { status?; Err("router-memory interrupted".into()) }
        _ = terminate.recv() => Err("router-memory terminated".into()),
        result = run(&options) => result,
    }
}

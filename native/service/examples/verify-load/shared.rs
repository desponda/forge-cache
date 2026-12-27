//! Linux paired shared-catalog cost profile. Healthy strict three-ack only.
//!
//! From a private loopback-only Linux guest, with the candidate already staged:
//! `cargo build --offline --locked --release --manifest-path native/service/Cargo.toml
//!   --bin forge-service --example verify-load`
//! `native/service/target/release/examples/verify-load
//!   native/service/target/release/forge-service --shared /path/to/etcd
//!   /path/to/etcdctl --isolated-loopback > verify-team.jsonl`
//! Use `TMPDIR` on disposable scratch with 768 MiB free. Add `--quick` for one
//! four-call pair. The cost screen is a healthy serial signal, not a pool or
//! saturation verdict.

#[allow(dead_code)]
// Keep the imported supervisor's test formatting outside this example's lint policy.
#[cfg_attr(test, allow(clippy::byte_char_slices, clippy::sliced_string_as_bytes))]
#[path = "../quorum-drill/process.rs"]
mod process;

pub(super) mod large_trial;
pub(super) mod repair_trial;

use crate::{
    FILE_SEED, LOG_SEED, Result, command,
    local::{self, Server, TrialDir},
    procfs::{self, Sample},
    traffic::{self, Action, Blob, Op, Phase},
    verify_copies,
};
use process::{Fleet, owns_listener};
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs,
    future::Future,
    net::{Ipv4Addr, SocketAddrV4, TcpListener},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use tokio::time::{Instant, sleep, timeout};

// The reused supervisor's Linux tests need a private directory and a
// sanitized command factory, which TrialDir and Server already provide.
#[cfg(all(test, target_os = "linux"))]
type Root = TrialDir;

#[cfg(all(test, target_os = "linux"))]
impl TrialDir {
    fn command(&self, binary: &Path) -> Command {
        Server::command(binary, &self.0)
    }
}

pub const RUN_LIMIT: Duration = Duration::from_secs(540);
const ARM_LIMIT: Duration = Duration::from_secs(50);
const START_LIMIT: Duration = Duration::from_secs(20);
const READY_LIMIT: Duration = Duration::from_secs(8);
const COMMAND_LIMIT: Duration = Duration::from_secs(4);
const POLL: Duration = Duration::from_millis(50);
const IDLE: Duration = Duration::from_millis(500);
const ROUTER: usize = 6;
const ROLES: [&str; 7] = [
    "voter_0", "voter_1", "voter_2", "owner_0", "owner_1", "owner_2", "router",
];

pub struct Tools {
    etcd: PathBuf,
    etcdctl: PathBuf,
}

impl Tools {
    pub fn new(etcd: OsString, etcdctl: OsString) -> Result<Self> {
        fn resolve(path: OsString) -> Result<PathBuf> {
            let path = PathBuf::from(path).canonicalize()?;
            let metadata = path.metadata()?;
            if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
                return Err("expected an executable file for every voter tool".into());
            }
            Ok(path)
        }
        Ok(Self {
            etcd: resolve(etcd)?,
            etcdctl: resolve(etcdctl)?,
        })
    }
}

fn endpoint(port: u16) -> String {
    format!("http://127.0.0.1:{port}")
}

fn ports(values: [u16; 3]) -> String {
    values.map(|port| port.to_string()).join(",")
}

fn reserve() -> std::io::Result<(TcpListener, u16)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let port = listener.local_addr()?.port();
    Ok((listener, port))
}

struct Voter {
    name: String,
    client: u16,
    peer: u16,
    sockets: [TcpListener; 2],
}

impl Voter {
    fn reserve(slot: usize) -> Result<Self> {
        let (client_socket, client) = reserve()?;
        let (peer_socket, peer) = reserve()?;
        Ok(Self {
            name: format!("voter-{slot}"),
            client,
            peer,
            sockets: [client_socket, peer_socket],
        })
    }
}

fn require_listener(fleet: &Fleet, slot: usize, port: u16) -> Result<()> {
    if !owns_listener(fleet.pid(slot)?, port)? {
        return Err(format!("port {port} does not belong to {}", ROLES[slot]).into());
    }
    Ok(())
}

fn start_voters(fleet: &mut Fleet, tools: &Tools, root: &Path, until: Instant) -> Result<[u16; 3]> {
    let voters = [Voter::reserve(0)?, Voter::reserve(1)?, Voter::reserve(2)?];
    let topology = voters
        .iter()
        .map(|voter| format!("{}={}", voter.name, endpoint(voter.peer)))
        .collect::<Vec<_>>()
        .join(",");
    let clients = voters.each_ref().map(|voter| voter.client);
    let peers = voters.each_ref().map(|voter| voter.peer);
    let token = root.file_name().ok_or("missing private trial name")?;
    for (slot, voter) in voters.into_iter().enumerate() {
        let client = endpoint(voter.client);
        let peer = endpoint(voter.peer);
        let mut job = Server::command(&tools.etcd, root);
        job.args([
            "--name",
            &voter.name,
            "--listen-client-urls",
            &client,
            "--advertise-client-urls",
            &client,
            "--listen-peer-urls",
            &peer,
            "--initial-advertise-peer-urls",
            &peer,
            "--initial-cluster",
            &topology,
            "--initial-cluster-state",
            "new",
            "--log-level",
            "warn",
            "--quota-backend-bytes",
            "16777216",
            "--max-wals",
            "2",
            "--max-snapshots",
            "2",
        ])
        .arg("--initial-cluster-token")
        .arg(token)
        .arg("--data-dir")
        .arg(root.join(voter.name));
        drop(voter.sockets);
        fleet.start(slot, ROLES[slot], job, false)?;
    }
    let endpoints = clients.map(endpoint).join(",");
    let mut detail = String::from("listeners have not bound");
    loop {
        fleet.check()?;
        let remaining = until.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(format!("voter readiness deadline: {detail}").into());
        }
        let mut listening = true;
        for (slot, (&client, &peer)) in clients.iter().zip(&peers).enumerate() {
            let pid = fleet.pid(slot)?;
            listening &= owns_listener(pid, client)? && owns_listener(pid, peer)?;
        }
        if listening {
            let mut job = Server::command(&tools.etcdctl, root);
            job.args([
                &format!("--endpoints={endpoints}"),
                "--dial-timeout=1s",
                "--command-timeout=2s",
                "endpoint",
                "health",
            ]);
            let mut report = fleet.command("voter health", job, remaining.min(COMMAND_LIMIT))?;
            if report.success() {
                return Ok(clients);
            }
            detail = report.failure().to_string();
        }
        fleet.pause()?;
    }
}

fn catalog_command(binary: &Path, root: &Path, op: &str, config: &Path) -> Command {
    let mut job = Server::command(binary, root);
    job.env("FORGE_MIRROR_ACKS", "3").arg(op).arg(config);
    job
}

fn healthy(
    fleet: &mut Fleet,
    binary: &Path,
    root: &Path,
    config: &Path,
    owners: [u16; 3],
) -> Result<u64> {
    let job = catalog_command(binary, root, "quorum-health", config);
    let report: Value = serde_json::from_slice(
        &fleet
            .command("pinned owner health", job, COMMAND_LIMIT)?
            .success_stdout()?,
    )?;
    if report["schema"] != "forge-quorum-health-v1"
        || report["state"] != "active"
        || report["acks"] != 3
        || report["generation"] != 1
        || report["repairs"] != 0
        || !report["destination"].is_null()
    {
        return Err("expected healthy, active strict generation 1 without repair debt".into());
    }
    let groups = report["groups"].as_array().ok_or("missing owner groups")?;
    let [group] = groups.as_slice() else {
        return Err("expected a single enrolled owner group".into());
    };
    if group["ports"] != json!(owners)
        || group["responding_members"] != 3
        || group["status"] != "full"
    {
        return Err("expected all three enrolled owner pins".into());
    }
    report["revision"]
        .as_u64()
        .filter(|&v| v > 0)
        .ok_or_else(|| "missing placement revision".into())
}

// The shared process supervisor drains bounded diagnostic tails while RPCs
// run. Setup, idle checks and sampling never send background probe traffic.
async fn watching<T>(fleet: &mut Fleet, task: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::pin!(task);
    loop {
        tokio::select! {
            result = &mut task => {
                fleet.check()?;
                return result;
            }
            () = sleep(POLL) => fleet.check()?,
        }
    }
}

struct Stage {
    rx: u64,
    p95: u64,
}

impl Stage {
    fn read(phase: &Phase, rx: u64) -> Result<Self> {
        if !phase.complete || rx == 0 {
            return Err("incomplete action traffic or missing measured bytes".into());
        }
        let p95 = phase.report["p95_ns"]
            .as_u64()
            .filter(|&ns| ns > 0)
            .ok_or("missing successful latency")?;
        Ok(Self { rx, p95 })
    }
}

struct Arm {
    publish: Stage,
    lookup: Stage,
}

fn report_phase(
    pair: usize,
    local_verify: bool,
    phase: &str,
    sample: &Phase,
    before: &Sample,
    after: &Sample,
) -> Result<()> {
    let resources = after.since(before);
    println!(
        "{}",
        json!({
            "type": "shared_phase", "pair": pair, "local_verify_requested": local_verify,
            "phase": phase, "traffic": sample.report,
            "resources": resources.as_ref().ok(),
            "resource_error": resources.as_ref().err().map(ToString::to_string),
        })
    );
    resources?;
    Ok(())
}

async fn trial(
    binary: &Path,
    tools: &Tools,
    blobs: &[Blob; 2],
    actions: &[Action],
    pair: usize,
    local_verify: bool,
) -> Result<Arm> {
    let root = TrialDir::new()?;
    let until = Instant::now() + START_LIMIT;
    let mut fleet = Fleet::new(ARM_LIMIT);
    let clients = start_voters(&mut fleet, tools, &root.0, until)?;
    let paths = std::array::from_fn(|slot| root.0.join(format!("owner-{slot}")));
    let mut owners = [0; 3];
    for (index, (path, port)) in paths.iter().zip(&mut owners).enumerate() {
        fs::create_dir(path)?;
        let slot = index + 3;
        let mut job = command(binary, &root.0, true);
        job.arg(path).arg("0");
        fleet.start(slot, ROLES[slot], job, true)?;
        *port = fleet.readiness(
            slot,
            until
                .saturating_duration_since(Instant::now())
                .min(READY_LIMIT),
        )?;
        require_listener(&fleet, slot, *port)?;
    }
    let config = root.0.join("catalog.conf");
    let mut init = catalog_command(binary, &root.0, "quorum-init", &config);
    init.arg(ports(clients)).arg(ports(owners));
    fleet
        .command(
            "enroll catalog",
            init,
            until.saturating_duration_since(Instant::now()),
        )?
        .require_success()?;
    let mut router = catalog_command(binary, &root.0, "quorum-router", &config);
    router.arg("0");
    if local_verify {
        router.env("FORGE_LOCAL_VERIFY", "1");
    }
    fleet.start(ROUTER, "router", router, true)?;
    let port = fleet.readiness(
        ROUTER,
        until
            .saturating_duration_since(Instant::now())
            .min(READY_LIMIT),
    )?;
    require_listener(&fleet, ROUTER, port)?;
    let revision = healthy(&mut fleet, binary, &root.0, &config, owners)?;
    let address = SocketAddrV4::new(Ipv4Addr::LOCALHOST, port);
    watching(&mut fleet, traffic::publish_dependencies(address, blobs)).await?;
    let mut client = traffic::connect(address).await?;
    let warm = Action::new(0, &blobs[0].digest, &blobs[1].digest);
    watching(&mut fleet, traffic::warm(&mut client, &warm)).await?;

    let pids = ROLES
        .iter()
        .enumerate()
        .map(|(slot, &role)| Ok((role, fleet.pid(slot)?)))
        .collect::<std::io::Result<Vec<_>>>()?;
    let sample = || Sample::capture_roles(&pids, true);
    let idle_start = Instant::now();
    let idle = sample()?;
    watching(&mut fleet, async {
        sleep(IDLE).await;
        Ok(())
    })
    .await?;
    let before = sample()?;
    let idle_ns = idle_start.elapsed().as_nanos() as u64;
    before.rx_since(&idle)?;
    println!(
        "{}",
        json!({
            "type": "shared_trial", "pair": pair, "local_verify_requested": local_verify,
            "idle": { "elapsed_ns": idle_ns, "resources": before.since(&idle)? },
        })
    );
    let publish = watching(&mut fleet, async {
        Ok(traffic::measure_until_error(&mut client, actions, Op::Publish).await)
    })
    .await?;
    let middle = sample()?;
    report_phase(pair, local_verify, "publish", &publish, &before, &middle)?;
    let publish = Stage::read(&publish, middle.rx_since(&before)?)?;

    let lookup = watching(&mut fleet, async {
        Ok(traffic::measure_until_error(&mut client, actions, Op::Lookup).await)
    })
    .await?;
    let after = sample()?;
    report_phase(pair, local_verify, "lookup", &lookup, &middle, &after)?;
    let lookup = Stage::read(&lookup, after.rx_since(&middle)?)?;
    let arm = Arm { publish, lookup };
    if !local_verify {
        let logical = (actions.len() * traffic::BYTES * 2) as u64;
        if arm.publish.rx < 3 * logical || arm.lookup.rx < logical {
            return Err(
                "streamed baseline did not carry the expected whole dependency bodies".into(),
            );
        }
    }
    watching(
        &mut fleet,
        traffic::missing_probe(&mut client, &blobs[0].digest),
    )
    .await?;
    if healthy(&mut fleet, binary, &root.0, &config, owners)? != revision {
        return Err("placement changed during shared verification trial".into());
    }
    for slot in (0..ROLES.len()).rev() {
        fleet.stop(slot)?;
    }
    verify_copies(&paths, blobs)?;
    println!(
        "{}",
        json!({
            "type": "shared_trial_verified", "pair": pair, "local_verify_requested": local_verify,
            "verified_owner_copies": 6, "missing_dependency_refused": true,
        })
    );
    Ok(arm)
}

fn ratio(base: &Stage, opt_in: &Stage) -> [f64; 2] {
    [
        opt_in.rx as f64 / base.rx as f64,
        opt_in.p95 as f64 / base.p95 as f64,
    ]
}

fn distribution(samples: &mut [f64]) -> Value {
    samples.sort_by(f64::total_cmp);
    let mid = samples.len() / 2;
    let median = if samples.len() % 2 == 0 {
        (samples[mid - 1] + samples[mid]) / 2.0
    } else {
        samples[mid]
    };
    json!({ "median": median, "min": samples[0], "max": samples[samples.len() - 1] })
}

pub(crate) async fn run(binary: &Path, tools: &Tools, quick: bool) -> Result<()> {
    if procfs::loopback().is_none() {
        return Err("isolated shared mode requires lo as the only interface".into());
    }
    let (pairs, count) = if quick { (1, 4) } else { (5, 32) };
    let blobs = [Blob::new(FILE_SEED), Blob::new(LOG_SEED)];
    let actions: Vec<_> = (1..=count)
        .map(|id| Action::new(id, &blobs[0].digest, &blobs[1].digest))
        .collect();
    let mut fleet = Fleet::new(COMMAND_LIMIT);
    let mut getconf = Command::new("/usr/bin/getconf");
    getconf.env_clear().arg("CLK_TCK");
    let ticks = fleet
        .command("kernel CPU tick rate", getconf, COMMAND_LIMIT)?
        .success_stdout()?;
    let user_hz: u64 = std::str::from_utf8(&ticks)?.trim().parse()?;
    if user_hz == 0 {
        return Err("invalid kernel CPU tick rate".into());
    }
    println!(
        "{}",
        json!({
            "type": "workload", "version": "verify-load-shared-v1", "pairs": pairs, "actions": count,
            "quick": quick, "acknowledgements": 3, "voters": 3, "owners": 3, "clients": 1,
            "binary_sha256": local::binary_hash(binary)?, "etcd_sha256": local::binary_hash(&tools.etcd)?,
            "etcdctl_sha256": local::binary_hash(&tools.etcdctl)?, "host": local::machine(), "user_hz": user_hz,
            "dependency_bytes_each": traffic::BYTES, "distinct_dependencies": 2,
            "seeds": [FILE_SEED, LOG_SEED], "fixture_digests": blobs.each_ref().map(|blob| &blob.digest.hash),
        })
    );
    let mut publishes = Vec::with_capacity(pairs);
    let mut lookups = Vec::with_capacity(pairs);
    for pair in 1..=pairs {
        let mut arms = [None, None];
        for opt_in in [pair % 2 == 0, pair % 2 != 0] {
            let outcome = match timeout(
                ARM_LIMIT,
                trial(binary, tools, &blobs, &actions, pair, opt_in),
            )
            .await
            {
                Ok(result) => result,
                Err(error) => Err(error.into()),
            };
            match outcome {
                Ok(arm) => arms[usize::from(opt_in)] = Some(arm),
                Err(error) => {
                    println!(
                        "{}",
                        json!({
                            "type": "shared_trial_error", "pair": pair,
                            "local_verify_requested": opt_in, "error": error.to_string(),
                        })
                    );
                    return Err(error);
                }
            }
        }
        let [Some(base), Some(local)] = arms else {
            return Err("missing paired arm".into());
        };
        let publish = ratio(&base.publish, &local.publish);
        let lookup = ratio(&base.lookup, &local.lookup);
        println!(
            "{}",
            json!({
                "type": "shared_pair", "pair": pair,
                "publish": {"rx_ratio": publish[0], "p95_ratio": publish[1]},
                "lookup": {"rx_ratio": lookup[0], "p95_ratio": lookup[1]},
            })
        );
        publishes.push(publish);
        lookups.push(lookup);
    }
    for (phase, phases) in [("publish", publishes), ("lookup", lookups)] {
        let mut rx: Vec<_> = phases.iter().map(|p| p[0]).collect();
        let mut p95: Vec<_> = phases.iter().map(|p| p[1]).collect();
        let rx = distribution(&mut rx);
        let p95 = distribution(&mut p95);
        println!(
            "{}",
            json!({
                "type": "shared_summary", "phase": phase, "pairs": pairs,
                "rx_ratio": rx, "p95_ratio": p95,
                "cost_screen_pass": !quick && rx["max"].as_f64().is_some_and(|n| n <= 0.10)
                    && p95["median"].as_f64().is_some_and(|n| n <= 1.10),
            })
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn measured_stage_refuses_absent_counts_or_latency() {
        let report = Phase {
            report: json!({"p95_ns": 12}),
            complete: true,
        };
        assert!(Stage::read(&report, 0).is_err());
        assert!(
            Stage::read(
                &Phase {
                    complete: false,
                    ..report
                },
                100
            )
            .is_err()
        );
    }

    #[test]
    fn reports_median_and_full_range_of_paired_ratios() {
        assert_eq!(
            distribution(&mut [1.5, 0.5, 1.0, 2.0]),
            json!({"median": 1.25, "min": 0.5, "max": 2.0})
        );
    }
}

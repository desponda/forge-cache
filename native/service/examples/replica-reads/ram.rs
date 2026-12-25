//! The original disabled-versus-enabled frontend RAM load experiment.
#[path = "ram/read.rs"]
mod read;
#[path = "ram/v1.rs"]
mod v1;
#[allow(dead_code)]
#[path = "../ram-load/workload.rs"]
mod workload;

use super::{
    Result, check,
    local::{self, Server, TrialDir},
    millis, run_capped, wire,
};
use rustix::{
    io::Errno,
    process::{Pid, Signal, WaitId, WaitIdOptions, kill_process, waitid},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{self, Write},
    net::SocketAddrV4,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use workload::{Blob, LANES, OBJECT_BYTES, OWNER_BYTES, SEED};

const SAMPLE: Duration = Duration::from_millis(25);
const TRIAL_BUDGET: Duration = Duration::from_secs(120);

pub(super) async fn run(binary: &Path, pairs: u8) -> Result<()> {
    check!(
        (1..=8).contains(&pairs),
        "RAM pair count must be 1 through 8"
    );
    let corpus = workload::corpus();
    let phases = v1::phases();
    check!(
        v1::fingerprint(&corpus, &phases).as_deref() == Some(v1::HASH),
        "workload fingerprint differs from Node v1"
    );
    let binary_hash = local::binary_hash(binary)?;
    let machine = local::machine();

    for pair in 1..=pairs {
        let mut trials = Vec::with_capacity(2);
        for capacity in v1::pair(pair) {
            let deadline = Instant::now() + TRIAL_BUDGET;
            trials.push(
                run_capped(
                    deadline,
                    "RAM trial",
                    trial(binary, &corpus, &phases, capacity),
                )
                .await?,
            );
        }
        let passed = trials.iter().all(|trial| trial["passed"] == true);
        let row = json!({
            "workload": v1::ID, "pair": pair, "workloadHash": v1::HASH, "binarySha256": binary_hash,
            "seed": SEED, "objectBytes": OBJECT_BYTES, "lanes": LANES, "waves": v1::WAVES,
            "ownerBytes": OWNER_BYTES, "node": Value::Null, "generator": "rust-tonic", "machine": machine,
            "rssSource": "procfs VmRSS", "sampleIntervalMs": SAMPLE.as_millis() as u64,
            "trials": trials, "passed": passed,
        });
        {
            let mut stdout = io::stdout().lock();
            serde_json::to_writer(&mut stdout, &row)?;
            writeln!(stdout)?;
            stdout.flush()?;
        }
        check!(
            passed,
            "RAM trial failed verification or the owner-call oracle"
        );
    }
    Ok(())
}

async fn trial(
    binary: &Path,
    corpus: &[Blob],
    phases: &[v1::Phase; 4],
    capacity: usize,
) -> Result<Value> {
    let dir = Arc::new(TrialDir::new()?);
    let mut owner = Server::command(binary, &dir.0);
    owner
        .arg(&dir.0)
        .arg("0")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_MAX_BYTES", OWNER_BYTES.to_string());
    let (owner, address, inventory) = Server::start(owner, &dir, Some(" inventory=")).await?;
    let inventory = inventory.ok_or("missing owner inventory address")?;
    read::seed(address, corpus).await?;

    let mut front = Server::command(binary, &dir.0);
    front
        .args(["frontend", &address.port().to_string(), "0"])
        .env("FORGE_FRONTEND_RAM_BYTES", capacity.to_string())
        .env("FORGE_SHARE_READS", "0");
    let (front, address, _) = Server::start(front, &dir, None).await?;
    let pids = [owner.pid(), front.pid(), std::process::id()];
    let result = measure_trial(address, inventory, pids, corpus, phases, capacity).await;

    // Close the client connections before the graceful shutdown check.
    let front_exit = graceful_stop(front).await;
    let owner_exit = graceful_stop(owner).await;
    let value = result?;
    front_exit?;
    owner_exit?;
    Ok(value)
}

async fn graceful_stop(mut server: Server) -> Result<()> {
    server.running()?;
    let pid = Pid::from_raw(i32::try_from(server.pid())?).ok_or("invalid fixture child PID")?;
    // Server owns and reaps this direct child on the current task. NOWAIT
    // leaves the observed child for its guard to reap on drop.
    kill_process(pid, Signal::TERM)?;
    let status = timeout(Duration::from_secs(3), async {
        loop {
            match waitid(
                WaitId::Pid(pid),
                WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
            ) {
                Ok(Some(status)) => return Ok(status),
                Ok(None) => sleep(Duration::from_millis(10)).await,
                Err(Errno::INTR) => {}
                Err(error) => return Err(error),
            }
        }
    })
    .await
    .map_err(|_| "service did not exit after SIGTERM")??;
    check!(
        status.exit_status() == Some(0)
            || status.terminating_signal() == Some(Signal::TERM.as_raw()),
        "service did not shut down cleanly: {status:?}"
    );
    Ok(())
}

async fn measure_trial(
    address: SocketAddrV4,
    inventory: SocketAddrV4,
    pids: [u32; 3],
    corpus: &[Blob],
    phases: &[v1::Phase; 4],
    capacity: usize,
) -> Result<Value> {
    let mut readers = read::readers(address).await?;
    for (client, [key]) in readers.iter_mut().zip(v1::WARMUP) {
        let outcome = read::read(client, &corpus[key]).await;
        check!(
            outcome.failure.is_none(),
            "warmup read failed: {:?}",
            outcome.failure
        );
    }
    let warmup = OwnerReads::since([0, 0], local::owner_reads(inventory).await?)?;
    check!(
        warmup.origin == LANES as u64 && warmup.joined == 0,
        "warmup must start cold"
    );

    let mut results = Vec::with_capacity(phases.len());
    for phase in phases {
        let before = local::owner_reads(inventory).await?;
        let (outcomes, dur, rss) =
            sample_phase(pids, read::replay(&mut readers, corpus, &phase.bursts)).await?;
        let owner_reads = OwnerReads::since(before, local::owner_reads(inventory).await?)?;
        let expected = phase.expected_owner_reads(capacity);
        let passed = owner_reads.total == expected
            && (phase.allows_joins(capacity) || owner_reads.joined == 0)
            && outcomes.len() == phase.planned()
            && outcomes.iter().all(|outcome| outcome.failure.is_none());
        let mut phase_report = summarize(&outcomes, dur);
        phase_report["phase"] = json!(phase.name);
        phase_report["planned"] = json!(phase.planned());
        phase_report["rssKiB"] = rss;
        phase_report["ownerReads"] = owner_reads.raw();
        phase_report["expectedOwnerReads"] = json!(expected);
        phase_report["passed"] = json!(passed);
        results.push(phase_report);
        if !passed {
            break;
        }
    }
    Ok(json!({
        "capacityBytes": capacity, "warmupOwnerReads": warmup.raw(),
        "passed": results.iter().all(|phase| phase["passed"] == true), "phases": results,
    }))
}

struct OwnerReads {
    origin: u64,
    joined: u64,
    total: u64,
}

impl OwnerReads {
    fn since(before: [u64; 2], after: [u64; 2]) -> Result<Self> {
        let origin = after[0]
            .checked_sub(before[0])
            .ok_or("owner origin counter reset")?;
        let joined = after[1]
            .checked_sub(before[1])
            .ok_or("owner join counter reset")?;
        let total = origin
            .checked_add(joined)
            .ok_or("owner read counter overflow")?;
        Ok(Self {
            origin,
            joined,
            total,
        })
    }

    fn raw(&self) -> Value {
        json!({"origin": self.origin, "joined": self.joined, "total": self.total})
    }
}

fn rss(pids: [u32; 3]) -> Result<[u64; 3]> {
    local::rss(pids)?.ok_or_else(|| "missing Linux process RSS".into())
}

fn roles([owner, frontend, client]: [u64; 3]) -> Value {
    json!({"owner": owner, "frontend": frontend, "client": client})
}

async fn sample_phase<T>(
    pids: [u32; 3],
    work: impl std::future::Future<Output = (T, Duration)>,
) -> Result<(T, Duration, Value)> {
    let before = rss(pids)?;
    let mut peak = before;
    let mut samples = 1;
    let mut ticker = interval(SAMPLE);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    ticker.tick().await;
    tokio::pin!(work);
    let (outcomes, elapsed) = loop {
        tokio::select! {
            biased;
            done = &mut work => break done,
            _ = ticker.tick() => {
                let current = rss(pids)?;
                peak = std::array::from_fn(|i| peak[i].max(current[i]));
                samples += 1;
            }
        }
    };
    let after = rss(pids)?;
    peak = std::array::from_fn(|i| peak[i].max(after[i]));
    Ok((
        outcomes,
        elapsed,
        json!({
            "before": roles(before), "after": roles(after), "peak": roles(peak), "samples": samples + 1,
        }),
    ))
}

fn summarize(outcomes: &[read::Outcome], dur: Duration) -> Value {
    let mut latencies: Vec<_> = outcomes.iter().map(|row| row.ms).collect();
    latencies.sort_by(f64::total_cmp);
    let quantile = |rank: usize| {
        (latencies.len() * rank)
            .div_ceil(100)
            .checked_sub(1)
            .map(|index| latencies[index])
    };
    let mut failures = BTreeMap::new();
    let mut verified = 0;
    for outcome in outcomes {
        if let Some(reason) = outcome.failure {
            *failures.entry(reason).or_insert(0usize) += 1;
        } else {
            verified += 1;
        }
    }
    let seconds = dur.as_secs_f64();
    json!({
        "attempted": outcomes.len(), "verified": verified, "failed": outcomes.len() - verified,
        "failures": failures, "elapsedMs": millis(dur),
        "verifiedReadsPerSecond": verified as f64 / seconds,
        "verifiedMiBPerSecond": (verified * OBJECT_BYTES) as f64 / seconds / ((1 << 20) as f64),
        "latencyMs": {"samples": latencies.len(), "p50": quantile(50), "p95": quantile(95), "p99": quantile(99)}
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_never_hide_resets_or_overflow() {
        assert_eq!(
            OwnerReads::since([5, 2], [8, 4]).unwrap().raw(),
            json!({"origin": 3, "joined": 2, "total": 5})
        );
        assert!(OwnerReads::since([1, 0], [0, 1]).is_err());
        assert!(OwnerReads::since([0, 1], [1, 0]).is_err());
        assert!(OwnerReads::since([0, 0], [u64::MAX, 1]).is_err());
    }

    #[test]
    fn failed_calls_are_in_percentiles_but_not_throughput() {
        let outcomes = [
            read::Outcome {
                failure: None,
                ms: 1.5,
            },
            read::Outcome {
                failure: Some("rpc-UNAVAILABLE"),
                ms: 8.0,
            },
            read::Outcome {
                failure: None,
                ms: 2.75,
            },
        ];
        let report = summarize(&outcomes, Duration::from_millis(10));
        assert_eq!(report["attempted"], 3);
        assert_eq!(report["verified"], 2);
        assert_eq!(report["verifiedMiBPerSecond"], 50.0);
        assert_eq!(report["failures"]["rpc-UNAVAILABLE"], 1);
        assert_eq!(
            report["latencyMs"],
            json!({"samples": 3, "p50": 2.75, "p95": 8.0, "p99": 8.0})
        );
    }
}

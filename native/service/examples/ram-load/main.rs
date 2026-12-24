//! Rust client for the paired RAM admission and coalescing workloads.
#![forbid(unsafe_code)]

mod local;
mod workload;

use local::{CALL_TIMEOUT, FrontendReads, Server, TrialDir};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    env,
    error::Error,
    net::SocketAddrV4,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::{MissedTickBehavior, interval, timeout};
use tonic::{
    Request, Status,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    self as api, content_addressable_storage_client::ContentAddressableStorageClient,
};
use wire::google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient};
use workload::{Blob, Mode, Phase, Trial};

// Use the package's generated clients with the ordinary protobuf codec.
// This benchmark bounds response messages and independently checks all bytes.
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(clippy::doc_lazy_continuation)] // Upstream protobuf comments.
pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/api.rs"));
}

type Result<T> = std::result::Result<T, Box<dyn Error>>;
type Client = ByteStreamClient<Channel>;
const FRAME_BYTES: usize = 64 * 1024;
const SAMPLE_INTERVAL: Duration = Duration::from_millis(25);
const TRIAL_TIMEOUT: Duration = Duration::from_secs(120);
const READERS: usize = workload::LANES;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = env::args_os().skip(1);
    let binary = PathBuf::from(
        args.next()
            .ok_or("usage: ram-load PATH_TO_FORGE_SERVICE [PAIRS=1..8] [--shared-v3]")?,
    )
    .canonicalize()?;
    let mut options: Vec<_> = args.collect();
    let mode = if options.last().is_some_and(|value| value == "--shared-v3") {
        options.pop();
        Mode::Shared
    } else {
        Mode::Mixed
    };
    let pairs = match options.first() {
        None => 1,
        Some(value) => value.to_str().ok_or("invalid pair count")?.parse::<u8>()?,
    };
    if !(1..=8).contains(&pairs) || options.len() > 1 {
        return Err("expected one to eight pairs".into());
    }
    tokio::select! {
        biased;
        result = interrupted() => { result?; Err("benchmark interrupted".into()) }
        result = run(&binary, pairs, mode) => result,
    }
}

async fn interrupted() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            status = tokio::signal::ctrl_c() => status,
            _ = term.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

async fn run(binary: &Path, pairs: u8, mode: Mode) -> Result<()> {
    let binary_sha256 = local::binary_hash(binary)?;
    let machine = local::machine();
    let corpus = workload::corpus();
    let (phases, expected_hash, waves) = match mode {
        Mode::Mixed => (
            Vec::from(workload::phases()),
            workload::NODE_WORKLOAD_HASH,
            workload::MIXED_WAVES,
        ),
        Mode::Shared => (
            Vec::from(workload::shared_phases()),
            workload::NODE_SHARED_HASH,
            workload::SHARED_WAVES,
        ),
    };
    let workload_hash = workload::workload_hash(&corpus, &phases, mode);
    if workload_hash != expected_hash {
        return Err("workload fingerprint differs from Node".into());
    }

    for pair in 1..=pairs {
        let mut trials = Vec::with_capacity(2);
        for settings in mode.pair(pair) {
            trials.push(timeout(TRIAL_TIMEOUT, trial(binary, &corpus, &phases, settings)).await??);
        }
        let passed = trials.iter().all(|trial| trial["passed"] == true);
        let mut report = json!({
            "workload": mode.workload(), "generator": "rust-tonic", "pair": pair,
            "workloadHash": workload_hash, "binarySha256": binary_sha256, "seed": workload::SEED,
            "objectBytes": workload::OBJECT_BYTES, "lanes": READERS, "waves": waves,
            "ownerBytes": workload::OWNER_BYTES, "machine": machine, "passed": passed, "trials": trials,
            "rssSource": if cfg!(target_os = "linux") { Some("procfs VmRSS") } else { None },
            "sampleIntervalMs": if cfg!(target_os = "linux") { Some(SAMPLE_INTERVAL.as_millis()) } else { None }
        });
        if passed {
            let key = match mode {
                Mode::Mixed => "secondHitMinusFirstHit",
                Mode::Shared => "coalescingOnMinusOff",
            };
            report[key] = deltas(&report["trials"], pair % 2 == 1, mode);
        }
        println!("{report}");
        if !passed {
            return Err("RAM trial failed verification or counter oracle".into());
        }
    }
    Ok(())
}

async fn trial(binary: &Path, corpus: &[Blob], phases: &[Phase], settings: Trial) -> Result<Value> {
    let dir = Arc::new(TrialDir::new()?);
    let admission = settings.admission();
    let mut command = Server::command(binary, &dir.0);
    command
        .arg(&dir.0)
        .arg("0")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_MAX_BYTES", workload::OWNER_BYTES.to_string());
    let (mut owner, owner_address, inventory) =
        Server::start(command, &dir, Some(" inventory=")).await?;
    let inventory = inventory.ok_or("missing owner metrics listener")?;
    seed(owner_address, corpus).await?;

    let mut command = Server::command(binary, &dir.0);
    command
        .args(["frontend", &owner_address.port().to_string(), "0"])
        .env("FORGE_FRONTEND_RAM_BYTES", workload::RAM_BYTES.to_string())
        .env("FORGE_FRONTEND_RAM_ADMISSION", admission.name())
        .env("FORGE_SHARE_READS", "0");
    let diagnostic = settings.coalescing().map(|enabled| {
        command
            .env(
                "FORGE_FRONTEND_RAM_COALESCE",
                if enabled { "1" } else { "0" },
            )
            .env("FORGE_FRONTEND_METRICS_PORT", "0");
        " metrics="
    });
    let (mut front, front_address, front_metrics) =
        Server::start(command, &dir, diagnostic).await?;
    // Fail before timing any phase if the supplied binary cannot export join counts.
    if let Some(address) = front_metrics {
        FrontendReads::scrape(address).await?;
    }
    let (a, b, c, d) = tokio::try_join!(
        reader(front_address),
        reader(front_address),
        reader(front_address),
        reader(front_address)
    )?;
    let mut readers = [a, b, c, d];
    let observers = Observers {
        inventory,
        front_metrics,
        pids: [owner.pid(), front.pid(), std::process::id()],
    };
    let mut results = Vec::with_capacity(phases.len());
    for phase in phases {
        let result = measure(&mut readers, corpus, phase, observers, settings).await?;
        let failed = result["passed"] != true;
        results.push(result);
        if failed {
            break;
        }
    }
    front.running()?;
    owner.running()?;
    front.stop().await?;
    owner.stop().await?;
    let mut result = json!({
        "admission": admission.name(), "capacityBytes": workload::RAM_BYTES,
        "passed": results.iter().all(|phase| phase["passed"] == true), "phases": results
    });
    if let Some(enabled) = settings.coalescing() {
        result["coalescing"] = json!(enabled);
    }
    Ok(result)
}

async fn connect(address: SocketAddrV4) -> Result<Channel> {
    let endpoint =
        Endpoint::from_shared(format!("http://{address}"))?.connect_timeout(CALL_TIMEOUT);
    Ok(timeout(CALL_TIMEOUT, endpoint.connect()).await??)
}

async fn reader(address: SocketAddrV4) -> Result<Client> {
    Ok(Client::new(connect(address).await?).max_decoding_message_size(FRAME_BYTES + 16))
}

async fn seed(address: SocketAddrV4, corpus: &[Blob]) -> Result<()> {
    let mut cas = ContentAddressableStorageClient::new(connect(address).await?)
        .max_decoding_message_size(64 * 1024);
    for group in corpus.chunks(8) {
        let mut request = Request::new(api::BatchUpdateBlobsRequest {
            requests: group
                .iter()
                .map(|item| api::batch_update_blobs_request::Request {
                    digest: Some(item.digest.clone()),
                    data: item.data.clone(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        });
        request.set_timeout(CALL_TIMEOUT);
        let response = timeout(CALL_TIMEOUT, cas.batch_update_blobs(request))
            .await??
            .into_inner();
        if response.responses.len() != group.len() {
            return Err("owner seed reply count differs".into());
        }
        for (item, reply) in group.iter().zip(response.responses) {
            if reply.digest.as_ref() != Some(&item.digest)
                || reply.status.is_some_and(|status| status.code != 0)
            {
                return Err("owner did not acknowledge the expected seed digest".into());
            }
        }
    }
    Ok(())
}

#[derive(Clone)]
struct Outcome {
    elapsed_ms: f64,
    failure: Option<String>,
}

fn verify_frame(expected: &[u8], offset: usize, data: &[u8]) -> bool {
    !data.is_empty()
        && data.len() <= FRAME_BYTES
        && expected.get(offset..offset.saturating_add(data.len())) == Some(data)
}

async fn read(client: &mut Client, item: &Blob) -> Outcome {
    let start = Instant::now();
    let result = timeout(CALL_TIMEOUT, async {
        let mut request = Request::new(ReadRequest {
            resource_name: item.resource.clone(),
            ..Default::default()
        });
        request.set_timeout(CALL_TIMEOUT);
        let mut stream = client.read(request).await?.into_inner();
        let mut offset = 0;
        while let Some(frame) = stream.message().await? {
            if !verify_frame(&item.data, offset, &frame.data) {
                return Ok::<_, Status>(false);
            }
            offset += frame.data.len();
        }
        Ok(offset == item.data.len())
    })
    .await;
    let failure = match result {
        Ok(Ok(true)) => None,
        Ok(Ok(false)) => Some("integrity".into()),
        Ok(Err(status)) => Some(format!("rpc-{:?}", status.code())),
        Err(_) => Some("rpc-timeout".into()),
    };
    Outcome {
        elapsed_ms: start.elapsed().as_secs_f64() * 1000.0,
        failure,
    }
}

async fn replay(
    readers: &mut [Client; READERS],
    corpus: &[Blob],
    phase: &Phase,
) -> (Vec<Outcome>, Duration) {
    let start = Instant::now();
    let mut outcomes = Vec::new();
    let [a, b, c, d] = readers;
    for burst in &phase.bursts {
        let begin = outcomes.len();
        match burst.as_slice() {
            [key] => outcomes.push(read(a, &corpus[*key]).await),
            [first, second, third, fourth] => {
                let (r1, r2, r3, r4) = tokio::join!(
                    read(a, &corpus[*first]),
                    read(b, &corpus[*second]),
                    read(c, &corpus[*third]),
                    read(d, &corpus[*fourth])
                );
                outcomes.extend([r1, r2, r3, r4]);
            }
            _ => unreachable!("invalid RAM workload burst width"),
        }
        if outcomes[begin..]
            .iter()
            .any(|reply| reply.failure.is_some())
        {
            break;
        }
    }
    (outcomes, start.elapsed())
}

#[derive(Clone, Copy)]
struct Observers {
    inventory: SocketAddrV4,
    front_metrics: Option<SocketAddrV4>,
    pids: [u32; 3],
}

async fn measure(
    readers: &mut [Client; READERS],
    corpus: &[Blob],
    phase: &Phase,
    observers: Observers,
    settings: Trial,
) -> Result<Value> {
    let Observers {
        inventory,
        front_metrics,
        pids,
    } = observers;
    let frontend_before = match front_metrics {
        Some(address) => Some(FrontendReads::scrape(address).await?),
        None => None,
    };
    let before = local::owner_reads(inventory).await?;
    let rss_before = local::rss(pids)?;
    let mut peak = rss_before;
    let mut samples = usize::from(peak.is_some());
    let mut ticker = interval(SAMPLE_INTERVAL);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    ticker.tick().await;
    let work = replay(readers, corpus, phase);
    tokio::pin!(work);
    let (outcomes, elapsed) = loop {
        tokio::select! {
            biased;
            result = &mut work => break result,
            _ = ticker.tick(), if peak.is_some() => {
                report_peak(&mut peak, local::rss(pids)?, &mut samples);
            }
        }
    };
    let rss_after = local::rss(pids)?;
    report_peak(&mut peak, rss_after, &mut samples);
    let [origin, joined] = local::owner_reads(inventory).await?;
    let origin = origin
        .checked_sub(before[0])
        .ok_or("owner origin counter reset")?;
    let joined = joined
        .checked_sub(before[1])
        .ok_or("owner join counter reset")?;
    let calls = origin
        .checked_add(joined)
        .ok_or("owner read counters overflow")?;
    let [min, max] = phase.owner_calls(settings);
    let planned = phase.requests();
    let mut result = summary(&outcomes, elapsed);
    let may_join_at_owner = phase.duplicate() && settings.coalescing() == Some(false);
    let mut passed = result["verified"] == planned
        && (min..=max).contains(&calls)
        && (joined == 0 || may_join_at_owner);

    if let (Some(address), Some(before)) = (front_metrics, frontend_before) {
        let counts = FrontendReads::scrape(address).await?.since(&before)?;
        passed &= shared_counts_match(
            &counts,
            planned as u64,
            calls,
            phase.duplicate(),
            settings.coalescing() == Some(true),
        );
        result["frontend"] = json!({
            "hits": counts.hits, "misses": counts.misses, "verified_fills": counts.fills,
            "failures": counts.failures, "coalesced_joins": counts.joins
        });
        result["highWaterKiB"] = local::high_water(pids)?.map_or(Value::Null, rss_roles);
    } else {
        result["traffic"] = traffic_summary(phase, &outcomes, elapsed);
    }
    result["phase"] = json!(phase.name);
    result["planned"] = json!(planned);
    result["rssKiB"] = match (rss_before, peak, rss_after) {
        (Some(before), Some(peak), Some(after)) => json!({
            "before": rss_roles(before), "peak": rss_roles(peak), "after": rss_roles(after), "samples": samples
        }),
        _ => Value::Null,
    };
    result["ownerReads"] = json!({"origin": origin, "joined": joined, "total": calls});
    result["expectedOwnerReads"] = if min == max {
        json!(min)
    } else {
        json!([min, max])
    };
    result["passed"] = json!(passed);
    Ok(result)
}

fn traffic_summary(phase: &Phase, outcomes: &[Outcome], elapsed: Duration) -> Value {
    let mut hot = Vec::new();
    let mut cold = Vec::new();
    for (&key, outcome) in phase.bursts.iter().flatten().zip(outcomes) {
        let cohort = if key < READERS { &mut hot } else { &mut cold };
        cohort.push(outcome.clone());
    }
    let mut traffic = serde_json::Map::new();
    for (name, cohort) in [("hot", &hot), ("cold", &cold)] {
        if !cohort.is_empty() {
            traffic.insert(name.into(), summary(cohort, elapsed));
        }
    }
    json!(traffic)
}

fn shared_counts_match(
    counts: &FrontendReads,
    requests: u64,
    owner_calls: u64,
    duplicate: bool,
    enabled: bool,
) -> bool {
    counts.hits.checked_add(counts.misses) == Some(requests)
        && counts.fills == owner_calls
        && counts.failures == 0
        && counts
            .fills
            .checked_add(counts.joins)
            .is_some_and(|claimed| claimed <= counts.misses)
        && (if duplicate && enabled {
            counts.joins > 0
        } else {
            counts.joins == 0
        })
        && (duplicate || counts.hits == 0)
}

fn report_peak(peak: &mut Option<[u64; 3]>, sample: Option<[u64; 3]>, samples: &mut usize) {
    if let (Some(peak), Some(sample)) = (peak, sample) {
        for (previous, current) in peak.iter_mut().zip(sample) {
            *previous = (*previous).max(current);
        }
        *samples += 1;
    }
}

fn rss_roles([owner, frontend, client]: [u64; 3]) -> Value {
    json!({"owner":owner,"frontend":frontend,"client":client})
}

fn summary(outcomes: &[Outcome], elapsed: Duration) -> Value {
    let mut failures = BTreeMap::new();
    let mut latencies = Vec::with_capacity(outcomes.len());
    let mut verified = 0;
    for outcome in outcomes {
        latencies.push(outcome.elapsed_ms);
        if let Some(error) = &outcome.failure {
            *failures.entry(error).or_insert(0) += 1;
        } else {
            verified += 1;
        }
    }
    latencies.sort_by(f64::total_cmp);
    let percentile = |rank: usize| latencies[(latencies.len() * rank).div_ceil(100) - 1];
    let per_second = verified as f64 / elapsed.as_secs_f64();
    json!({
        "attempted": outcomes.len(), "verified": verified, "failed": outcomes.len() - verified, "failures": failures,
        "elapsedMs": elapsed.as_secs_f64() * 1000.0, "verifiedReadsPerSecond": per_second,
        "verifiedMiBPerSecond": per_second * (workload::OBJECT_BYTES as f64 / (1 << 20) as f64),
        "latencyMs": {"p50": percentile(50), "p95": percentile(95), "p99": percentile(99), "samples": outcomes.len()}
    })
}

fn deltas(trials: &Value, first_in_order: bool, mode: Mode) -> Value {
    let (first, second) = if first_in_order {
        (&trials[0], &trials[1])
    } else {
        (&trials[1], &trials[0])
    };
    let results: Vec<_> = first["phases"].as_array().unwrap().iter()
        .zip(second["phases"].as_array().unwrap())
        .map(|(before, after)| {
            let frontend_peak = before["rssKiB"]["peak"]["frontend"].as_i64()
                .zip(after["rssKiB"]["peak"]["frontend"].as_i64()).map(|(a,b)| b-a);
            let mut result = json!({
                "phase": after["phase"],
                "ownerReads": after["ownerReads"]["total"].as_i64().unwrap() - before["ownerReads"]["total"].as_i64().unwrap(),
                "verifiedMiBPerSecond": after["verifiedMiBPerSecond"].as_f64().unwrap() - before["verifiedMiBPerSecond"].as_f64().unwrap(),
                "p99Ms": after["latencyMs"]["p99"].as_f64().unwrap() - before["latencyMs"]["p99"].as_f64().unwrap(),
                "frontendPeakKiB": frontend_peak
            });
            if matches!(mode, Mode::Shared) {
                result["ownerOriginReads"] = json!(after["ownerReads"]["origin"].as_i64().unwrap() - before["ownerReads"]["origin"].as_i64().unwrap());
                result["ownerJoinedReads"] = json!(after["ownerReads"]["joined"].as_i64().unwrap() - before["ownerReads"]["joined"].as_i64().unwrap());
            }
            result
        }).collect();
    json!(results)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_checker_rejects_empty_extra_and_corrupt_frames() {
        assert!(verify_frame(b"abcd", 1, b"bc"));
        assert!(!verify_frame(b"abcd", 1, b"bd"));
        assert!(!verify_frame(b"abcd", 4, b"x"));
        assert!(!verify_frame(b"abcd", 0, b""));
        assert!(!verify_frame(
            &vec![0; FRAME_BYTES + 1],
            0,
            &vec![0; FRAME_BYTES + 1]
        ));
    }

    #[test]
    fn shared_oracle_requires_real_joins_without_charging_them_as_owner_loads() {
        let mut counts = FrontendReads {
            hits: 0,
            misses: 256,
            fills: 64,
            failures: 0,
            joins: 192,
        };
        assert!(shared_counts_match(&counts, 256, 64, true, true));
        assert!(!shared_counts_match(&counts, 256, 256, true, true));
        assert!(!shared_counts_match(&counts, 256, 64, true, false));
        counts.joins = 0;
        assert!(!shared_counts_match(&counts, 256, 64, true, true));
        counts.fills = 256;
        assert!(shared_counts_match(&counts, 256, 256, true, false));
        counts.failures = 1;
        assert!(!shared_counts_match(&counts, 256, 256, true, false));
    }
}

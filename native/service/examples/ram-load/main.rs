//! Rust client for the paired second-hit RAM mixed-v2 workload.
#![forbid(unsafe_code)]

mod local;
mod workload;

use local::{CALL_TIMEOUT, Server, TrialDir};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    env,
    error::Error,
    net::SocketAddrV4,
    path::{Path, PathBuf},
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
use workload::{Admission, Blob, Phase};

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
            .ok_or("usage: ram-load PATH_TO_FORGE_SERVICE [PAIRS=1..8]")?,
    )
    .canonicalize()?;
    let pairs = match args.next() {
        None => 1,
        Some(value) => value.to_str().ok_or("invalid pair count")?.parse::<u8>()?,
    };
    if !(1..=8).contains(&pairs) || args.next().is_some() {
        return Err("expected one to eight pairs".into());
    }
    tokio::select! {
        biased;
        result = interrupted() => { result?; Err("benchmark interrupted".into()) }
        result = run(&binary, pairs) => result,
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

async fn run(binary: &Path, pairs: u8) -> Result<()> {
    let binary_sha256 = local::binary_hash(binary)?;
    let machine = local::machine();
    let corpus = workload::corpus();
    let phases = workload::phases();
    let workload_hash = workload::workload_hash(&corpus, &phases);
    if workload_hash != workload::NODE_WORKLOAD_HASH {
        return Err("mixed-v2 workload fingerprint differs from Node".into());
    }

    for pair in 1..=pairs {
        let order = if pair % 2 == 1 {
            [Admission::First, Admission::Second]
        } else {
            [Admission::Second, Admission::First]
        };
        let mut trials = Vec::with_capacity(2);
        for admission in &order {
            trials.push(timeout(TRIAL_TIMEOUT, trial(binary, &corpus, &phases, admission)).await??);
        }
        let passed = trials.iter().all(|trial| trial["passed"] == true);
        let mut report = json!({
            "workload": "native-ram-load-mixed-v2", "generator": "rust-tonic", "pair": pair,
            "workloadHash": workload_hash, "binarySha256": binary_sha256, "seed": workload::SEED,
            "objectBytes": workload::OBJECT_BYTES, "lanes": READERS, "waves": workload::MIXED_WAVES,
            "ownerBytes": workload::OWNER_BYTES, "machine": machine, "passed": passed, "trials": trials,
            "rssSource": if cfg!(target_os = "linux") { Some("procfs VmRSS") } else { None },
            "sampleIntervalMs": if cfg!(target_os = "linux") { Some(SAMPLE_INTERVAL.as_millis()) } else { None }
        });
        if passed {
            report["secondHitMinusFirstHit"] = deltas(&report["trials"], pair % 2 == 1);
        }
        println!("{report}");
        if !passed {
            return Err("mixed-v2 trial failed verification or owner counter oracle".into());
        }
    }
    Ok(())
}

async fn trial(
    binary: &Path,
    corpus: &[Blob],
    phases: &[Phase],
    admission: &Admission,
) -> Result<Value> {
    let dir = TrialDir::new()?;
    let mut command = Server::command(binary, &dir.0);
    command
        .arg(&dir.0)
        .arg("0")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_MAX_BYTES", workload::OWNER_BYTES.to_string());
    let (mut owner, owner_address, inventory) = Server::start(command, true).await?;
    let inventory = inventory.ok_or("missing owner metrics listener")?;
    seed(owner_address, corpus).await?;

    let mut command = Server::command(binary, &dir.0);
    command
        .args(["frontend", &owner_address.port().to_string(), "0"])
        .env("FORGE_FRONTEND_RAM_BYTES", workload::RAM_BYTES.to_string())
        .env("FORGE_FRONTEND_RAM_ADMISSION", admission.name())
        .env("FORGE_SHARE_READS", "0");
    let (mut front, front_address, _) = Server::start(command, false).await?;
    let (a, b, c, d) = tokio::try_join!(
        reader(front_address),
        reader(front_address),
        reader(front_address),
        reader(front_address)
    )?;
    let mut readers = [a, b, c, d];
    let pids = [owner.pid(), front.pid(), std::process::id()];
    let mut results = Vec::with_capacity(phases.len());
    for phase in phases {
        let result = measure(&mut readers, corpus, phase, inventory, pids, admission).await?;
        let failed = result["passed"] != true;
        results.push(result);
        if failed {
            break;
        }
    }
    front.running()?;
    owner.running()?;
    Ok(json!({
        "admission": admission.name(), "capacityBytes": workload::RAM_BYTES,
        "passed": results.iter().all(|phase| phase["passed"] == true), "phases": results
    }))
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
            _ => unreachable!("invalid mixed-v2 burst width"),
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

async fn measure(
    readers: &mut [Client; READERS],
    corpus: &[Blob],
    phase: &Phase,
    inventory: SocketAddrV4,
    pids: [u32; 3],
    admission: &Admission,
) -> Result<Value> {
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
    let expected = phase.owner_calls(admission);

    let mut hot = Vec::new();
    let mut cold = Vec::new();
    let planned = phase.bursts.iter().flatten().count();
    for (&key, outcome) in phase.bursts.iter().flatten().zip(&outcomes) {
        let traffic = if key < READERS { &mut hot } else { &mut cold };
        traffic.push(outcome.clone());
    }
    let mut traffic = serde_json::Map::new();
    for (name, cohort) in [("hot", &hot), ("cold", &cold)] {
        if !cohort.is_empty() {
            traffic.insert(name.into(), summary(cohort, elapsed));
        }
    }
    let mut result = summary(&outcomes, elapsed);
    result["phase"] = json!(phase.name);
    result["planned"] = json!(planned);
    result["traffic"] = json!(traffic);
    result["rssKiB"] = match (rss_before, peak, rss_after) {
        (Some(before), Some(peak), Some(after)) => json!({
            "before": rss_roles(before), "peak": rss_roles(peak), "after": rss_roles(after), "samples": samples
        }),
        _ => Value::Null,
    };
    result["ownerReads"] = json!({"origin": origin, "joined": joined, "total": calls});
    result["expectedOwnerReads"] = json!(expected);
    result["passed"] = json!(result["verified"] == planned && calls == expected && joined == 0);
    Ok(result)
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

fn deltas(trials: &Value, first_in_order: bool) -> Value {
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
            json!({
                "phase": after["phase"],
                "ownerReads": after["ownerReads"]["total"].as_i64().unwrap() - before["ownerReads"]["total"].as_i64().unwrap(),
                "verifiedMiBPerSecond": after["verifiedMiBPerSecond"].as_f64().unwrap() - before["verifiedMiBPerSecond"].as_f64().unwrap(),
                "p99Ms": after["latencyMs"]["p99"].as_f64().unwrap() - before["latencyMs"]["p99"].as_f64().unwrap(),
                "frontendPeakKiB": frontend_peak
            })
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
}

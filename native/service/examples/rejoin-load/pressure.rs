//! Measure automatic repair while two direct authority uploads compete for transfer permits.

use super::{
    BYTES, PHASE_LIMIT, REPAIR_LIMIT, RETURNING_OWNER, Result, SEED, Trial, VERIFY_LIMIT,
    await_drain, local, owner, queue, repair_counters, stop_trial, traffic, verify, warmed_clients,
};
use crate::wire::google::bytestream::{ReadRequest, WriteRequest};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};
use tokio::{
    sync::{oneshot, watch},
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval, sleep_until, timeout},
};
use tokio_stream::{StreamExt, wrappers::IntervalStream};
use tonic::{Code, Request, Status};

const BACKLOG: usize = 96;
const WRITERS: usize = 2;
const MAX_PER_WRITER: usize = 14;
const FRAME: usize = 32 << 10;
const FRAMES: usize = 8;
const PAYLOAD: usize = FRAME * FRAMES;
const PACE: Duration = Duration::from_millis(120);
const WINDOW: Duration = Duration::from_secs(6);
const RPC: Duration = Duration::from_secs(5);
const MIN_OVERLAP: f64 = 0.95;

#[derive(Clone)]
struct Payload {
    key: [u8; 32],
    bytes: Arc<[u8]>,
}

impl Payload {
    fn new(id: usize) -> Result<Self> {
        let mut bytes = vec![0; PAYLOAD];
        bytes[..4].copy_from_slice(&(id as u32).to_le_bytes());
        let mut state = SEED + id as u32 + 1;
        for word in bytes[8..].as_chunks_mut::<4>().0 {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            *word = state.to_le_bytes();
        }
        // Route foreground writes to healthy group 1 while sharing the
        // authority's four transfer permits with group 0 repair.
        let key = (0..64u32)
            .find_map(|nonce| {
                bytes[4..8].copy_from_slice(&nonce.to_le_bytes());
                let key: [u8; 32] = Sha256::digest(&bytes).into();
                (key[0] % 2 == 1).then_some(key)
            })
            .ok_or("could not place authority upload")?;
        Ok(Self {
            key,
            bytes: bytes.into(),
        })
    }

    fn resource(&self) -> String {
        let digest: sha2::digest::Output<Sha256> = self.key.into();
        format!("blobs/{digest:x}/{PAYLOAD}")
    }
}

struct Sample {
    payload: Payload,
    began: Instant,
    ended: Instant,
    code: Code,
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}

async fn upload(
    client: &mut traffic::Client,
    payload: &Payload,
    mut ready: Option<oneshot::Sender<()>>,
) -> std::result::Result<(), Status> {
    let data = payload.bytes.clone();
    let mut resource = format!("uploads/pressure/{}", payload.resource());
    let mut ticks = interval(PACE);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut index = 0;
    let frames = IntervalStream::new(ticks).take(FRAMES).map(move |_| {
        let offset = index * FRAME;
        index += 1;
        // Synchronize on a paced stream that the client transport is
        // already polling, rather than on a spawned but unpolled RPC.
        if index == 5
            && let Some(ready) = ready.take()
        {
            let _ = ready.send(());
        }
        WriteRequest {
            resource_name: std::mem::take(&mut resource),
            write_offset: offset as i64,
            finish_write: index == FRAMES,
            data: data[offset..offset + FRAME].to_vec(),
        }
    });
    let reply = timeout(RPC, client.write(request(frames)))
        .await
        .map_err(|_| Status::deadline_exceeded("paced upload deadline"))??
        .into_inner();
    if reply.committed_size != PAYLOAD as i64 {
        return Err(Status::data_loss("wrong paced upload committed size"));
    }
    Ok(())
}

fn is_refusal(code: Code) -> bool {
    matches!(
        code,
        Code::ResourceExhausted | Code::Unavailable | Code::DeadlineExceeded
    )
}

async fn writer(
    mut client: traffic::Client,
    payloads: Vec<Payload>,
    stop: watch::Receiver<bool>,
    ready: oneshot::Sender<()>,
) -> std::result::Result<Vec<Sample>, String> {
    let mut ready = Some(ready);
    let mut samples = Vec::with_capacity(payloads.len());
    for payload in payloads {
        if *stop.borrow() {
            return Ok(samples);
        }
        let began = Instant::now();
        let code = match upload(&mut client, &payload, ready.take()).await {
            Ok(()) => Code::Ok,
            Err(error) if is_refusal(error.code()) => error.code(),
            Err(error) => return Err(format!("authority upload failed: {error}")),
        };
        samples.push(Sample {
            payload,
            began,
            ended: Instant::now(),
            code,
        });
    }
    if !*stop.borrow() {
        return Err("foreground writer exhausted its payload cap before the window ended".into());
    }
    Ok(samples)
}

fn overlap(lanes: &[Vec<Sample>; WRITERS], start: Instant, end: Instant) -> f64 {
    let simultaneous: Duration = lanes[0]
        .iter()
        .flat_map(|left| {
            lanes[1].iter().map(move |right| {
                end.min(left.ended)
                    .min(right.ended)
                    .saturating_duration_since(start.max(left.began).max(right.began))
            })
        })
        .sum();
    simultaneous.as_secs_f64() / (end - start).as_secs_f64()
}

fn latency_p99(times: impl Iterator<Item = Duration>) -> Option<f64> {
    let mut times: Vec<_> = times.collect();
    times.sort_unstable();
    let rank = (times.len() * 99).div_ceil(100);
    rank.checked_sub(1).map(|i| times[i].as_secs_f64() * 1000.0)
}

fn foreground_report(
    lanes: &[Vec<Sample>; WRITERS],
    start: Instant,
    end: Instant,
) -> Result<Value> {
    let coverage = overlap(lanes, start, end);
    let mut completions = [0; WRITERS];
    let mut results = Vec::new();
    for (lane, samples) in lanes.iter().enumerate() {
        for sample in samples
            .iter()
            .filter(|sample| (start..end).contains(&sample.ended))
        {
            completions[lane] += usize::from(sample.code == Code::Ok);
            results.push(sample);
        }
    }
    if coverage < MIN_OVERLAP || completions.contains(&0) {
        return Err(format!(
            "insufficient foreground pressure: overlap={coverage:.3}, acknowledgements={completions:?}"
        ).into());
    }
    let mut outcomes = BTreeMap::new();
    for sample in &results {
        *outcomes
            .entry(format!("{:?}", sample.code))
            .or_insert(0usize) += 1;
    }
    let acknowledged: usize = completions.iter().sum();
    let latencies = |acknowledged_only: bool| {
        latency_p99(
            results
                .iter()
                .filter(|sample| !acknowledged_only || sample.code == Code::Ok)
                .map(|sample| sample.ended - sample.began),
        )
    };
    Ok(json!({
        "clientTwoRpcOverlap":coverage, "attemptsCompleted":results.len(), "outcomes":outcomes,
        "acknowledgedByWriter":completions, "acknowledged":acknowledged,
        "refused":results.len()-acknowledged, "acknowledgedLogicalBytes":acknowledged*PAYLOAD,
        "allP99Ms":latencies(false), "acknowledgedP99Ms":latencies(true),
    }))
}

async fn read_exact(client: &mut traffic::Client, payload: &Payload) -> Result<()> {
    timeout(RPC, async {
        let mut frames = client
            .read(request(ReadRequest {
                resource_name: payload.resource(),
                ..Default::default()
            }))
            .await?
            .into_inner();
        let mut offset = 0;
        while let Some(frame) = frames.message().await? {
            let end = offset + frame.data.len();
            if end == offset || payload.bytes.get(offset..end) != Some(frame.data.as_ref()) {
                return Err("incorrect foreground replica bytes".into());
            }
            offset = end;
        }
        if offset != PAYLOAD {
            return Err("short foreground replica read".into());
        }
        Ok(())
    })
    .await?
}

async fn verify_foreground(
    owners: &[Option<super::Node>],
    payloads: Vec<Payload>,
) -> Result<usize> {
    let mut readers = JoinSet::new();
    for owner in &owners[3..] {
        let address = owner.as_ref().unwrap().address;
        let payloads = payloads.clone();
        readers.spawn(async move {
            let mut client = traffic::connect(address).await.map_err(|e| e.to_string())?;
            for payload in &payloads {
                read_exact(&mut client, payload)
                    .await
                    .map_err(|e| format!("{address}, {}: {e}", payload.resource()))?;
            }
            Ok::<_, String>(payloads.len())
        });
    }
    let mut copies = 0;
    while let Some(reader) = readers.join_next().await {
        copies += reader??;
    }
    if copies != 3 * payloads.len() {
        return Err("missing foreground replica verification".into());
    }
    Ok(copies)
}

pub(super) async fn run(binary: &Path, local_verify: bool) -> Result<()> {
    let [corpus, ..] = traffic::corpus(BACKLOG * 2)?;
    let backlog: Vec<_> = corpus
        .iter()
        .filter(|blob| blob.group() == 0)
        .cloned()
        .collect();
    if backlog.len() != BACKLOG {
        return Err("unexpected backlog corpus size".into());
    }
    let mut payloads = (0..WRITERS * MAX_PER_WRITER)
        .map(Payload::new)
        .collect::<Result<Vec<_>>>()?;
    let mut hash = Sha256::new();
    hash.update(b"forge-rejoin-pressure-v1");
    hash.update(traffic::fingerprint(&[backlog.clone(), vec![], vec![]]));
    for payload in &payloads {
        hash.update(payload.key);
    }
    println!(
        "{}",
        json!({
            "type":"workload", "name":"forge-rejoin-pressure-v1", "binarySha256":local::binary_hash(binary)?,
            "workloadSha256":format!("{:x}", hash.finalize()), "host":local::machine(),
            "backlogEntries":BACKLOG, "backlogObjectBytes":BYTES, "authorityWriters":WRITERS, "localVerify":local_verify,
            "authorityObjectBytes":PAYLOAD, "maxWritesPerWriter":MAX_PER_WRITER,
            "frameBytes":FRAME, "frameIntervalMs":PACE.as_millis(), "windowMs":WINDOW.as_millis(),
        })
    );
    let Trial {
        root,
        actions,
        paths,
        mut owners,
        authority,
        edges,
        metrics,
    } = Trial::start(binary, true, local_verify).await?;
    let address = metrics.ok_or("missing authority metrics address")?;
    let edge_clients = warmed_clients(&edges, &corpus[..2]).await?;
    let mut down = owners[RETURNING_OWNER].take().unwrap();
    down.server.running()?;
    let port = down.address.port();
    down.server.stop().await?;
    let offline = timeout(PHASE_LIMIT, traffic::measure(&edge_clients, &backlog)).await??;
    println!("{}", json!({"type":"backlog", "traffic":offline.report()}));
    if offline.acknowledged().count() != BACKLOG {
        return Err("pressure requires all backlog writes to be acknowledged".into());
    }
    let initial = queue(binary, &root.0, &actions).await?;
    if initial.0 != [BACKLOG as u64, 0] || repair_counters(address).await?.completed != [0, 0] {
        return Err(format!("unexpected initial debt or repair completions {initial:?}").into());
    }
    for (edge, client) in edge_clients.iter().take(2).enumerate() {
        let probe = offline
            .degraded_probe(edge)
            .ok_or("missing degraded write on edge")?;
        traffic::confirm(&mut client.clone(), probe).await?;
    }

    let (stop, stopped) = watch::channel(false);
    let mut writers = JoinSet::new();
    let mut ready_signals = Vec::with_capacity(WRITERS);
    for lane in 0..WRITERS {
        let client = traffic::connect(authority.address).await?;
        let (ready, primed) = oneshot::channel();
        ready_signals.push(primed);
        let lane_payloads: Vec<_> = payloads.drain(..MAX_PER_WRITER).collect();
        let stopped = stopped.clone();
        writers.spawn(async move { (lane, writer(client, lane_payloads, stopped, ready).await) });
    }
    timeout(Duration::from_secs(3), async {
        for ready in ready_signals {
            ready.await?;
        }
        Ok::<_, oneshot::error::RecvError>(())
    })
    .await??;
    let restart_began = Instant::now();
    owners[RETURNING_OWNER] = Some(
        timeout(
            Duration::from_secs(3),
            owner(binary, &root, &paths[RETURNING_OWNER], port, local_verify),
        )
        .await??,
    );
    let ready_at = Instant::now();
    let begin = repair_counters(address).await?;
    let start = Instant::now();
    sleep_until(start + WINDOW).await;
    let finish = repair_counters(address).await?;
    let end = Instant::now();
    stop.send(true)?;
    let collect = async {
        let mut samples = std::array::from_fn(|_| Vec::new());
        while let Some(result) = writers.join_next().await {
            let (lane, result) = result?;
            samples[lane] = result?;
        }
        Ok::<_, Box<dyn std::error::Error>>(samples)
    };
    let (samples, drained) = tokio::join!(
        collect,
        await_drain(binary, &root.0, &actions, REPAIR_LIMIT)
    );
    let samples = samples?;
    let return_overlap = overlap(&samples, restart_began, end);
    if return_overlap < MIN_OVERLAP {
        return Err(
            format!("insufficient foreground overlap through return: {return_overlap:.3}").into(),
        );
    }
    let foreground = foreground_report(&samples, start, end)?;
    let [completed_total, healthy_completions] = finish.completed;
    if begin.completed[1] != 0 || healthy_completions != 0 || completed_total > BACKLOG as u64 {
        return Err("unexpected repair completions during pressure".into());
    }
    let completed = completed_total
        .checked_sub(begin.completed[0])
        .ok_or("repair completion counter regressed")?;
    let remaining = BACKLOG as u64 - completed_total;
    let foreground_objects: Vec<_> = samples
        .into_iter()
        .flatten()
        .filter(|sample| sample.code == Code::Ok)
        .map(|sample| sample.payload)
        .collect();
    println!(
        "{}",
        json!({
            "type":"pressure", "observedWindowMs":(end-start).as_secs_f64()*1000.0,
            "ownerReadyToWindowStartMs":(start-ready_at).as_secs_f64()*1000.0,
            "clientTwoRpcOverlapThroughReturn":return_overlap,
            "completedBeforeWindow":begin.completed[0], "completedDuringWindow":completed,
            "remainingAtWindowEnd":remaining, "foreground":foreground,
        })
    );

    let drained = drained?;
    if repair_counters(address).await?.completed != [BACKLOG as u64, 0] {
        return Err("final repair completions differed from the initial obligations".into());
    }
    let (backlog_copies, foreground_copies) = timeout(VERIFY_LIMIT, async {
        tokio::try_join!(
            verify(&owners, backlog),
            verify_foreground(&owners, foreground_objects)
        )
    })
    .await??;
    stop_trial(edges, authority, owners).await?;
    println!(
        "{}",
        json!({
            "type":"pressure_recovery", "passed":true, "finalDebtByGroup":[0,0],
            "windowEndToObservedDrainMs":(drained-end).as_secs_f64()*1000.0,
            "verifiedBacklogCopies":backlog_copies, "verifiedForegroundCopies":foreground_copies,
            "verifiedForegroundAcknowledgements":foreground_copies/3,
        })
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn foreground_is_distinct_and_fits_the_healthy_owner_budget() {
        let mut keys = HashSet::new();
        for id in 0..(WRITERS * MAX_PER_WRITER) {
            let payload = Payload::new(id).unwrap();
            assert_eq!(payload.bytes.len(), 256 << 10);
            assert_eq!(payload.key[0] % 2, 1);
            assert!(keys.insert(payload.key));
        }
        assert_eq!(keys.len() * PAYLOAD, 7 << 20);
    }

    #[test]
    fn overlap_clips_to_window_and_p99_uses_full_observed_latency() {
        let origin = Instant::now();
        let at = |ms| origin + Duration::from_millis(ms);
        let sample = |begin, end| Sample {
            payload: Payload {
                key: [0; 32],
                bytes: Arc::from([]),
            },
            began: at(begin),
            ended: at(end),
            code: Code::Ok,
        };
        let lanes = [vec![sample(0, 80), sample(95, 120)], vec![sample(10, 110)]];
        assert_eq!(overlap(&lanes, at(20), at(100)), 0.8125);
        assert_eq!(
            latency_p99([Duration::from_millis(1), Duration::from_millis(10)].into_iter()),
            Some(10.0)
        );
        assert!(foreground_report(&lanes, at(20), at(100)).is_err());
    }
}

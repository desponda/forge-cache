//! Verified CAS reads through interchangeable loopback frontends.
use super::{
    BATCH_ITEMS, BLOB_BYTES, Blob, CONNECT_TIMEOUT, Client, Deadline, Options, PHASE_TIMEOUT,
    RPC_TIMEOUT, Result, SHA256,
    api::{BatchReadBlobsRequest, BatchReadBlobsResponse},
    check_read, percentile_ms,
};
use serde_json::{Value, json};
use std::{
    io::{self, Write},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::Semaphore,
    task::{JoinSet, spawn_blocking},
    time::timeout_at,
};
use tonic::{Request, transport::Endpoint};

const MAX_ENDPOINTS: usize = 4;
const MAX_LANES: usize = 8;
const MAX_WORKERS: usize = 4;
const USAGE: &str = "guest-load route verify PORT[,PORT...] FIRST COUNT LANES CPU_WORKERS \
    (1..=4 distinct loopback ports, lanes 1..=8 evenly divided by port count, workers 1..=4 and at most lanes)";

struct Trial {
    range: Options,
    ports: Vec<u16>,
    lanes: usize,
    workers: usize,
}

impl Trial {
    fn parse(args: &[&str]) -> Result<Self> {
        let ["verify", ports, first, count, lanes, workers] = args else {
            return Err(USAGE.into());
        };
        let ports: Vec<u16> = ports
            .split(',')
            .take(MAX_ENDPOINTS + 1)
            .map(str::parse)
            .collect::<std::result::Result<_, _>>()?;
        let lanes: usize = lanes.parse()?;
        let workers: usize = workers.parse()?;
        if !(1..=MAX_ENDPOINTS).contains(&ports.len())
            || ports
                .iter()
                .enumerate()
                .any(|(i, port)| *port == 0 || ports[..i].contains(port))
            || !(1..=MAX_LANES).contains(&lanes)
            || !lanes.is_multiple_of(ports.len())
            || !(1..=MAX_WORKERS.min(lanes)).contains(&workers)
        {
            return Err(USAGE.into());
        }
        let range = Options::parse(&["verify", &ports[0].to_string(), first, count])?;
        if range.count.div_ceil(BATCH_ITEMS as u64) < lanes as u64 {
            return Err("use enough items for at least one batch per lane".into());
        }
        Ok(Self {
            range,
            ports,
            lanes,
            workers,
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Batch {
    first: u64,
    count: u64,
}

struct Work {
    first: u64,
    count: u64,
    next: AtomicUsize,
    stopped: AtomicBool,
}

impl Work {
    fn new(trial: &Trial) -> Self {
        Self {
            first: trial.range.first,
            count: trial.range.count,
            next: AtomicUsize::new(trial.lanes),
            stopped: AtomicBool::new(false),
        }
    }

    fn batch(&self, index: usize) -> Option<Batch> {
        let offset = index as u64 * BATCH_ITEMS as u64;
        (offset < self.count).then(|| Batch {
            first: self.first + offset,
            count: (self.count - offset).min(BATCH_ITEMS as u64),
        })
    }

    fn claim(&self, initial: Option<usize>) -> Option<Batch> {
        if self.stopped.load(Ordering::Acquire) {
            return None;
        }
        // Reserve one initial batch for each lane. After that, whichever
        // lane finishes can claim the next batch, independent of endpoint.
        self.batch(initial.unwrap_or_else(|| self.next.fetch_add(1, Ordering::Relaxed)))
    }
}

struct Failure {
    stage: &'static str,
    reason: String,
    first: Option<u64>,
    code: Option<String>,
}

impl Failure {
    fn new(stage: &'static str, reason: impl ToString) -> Self {
        Self {
            stage,
            reason: reason.to_string().chars().take(512).collect(),
            first: None,
            code: None,
        }
    }

    fn info(self, lane: usize) -> Value {
        json!({
            "lane": lane, "stage": self.stage, "first": self.first,
            "grpcCode": self.code, "reason": self.reason,
        })
    }
}

type Attempt<T> = std::result::Result<T, Failure>;

#[derive(Default)]
struct Stats {
    connected: usize,
    attempted: usize,
    samples: Vec<Duration>,
    groups: [u64; 4],
    preparation: Duration,
    validation: Duration,
    cpu_wait: Duration,
    failures: Vec<Value>,
}

impl Stats {
    fn merge(&mut self, one: Self) {
        self.connected += one.connected;
        self.attempted += one.attempted;
        self.samples.extend(one.samples);
        for (total, count) in self.groups.iter_mut().zip(one.groups) {
            *total += count;
        }
        self.preparation += one.preparation;
        self.validation += one.validation;
        self.cpu_wait += one.cpu_wait;
        self.failures.extend(one.failures);
    }

    fn items(&self) -> u64 {
        self.groups.iter().sum()
    }
}

async fn cpu<T: Send + 'static>(
    permits: &Arc<Semaphore>,
    deadline: Deadline,
    waited: &mut Duration,
    job: impl FnOnce() -> T + Send + 'static,
) -> Attempt<(T, Duration)> {
    let start = Instant::now();
    let permit = timeout_at(deadline, permits.clone().acquire_owned()).await;
    *waited += start.elapsed();
    let permit = permit
        .map_err(|_| Failure::new("deadline", "phase expired waiting for CPU"))?
        .map_err(|error| Failure::new("cpu", error))?;
    if Deadline::now() >= deadline {
        return Err(Failure::new("deadline", "phase expired before CPU work"));
    }
    let output = spawn_blocking(move || {
        let _permit = permit;
        let start = Instant::now();
        (job(), start.elapsed())
    })
    .await
    .map_err(|error| Failure::new("cpu", error))?;
    if Deadline::now() >= deadline {
        return Err(Failure::new("deadline", "phase expired during CPU work"));
    }
    Ok(output)
}

fn checked_groups(blobs: &[Blob], reply: BatchReadBlobsResponse) -> Attempt<[u64; 4]> {
    check_read(blobs, reply, None, None).map_err(|error| Failure::new("verify", error))?;
    let mut groups = [0; 4];
    for blob in blobs {
        groups[usize::from(blob.first_digest_byte) % 4] += 1;
    }
    Ok(groups)
}

async fn verify(
    client: &mut Client,
    batch: &Batch,
    permits: &Arc<Semaphore>,
    deadline: Deadline,
    stats: &mut Stats,
) -> Attempt<()> {
    let Batch { first, count } = *batch;
    let (blobs, prep) = cpu(permits, deadline, &mut stats.cpu_wait, move || {
        (0..count)
            .map(|offset| Blob::at(first + offset))
            .collect::<Vec<_>>()
    })
    .await?;
    stats.preparation += prep;
    let limit = deadline.min(Deadline::now() + RPC_TIMEOUT);
    let mut request = Request::new(BatchReadBlobsRequest {
        digest_function: SHA256,
        digests: blobs.iter().map(|blob| blob.digest.clone()).collect(),
        ..Default::default()
    });
    request.set_timeout(limit.saturating_duration_since(Deadline::now()));
    stats.attempted += 1;
    let start = Instant::now();
    let reply = timeout_at(limit, client.batch_read_blobs(request))
        .await
        .map_err(|_| Failure::new("rpc", "batch read deadline exceeded"))?
        .map_err(|status| {
            let mut error = Failure::new("rpc", status.message());
            error.code = Some(format!("{:?}", status.code()));
            error
        })?;
    let rpc = start.elapsed();
    let (groups, validation) = cpu(permits, deadline, &mut stats.cpu_wait, move || {
        checked_groups(&blobs, reply.into_inner())
    })
    .await?;
    stats.validation += validation;
    for (total, count) in stats.groups.iter_mut().zip(groups?) {
        *total += count;
    }
    stats.samples.push(rpc);
    Ok(())
}

async fn connect(port: u16, limit: Deadline) -> Attempt<Client> {
    let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .map_err(|error| Failure::new("connect", error))?
        .connect_timeout(CONNECT_TIMEOUT);
    let channel = timeout_at(limit, endpoint.connect())
        .await
        .map_err(|_| Failure::new("connect", "connection deadline exceeded"))?
        .map_err(|error| Failure::new("connect", error))?;
    Ok(Client::new(channel)
        .max_decoding_message_size(4 << 20)
        .max_encoding_message_size(4 << 20))
}

async fn lane(
    index: usize,
    mut client: Client,
    work: Arc<Work>,
    permits: Arc<Semaphore>,
    deadline: Deadline,
) -> Stats {
    let mut stats = Stats::default();
    let mut initial = Some(index);
    while let Some(batch) = work.claim(initial.take()) {
        if let Err(mut failure) = verify(&mut client, &batch, &permits, deadline, &mut stats).await
        {
            failure.first = Some(batch.first);
            stats.failures.push(failure.info(index));
            work.stopped.store(true, Ordering::Release);
            break;
        }
    }
    stats
}

fn millis(value: Duration) -> f64 {
    value.as_secs_f64() * 1000.0
}

fn stats_json(stats: &mut Stats, wall: Duration) -> Value {
    stats.samples.sort_unstable();
    let p = |rank| (!stats.samples.is_empty()).then(|| percentile_ms(&stats.samples, rank));
    let items = stats.items();
    let bytes = items * BLOB_BYTES as u64;
    json!({
        "connectedLanes": stats.connected,
        "attemptedRpcCalls": stats.attempted,
        "verifiedRpcCalls": stats.samples.len(),
        "failedRpcCalls": stats.attempted - stats.samples.len(),
        "verifiedItems": items,
        "verifiedBytes": bytes,
        "verifiedBytesPerSecond": (!wall.is_zero()).then_some(bytes as f64 / wall.as_secs_f64()),
        "verifiedItemsByDigestMod4": stats.groups,
        "verifiedRpcMs": {"p50": p(50), "p95": p(95), "p99": p(99)},
        "timeMs": {
            "preparationWorkerSum": millis(stats.preparation),
            "validationWorkerSum": millis(stats.validation),
            "cpuAdmissionWaitLaneSum": millis(stats.cpu_wait),
        },
        "failures": stats.failures,
    })
}

fn report(trial: &Trial, stats: Vec<Stats>, setup: Duration, wall: Duration) -> Value {
    let mut total = Stats::default();
    let mut minimum = u64::MAX;
    let mut maximum = 0;
    let mut all_endpoints_verified = true;
    let mut endpoints = Vec::with_capacity(stats.len());
    for (port, mut one) in trial.ports.iter().zip(stats) {
        let items = one.items();
        minimum = minimum.min(items);
        maximum = maximum.max(items);
        all_endpoints_verified &= items > 0;
        let mut row = stats_json(&mut one, wall);
        row["port"] = json!(port);
        endpoints.push(row);
        total.merge(one);
    }
    let passed = all_endpoints_verified
        && total.items() == trial.range.count
        && total.samples.len() as u64 == trial.range.count.div_ceil(BATCH_ITEMS as u64)
        && total.attempted == total.samples.len()
        && total.connected == trial.lanes
        && total.failures.is_empty();
    json!({
        "workload": "guest-load-routing-v1",
        "mode": "verify",
        "first": trial.range.first,
        "requestedCount": trial.range.count,
        "lanes": trial.lanes, "cpuWorkers": trial.workers,
        "batchItems": BATCH_ITEMS, "blobBytes": BLOB_BYTES,
        "connectMs": millis(setup), "elapsedMs": millis(wall),
        "endpointItemSkew": {"min": minimum, "max": maximum},
        "total": stats_json(&mut total, wall),
        "endpoints": endpoints,
        "passed": passed,
    })
}

async fn measure(trial: Trial) -> Result<Value> {
    let mut stats: Vec<_> = trial.ports.iter().map(|_| Stats::default()).collect();
    let mut connections = JoinSet::new();
    let setup = Instant::now();
    let limit = Deadline::now() + CONNECT_TIMEOUT;
    for i in 0..trial.lanes {
        let target = i % trial.ports.len();
        let port = trial.ports[target];
        connections.spawn(async move { (i, target, connect(port, limit).await) });
    }
    let mut clients = Vec::with_capacity(trial.lanes);
    while let Some(joined) = connections.join_next().await {
        let (i, target, result) = joined?;
        match result {
            Ok(client) => {
                stats[target].connected += 1;
                clients.push((i, target, client));
            }
            Err(failure) => stats[target].failures.push(failure.info(i)),
        }
    }
    let setup = setup.elapsed();
    if clients.len() != trial.lanes {
        return Ok(report(&trial, stats, setup, Duration::ZERO));
    }
    let start = Instant::now();
    let deadline = Deadline::now() + PHASE_TIMEOUT;
    let permits = Arc::new(Semaphore::new(trial.workers));
    let work = Arc::new(Work::new(&trial));
    let mut tasks = JoinSet::new();
    for (i, target, client) in clients {
        let work = work.clone();
        let permits = permits.clone();
        tasks.spawn(async move { (target, lane(i, client, work, permits, deadline).await) });
    }
    while let Some(joined) = tasks.join_next().await {
        let (target, lane_stats) = joined?;
        stats[target].merge(lane_stats);
    }
    Ok(report(&trial, stats, setup, start.elapsed()))
}

pub(super) async fn run(args: &[&str], extra: bool) -> Result<()> {
    if args == ["--help"] && !extra {
        writeln!(io::stdout().lock(), "{USAGE}")?;
        return Ok(());
    }
    if extra {
        return Err(USAGE.into());
    }
    let result = measure(Trial::parse(args)?).await?;
    writeln!(io::stdout().lock(), "{result}")?;
    if result["passed"] == true {
        Ok(())
    } else {
        Err("routing trial did not verify every item across the configured endpoints".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::batch_read_blobs_response::Response;

    fn trial() -> Trial {
        Trial::parse(&["verify", "1111,2222", "20", "67", "2", "2"]).unwrap()
    }

    #[test]
    fn validates_addresses_workers_width_and_one_reserved_batch_per_lane() {
        assert!(
            Trial::parse(&["verify", "1,65535", "18446744073709551583", "33", "2", "2",]).is_ok()
        );
        for args in [
            ["verify", "0", "1", "16", "1", "1"],
            ["verify", "65536", "1", "16", "1", "1"],
            ["verify", "1,1", "1", "33", "2", "2"],
            ["verify", "1,", "1", "33", "2", "2"],
            ["verify", "1,2,3,4,5", "1", "81", "5", "1"],
            ["verify", "127.0.0.2:1", "1", "16", "1", "1"],
            ["verify", "1,2", "1", "33", "3", "2"],
            ["verify", "1", "1", "1000", "9", "1"],
            ["verify", "1", "1", "1000", "6", "5"],
            ["verify", "1", "1", "1000", "2", "3"],
            ["verify", "1,2", "1", "16", "2", "2"],
            ["verify", "1", "1", "1048577", "2", "2"],
            ["verify", "1", "18446744073709551615", "17", "1", "1"],
            ["seed", "1", "1", "33", "1", "1"],
        ] {
            assert!(Trial::parse(&args).is_err(), "{args:?}");
        }
    }

    #[test]
    fn ready_lane_can_take_any_unassigned_batch_without_replaying_a_stalled_lane() {
        let work = Work::new(&trial());
        let blocked = work.claim(Some(0)).unwrap();
        let mut ready = vec![work.claim(Some(1)).unwrap()];
        while let Some(batch) = work.claim(None) {
            ready.push(batch);
        }
        assert_eq!(
            blocked,
            Batch {
                first: 20,
                count: 16
            }
        );
        assert_eq!(
            ready,
            [
                Batch {
                    first: 36,
                    count: 16
                },
                Batch {
                    first: 52,
                    count: 16
                },
                Batch {
                    first: 68,
                    count: 16
                },
                Batch {
                    first: 84,
                    count: 3
                },
            ]
        );
        assert!(work.claim(None).is_none());
        let stopped = Work::new(&trial());
        stopped.stopped.store(true, Ordering::Release);
        assert!(stopped.claim(Some(0)).is_none());
        assert!(stopped.claim(None).is_none());
    }

    fn response(blob: &Blob) -> Response {
        Response {
            digest: Some(blob.digest.clone()),
            data: blob.data.clone().into(),
            ..Default::default()
        }
    }

    #[test]
    fn exact_bytes_gate_each_whole_batch() {
        let blobs = [Blob::at(20), Blob::at(21)];
        let [a, b] = blobs.each_ref().map(response);
        let reply = |responses| BatchReadBlobsResponse { responses };
        let expected = {
            let mut groups = [0; 4];
            for blob in &blobs {
                groups[usize::from(blob.first_digest_byte) % 4] += 1;
            }
            groups
        };
        assert_eq!(
            checked_groups(&blobs, reply(vec![b.clone(), a.clone()])).ok(),
            Some(expected)
        );
        let mut wrong = b.clone();
        let mut data = wrong.data.to_vec();
        data[BLOB_BYTES - 1] ^= 1;
        wrong.data = data.into();
        for replies in [vec![a.clone(), wrong], vec![a.clone(), a.clone()], vec![b]] {
            let failure =
                checked_groups(&blobs, reply(replies)).expect_err("invalid batch was verified");
            assert_eq!(failure.stage, "verify");
        }
    }

    #[test]
    fn report_reconciles_endpoint_skew_and_never_credits_an_unverified_attempt() {
        let one = || Stats {
            connected: 1,
            attempted: 1,
            groups: [16, 0, 0, 0],
            samples: vec![Duration::from_millis(8)],
            ..Default::default()
        };
        let two = || Stats {
            connected: 1,
            attempted: 4,
            groups: [0, 31, 20, 0],
            samples: [10, 3, 6, 5].map(Duration::from_millis).to_vec(),
            ..Default::default()
        };
        let wall = Duration::from_millis(50);
        let setup = Duration::from_millis(5);
        let success = report(&trial(), vec![one(), two()], setup, wall);
        assert_eq!(success["passed"], true);
        assert_eq!(success["endpointItemSkew"], json!({"min": 16, "max": 51}));
        assert_eq!(success["total"]["verifiedBytes"], 67 * BLOB_BYTES);
        assert_eq!(success["total"]["verifiedRpcCalls"], 5);
        assert_eq!(
            success["endpoints"][1]["verifiedRpcMs"],
            json!({"p50":5.0, "p95":10.0, "p99":10.0})
        );
        assert_eq!(
            success["total"]["verifiedRpcMs"],
            json!({"p50":6.0, "p95":10.0, "p99":10.0})
        );

        let mut failed = two();
        failed.samples.pop();
        failed.groups[2] -= 3;
        failed
            .failures
            .push(Failure::new("verify", "corrupt").info(1));
        let failure = report(&trial(), vec![one(), failed], setup, wall);
        assert_eq!(failure["passed"], false);
        assert_eq!(failure["total"]["verifiedBytes"], 64 * BLOB_BYTES);
        assert_eq!(failure["total"]["failedRpcCalls"], 1);
        assert_eq!(failure["endpoints"][1]["failures"][0]["stage"], "verify");

        let startup = report(
            &trial(),
            vec![Stats::default(), Stats::default()],
            setup,
            Duration::ZERO,
        );
        assert_eq!(startup["passed"], false);
        assert_eq!(startup["total"]["attemptedRpcCalls"], 0);
        assert!(startup["total"]["verifiedBytesPerSecond"].is_null());
    }
}

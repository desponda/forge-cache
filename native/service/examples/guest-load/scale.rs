//! Bounded concurrent replay of the deterministic guest workload.
//!
//! The CLI is `guest-load scale seed|verify PORT FIRST COUNT CLIENTS`.
//! Each lane owns a disjoint sequence of at-most-16-item RPC batches; reports
//! include verified object totals, initial group counts and RPC percentiles.
//! `cargo test --example guest-load` covers lane partitioning, exact loopback
//! writes and reads, and rejection of a corrupted read response.
//!
//! Client calibration uses a separate report version:
//! `guest-load headroom local FIRST COUNT LANES CPU_WORKERS`
//! `guest-load headroom verify PORT FIRST COUNT LANES CPU_WORKERS`.
//! Local runs build copied replies in memory and run the exact verifier,
//! including status, digest, length and bytes. They have no gRPC transport.
//! Use the same range, lanes and worker cap in both runs. Headroom uses up to
//! eight lanes with one batch of no more than 16 items per lane. Generation,
//! hashing, local reply copies and validation share up to four CPU slots.
//! Local and routed runs have identical expected payloads. Report generation,
//! hash/encoding, fixture copy and validation as sums of worker elapsed time,
//! including preemption. These are not process CPU ticks. RPC lane time also
//! sums waits that can coincide. Busy wall times merge concurrent intervals,
//! and their intersection is reported as CPU/RPC overlap. Total phase wall
//! time also includes connection setup, scheduling and request construction.
//! Local throughput measures the client path with an in-memory reply source,
//! and omits transport and service CPU. Carry the independent ceiling,
//! routed rate and resource samples together when assessing spare capacity.
use super::{
    BATCH_ITEMS, BLOB_BYTES, Blob, CONNECT_TIMEOUT, Client, Deadline, Mode, Options, PHASE_TIMEOUT,
    RPC_TIMEOUT, Result, SHA256,
    api::{BatchReadBlobsRequest, BatchReadBlobsResponse, batch_read_blobs_response},
    check_read, percentile_ms, run_batch,
};
use serde_json::{Value, json};
use std::{
    io::{self, Write},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::Semaphore,
    task::{JoinSet, spawn_blocking},
    time::{timeout, timeout_at},
};
use tonic::{Request, transport::Endpoint};

const USAGE: &str = "guest-load scale seed|verify PORT FIRST COUNT CLIENTS (CLIENTS 1..=4)";
const MAX_CLIENTS: usize = 4;
const MAX_HEADROOM_LANES: usize = 8;
const MAX_CPU_WORKERS: usize = 4;
const HEADROOM_USAGE: &str = "guest-load headroom local FIRST COUNT LANES CPU_WORKERS\n       guest-load headroom verify PORT FIRST COUNT LANES CPU_WORKERS (LANES 1..=8, CPU_WORKERS 1..=4 and at most LANES)";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Batch {
    first: u64,
    count: u64,
}

fn options(args: &[&str]) -> Result<(Options, usize)> {
    let [base @ .., clients] = args else {
        return Err(USAGE.into());
    };
    if base.len() != 4 {
        return Err(USAGE.into());
    }
    let options = Options::parse(base)?;
    let clients = clients.parse()?;
    if !(1..=MAX_CLIENTS).contains(&clients) {
        return Err(USAGE.into());
    }
    Ok((options, clients))
}

fn batches(options: &Options, clients: usize, lane: usize) -> impl Iterator<Item = Batch> {
    let width = BATCH_ITEMS as u64;
    (lane as u64..options.count.div_ceil(width))
        .step_by(clients)
        .map(move |batch| {
            let offset = batch * width;
            Batch {
                first: options.first + offset,
                count: (options.count - offset).min(width),
            }
        })
}

#[derive(Default)]
struct LaneReport {
    attempted_calls: usize,
    samples: Vec<Duration>,
    groups: [u64; 4],
    failure: Option<Value>,
}

async fn lane(
    index: usize,
    clients: usize,
    options: Arc<Options>,
    endpoint: Endpoint,
    deadline: Deadline,
    stop: Arc<AtomicBool>,
) -> LaneReport {
    let mut report = LaneReport::default();
    let channel = match timeout(CONNECT_TIMEOUT, endpoint.connect()).await {
        Ok(Ok(channel)) => channel,
        result => {
            let error = match result {
                Ok(Err(error)) => error.to_string(),
                _ => "connection deadline exceeded".to_owned(),
            };
            report.failure = Some(json!({"lane":index, "stage":"connect", "error":error}));
            stop.store(true, Ordering::Relaxed);
            return report;
        }
    };
    let mut client = Client::new(channel)
        .max_decoding_message_size(4 << 20)
        .max_encoding_message_size(4 << 20);
    for batch in batches(&options, clients, index) {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let mut blobs: Vec<_> = (0..batch.count)
            .map(|offset| Blob::at(batch.first + offset))
            .collect();
        if Deadline::now() >= deadline {
            report.failure = Some(json!({
                "lane":index, "stage":"prepare", "first":batch.first,
                "count":batch.count, "error":"phase deadline exceeded",
            }));
            stop.store(true, Ordering::Relaxed);
            break;
        }
        report.attempted_calls += 1;
        match run_batch(&mut client, options.mode, &mut blobs, deadline, None).await {
            Ok((elapsed, _)) => {
                report.samples.push(elapsed);
                for blob in &blobs {
                    let byte = u8::from_str_radix(&blob.digest.hash[..2], 16)
                        .expect("corpus digest has a hexadecimal first byte");
                    report.groups[usize::from(byte) % 4] += 1;
                }
            }
            Err(error) => {
                let reason: String = error.to_string().chars().take(512).collect();
                report.failure = Some(json!({
                    "lane":index, "stage":"batch", "first":batch.first,
                    "count":batch.count, "error":reason,
                }));
                stop.store(true, Ordering::Relaxed);
                break;
            }
        }
    }
    report
}

fn report(
    options: &Options,
    clients: usize,
    elapsed: Duration,
    lanes: Vec<LaneReport>,
) -> Result<Value> {
    let mut total_calls = 0usize;
    let mut groups = [0u64; 4];
    let mut samples = Vec::with_capacity(options.count.div_ceil(BATCH_ITEMS as u64) as usize);
    let mut failures = Vec::new();
    for lane in lanes {
        total_calls = total_calls
            .checked_add(lane.attempted_calls)
            .ok_or("RPC count overflow")?;
        for (count, lane_count) in groups.iter_mut().zip(lane.groups) {
            *count = count
                .checked_add(lane_count)
                .ok_or("group count overflow")?;
        }
        samples.extend(lane.samples);
        failures.extend(lane.failure);
    }
    let completed = groups
        .iter()
        .try_fold(0u64, |sum, &count| sum.checked_add(count))
        .ok_or("item count overflow")?;
    let total_bytes = completed
        .checked_mul(BLOB_BYTES as u64)
        .ok_or("byte count overflow")?;
    let failed_calls = total_calls
        .checked_sub(samples.len())
        .ok_or("invalid RPC counts")?;
    if completed > options.count || total_calls as u64 > options.count.div_ceil(BATCH_ITEMS as u64)
    {
        return Err("reported results exceed the fixed workload".into());
    }
    let passed = failures.is_empty() && failed_calls == 0 && completed == options.count;
    samples.sort_unstable();
    let percentile = |rank| (!samples.is_empty()).then(|| percentile_ms(&samples, rank));
    let seconds = elapsed.as_secs_f64();
    let rate = |value: u64| (seconds > 0.0).then_some(value as f64 / seconds);
    Ok(json!({
        "workload": "guest-load-scale-v1",
        "mode": if options.mode == Mode::Seed { "seed" } else { "verify" },
        "port": options.port,
        "first": options.first,
        "requestedCount": options.count,
        "count": completed,
        "clients": clients,
        "blobBytes": BLOB_BYTES,
        "totalBytes": total_bytes,
        "batchItems": BATCH_ITEMS,
        "rpcCalls": total_calls,
        "successfulRpcCalls": samples.len(),
        "failedRpcCalls": failed_calls,
        "elapsedMs": seconds * 1000.0,
        "itemsPerSecond": rate(completed),
        "bytesPerSecond": rate(total_bytes),
        "rpcMs": {
            "samples": samples.len(),
            "p50": percentile(50),
            "p95": percentile(95),
            "p99": percentile(99),
        },
        // Initial placement is the little-endian digest prefix modulo group
        // count. All supported counts divide 256, so the first byte suffices.
        "completedItemsByInitialGroup": {
            "1": [completed],
            "2": [groups[0] + groups[2], groups[1] + groups[3]],
            "4": groups,
        },
        "failures": failures,
        "passed": passed,
    }))
}

async fn measure(options: Options, clients: usize) -> Result<Value> {
    let clock = Instant::now();
    let deadline = Deadline::now() + PHASE_TIMEOUT;
    let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{}", options.port))?
        .connect_timeout(CONNECT_TIMEOUT);
    let options = Arc::new(options);
    let stop = Arc::new(AtomicBool::new(false));
    let mut tasks = JoinSet::new();
    for index in 0..clients {
        tasks.spawn(lane(
            index,
            clients,
            Arc::clone(&options),
            endpoint.clone(),
            deadline,
            Arc::clone(&stop),
        ));
    }
    let mut lanes = Vec::with_capacity(clients);
    while let Some(result) = tasks.join_next().await {
        lanes.push(result?);
    }
    report(&options, clients, clock.elapsed(), lanes)
}

pub(super) async fn run(args: &[&str]) -> Result<()> {
    let (options, clients) = options(args)?;
    let result = measure(options, clients).await?;
    writeln!(io::stdout().lock(), "{result}")?;
    if result["passed"] == true {
        Ok(())
    } else {
        Err("concurrent guest workload did not verify every requested blob".into())
    }
}

struct Headroom {
    options: Options,
    local: bool,
    lanes: usize,
    workers: usize,
}

impl Headroom {
    fn parse(args: &[&str]) -> Result<Self> {
        let (local, port, first, count, lanes, workers) = match args {
            ["local", first, count, lanes, workers] => (true, "1", first, count, lanes, workers),
            ["verify", port, first, count, lanes, workers] => {
                (false, *port, first, count, lanes, workers)
            }
            _ => return Err(HEADROOM_USAGE.into()),
        };
        let options = Options::parse(&["verify", port, first, count])?;
        let lanes = lanes.parse()?;
        let workers = workers.parse()?;
        if !(1..=MAX_HEADROOM_LANES).contains(&lanes)
            || !(1..=MAX_CPU_WORKERS.min(lanes)).contains(&workers)
        {
            return Err(HEADROOM_USAGE.into());
        }
        Ok(Self {
            options,
            local,
            lanes,
            workers,
        })
    }
}

const CPU: usize = 0;
const RPC: usize = 1;

struct Activity {
    last: Instant,
    active: [u32; 2],
    peak: [u32; 2],
    busy: [Duration; 2],
    overlap: Duration,
}

impl Activity {
    fn new(now: Instant) -> Self {
        Self {
            last: now,
            active: [0; 2],
            peak: [0; 2],
            busy: [Duration::ZERO; 2],
            overlap: Duration::ZERO,
        }
    }

    fn advance(&mut self, now: Instant) {
        let duration = now - self.last;
        self.last = now;
        for (busy, active) in self.busy.iter_mut().zip(self.active) {
            if active != 0 {
                *busy += duration;
            }
        }
        if self.active[CPU] != 0 && self.active[RPC] != 0 {
            self.overlap += duration;
        }
    }

    fn enter(&mut self, kind: usize, now: Instant) {
        self.advance(now);
        self.active[kind] += 1;
        self.peak[kind] = self.peak[kind].max(self.active[kind]);
    }

    fn leave(&mut self, kind: usize, now: Instant) {
        self.advance(now);
        self.active[kind] -= 1;
    }
}

struct Active<'a> {
    activity: &'a Mutex<Activity>,
    kind: usize,
}

impl<'a> Active<'a> {
    fn enter(activity: &'a Mutex<Activity>, kind: usize) -> Self {
        activity.lock().unwrap().enter(kind, Instant::now());
        Self { activity, kind }
    }
}

impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.activity
            .lock()
            .unwrap()
            .leave(self.kind, Instant::now());
    }
}

struct Calibration {
    trial: Headroom,
    activity: Mutex<Activity>,
    cpu_slots: Arc<Semaphore>,
    endpoint: Option<Endpoint>,
    deadline: Deadline,
    stop: AtomicBool,
}

impl Calibration {
    async fn cpu<T: Send + 'static>(
        self: &Arc<Self>,
        job: impl FnOnce() -> T + Send + 'static,
        admission_wait: &mut Duration,
    ) -> Result<T> {
        let start = Instant::now();
        let permit = timeout_at(self.deadline, self.cpu_slots.clone().acquire_owned()).await;
        *admission_wait += start.elapsed();
        let permit = permit??;
        if Deadline::now() >= self.deadline {
            return Err("headroom phase deadline exceeded".into());
        }
        let state = self.clone();
        let result = spawn_blocking(move || {
            // A cancelled caller cannot free a slot while its CPU work runs.
            let _permit = permit;
            let _active = Active::enter(&state.activity, CPU);
            job()
        })
        .await?;
        // Let a bounded batch finish and release its worker slot before
        // rejecting a result that arrived outside the measured phase.
        if Deadline::now() >= self.deadline {
            return Err("headroom phase deadline exceeded".into());
        }
        Ok(result)
    }
}

#[derive(Default)]
struct HeadroomLane {
    completed: u64,
    generation: Duration,
    hash: Duration,
    validation: Duration,
    fixture_copy: Duration,
    cpu_wait: Duration,
    rpc_wait: Duration,
    attempted: usize,
    accepted: Vec<Duration>,
    failure: Option<Value>,
}

fn prepare(batch: Batch) -> (Vec<Blob>, Duration, Duration) {
    let start = Instant::now();
    let payloads: Vec<_> = (0..batch.count)
        .map(|offset| Blob::generate(batch.first + offset))
        .collect();
    let generation = start.elapsed();
    let start = Instant::now();
    let blobs = payloads
        .into_iter()
        .enumerate()
        .map(|(offset, data)| Blob::from_data(batch.first + offset as u64, data))
        .collect();
    (blobs, generation, start.elapsed())
}

fn copied_reply(blobs: &[Blob]) -> BatchReadBlobsResponse {
    BatchReadBlobsResponse {
        responses: blobs
            .iter()
            .map(|blob| batch_read_blobs_response::Response {
                digest: Some(blob.digest.clone()),
                data: blob.data.clone().into(),
                ..Default::default()
            })
            .collect(),
    }
}

async fn calibrate_batch(
    state: &Arc<Calibration>,
    batch: Batch,
    client: Option<&mut Client>,
    lane: &mut HeadroomLane,
) -> Result<()> {
    let (blobs, generation, hash) = state
        .cpu(move || prepare(batch), &mut lane.cpu_wait)
        .await?;
    lane.generation += generation;
    lane.hash += hash;
    let (reply, rpc_sample) = if let Some(client) = client {
        let limit = state.deadline.min(Deadline::now() + RPC_TIMEOUT);
        let mut request = Request::new(BatchReadBlobsRequest {
            digest_function: SHA256,
            digests: blobs.iter().map(|blob| blob.digest.clone()).collect(),
            ..Default::default()
        });
        request.set_timeout(limit.saturating_duration_since(Deadline::now()));
        let active = Active::enter(&state.activity, RPC);
        let start = Instant::now();
        lane.attempted += 1;
        let reply = timeout_at(limit, client.batch_read_blobs(request)).await;
        let elapsed = start.elapsed();
        drop(active);
        lane.rpc_wait += elapsed;
        (Some(reply??.into_inner()), Some(elapsed))
    } else {
        (None, None)
    };
    let (verified, fixture_copy, validation) = state
        .cpu(
            move || {
                let start = Instant::now();
                let (reply, fixture_copy) = match reply {
                    Some(response) => (response, Duration::ZERO),
                    None => (copied_reply(&blobs), start.elapsed()),
                };
                let start = Instant::now();
                let verified = check_read(&blobs, reply, None, None)
                    .map(|_| ())
                    .map_err(|error| error.to_string());
                (verified, fixture_copy, start.elapsed())
            },
            &mut lane.cpu_wait,
        )
        .await?;
    lane.fixture_copy += fixture_copy;
    lane.validation += validation;
    verified?;
    lane.completed += batch.count;
    lane.accepted.extend(rpc_sample);
    Ok(())
}

async fn calibration_lane(state: Arc<Calibration>, index: usize) -> HeadroomLane {
    let mut lane = HeadroomLane::default();
    let mut client = match &state.endpoint {
        Some(endpoint) => match timeout(CONNECT_TIMEOUT, endpoint.connect()).await {
            Ok(Ok(channel)) => Some(
                Client::new(channel)
                    .max_decoding_message_size(4 << 20)
                    .max_encoding_message_size(4 << 20),
            ),
            result => {
                let reason = match result {
                    Ok(Err(error)) => error.to_string(),
                    _ => "connection deadline exceeded".to_owned(),
                };
                lane.failure = Some(json!({"lane":index, "stage":"connect", "error":reason}));
                state.stop.store(true, Ordering::Relaxed);
                return lane;
            }
        },
        None => None,
    };
    for batch in batches(&state.trial.options, state.trial.lanes, index) {
        if state.stop.load(Ordering::Relaxed) {
            break;
        }
        if let Err(error) = calibrate_batch(&state, batch, client.as_mut(), &mut lane).await {
            let reason: String = error.to_string().chars().take(512).collect();
            lane.failure = Some(json!({
                "lane":index, "stage":"batch", "first":batch.first, "count":batch.count,
                "error":reason,
            }));
            state.stop.store(true, Ordering::Relaxed);
            break;
        }
    }
    lane
}

async fn calibrate(trial: Headroom) -> Result<Value> {
    let start = Instant::now();
    let endpoint = if trial.local {
        None
    } else {
        Some(
            Endpoint::from_shared(format!("http://127.0.0.1:{}", trial.options.port))?
                .connect_timeout(CONNECT_TIMEOUT),
        )
    };
    let state = Arc::new(Calibration {
        cpu_slots: Arc::new(Semaphore::new(trial.workers)),
        activity: Mutex::new(Activity::new(start)),
        deadline: Deadline::now() + PHASE_TIMEOUT,
        endpoint,
        trial,
        stop: AtomicBool::new(false),
    });
    let mut tasks = JoinSet::new();
    for index in 0..state.trial.lanes {
        tasks.spawn(calibration_lane(state.clone(), index));
    }
    let mut lanes = Vec::with_capacity(state.trial.lanes);
    while let Some(result) = tasks.join_next().await {
        lanes.push(result?);
    }
    let wall = start.elapsed();
    Ok(headroom_report(&state, lanes, wall))
}

fn headroom_report(state: &Calibration, lanes: Vec<HeadroomLane>, wall: Duration) -> Value {
    let trial = &state.trial;
    let activity = state.activity.lock().unwrap();
    let millis = |d: Duration| d.as_secs_f64() * 1000.0;
    let sum = |f: fn(&HeadroomLane) -> Duration| millis(lanes.iter().map(f).sum());
    let attempted: usize = lanes.iter().map(|lane| lane.attempted).sum();
    let count: u64 = lanes.iter().map(|lane| lane.completed).sum();
    let bytes = count * BLOB_BYTES as u64;
    let times = json!({
        "generationWorkerSum": sum(|lane| lane.generation),
        "hashWorkerSum": sum(|lane| lane.hash),
        "validationWorkerSum": sum(|lane| lane.validation),
        "fixtureCopyWorkerSum": sum(|lane| lane.fixture_copy),
        "cpuAdmissionWaitLaneSum": sum(|lane| lane.cpu_wait),
        "rpcAwaitLaneSum": sum(|lane| lane.rpc_wait),
        "cpuBusyWall": millis(activity.busy[CPU]),
        "rpcBusyWall": millis(activity.busy[RPC]),
        "cpuRpcOverlapWall": millis(activity.overlap),
    });
    let mut samples = Vec::new();
    let mut failures = Vec::new();
    for lane in lanes {
        samples.extend(lane.accepted);
        failures.extend(lane.failure);
    }
    samples.sort_unstable();
    let failed = attempted - samples.len();
    let percentile = |rank| (!samples.is_empty()).then(|| percentile_ms(&samples, rank));
    let passed = failures.is_empty() && failed == 0 && count == trial.options.count;
    json!({
        "workload": "guest-load-headroom-v1",
        "mode": if trial.local { "local" } else { "verify" },
        "port": (!trial.local).then_some(trial.options.port),
        "first": trial.options.first,
        "requestedCount": trial.options.count,
        "count": count,
        "lanes": trial.lanes,
        "cpuWorkers": trial.workers,
        "peakCpuWorkers": activity.peak[CPU],
        "peakRpcs": activity.peak[RPC],
        "blobBytes": BLOB_BYTES,
        "batchItems": BATCH_ITEMS,
        "totalBytes": bytes,
        "elapsedMs": millis(wall),
        "bytesPerSecond": (!wall.is_zero()).then_some(bytes as f64 / wall.as_secs_f64()),
        "timeMs": times,
        "rpcCalls": attempted,
        "successfulRpcCalls": samples.len(),
        "failedRpcCalls": failed,
        "rpcMs": {
            "samples": samples.len(),
            "p50": percentile(50),
            "p95": percentile(95),
            "p99": percentile(99),
        },
        "failures": failures,
        "passed": passed,
    })
}

pub(super) async fn run_headroom(args: &[&str], extra: bool) -> Result<()> {
    if extra {
        return Err(HEADROOM_USAGE.into());
    }
    if args == ["--help"] {
        writeln!(io::stdout().lock(), "{HEADROOM_USAGE}")?;
        return Ok(());
    }
    let result = calibrate(Headroom::parse(args)?).await?;
    writeln!(io::stdout().lock(), "{result}")?;
    if result["passed"] == true {
        Ok(())
    } else {
        Err("guest headroom run did not verify every requested blob".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{
        BatchReadBlobsRequest, BatchReadBlobsResponse, BatchUpdateBlobsRequest,
        BatchUpdateBlobsResponse, batch_read_blobs_response, batch_update_blobs_response,
        content_addressable_storage_server::{
            ContentAddressableStorage, ContentAddressableStorageServer,
        },
    };
    use std::{collections::BTreeMap, net::Ipv4Addr, sync::Mutex};
    use tokio::{net::TcpListener, sync::Barrier};
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::{Request, Response, Status, transport::Server};

    #[test]
    fn lanes_cover_same_batches_once_at_any_client_count() {
        let (options, _) = options(&["seed", "123", "18446744073709551583", "33", "4"]).unwrap();
        let count = options.count;
        let expected: Vec<_> = (0..count).map(|offset| options.first + offset).collect();
        for clients in 1..=4 {
            let mut actual = Vec::new();
            for index in 0..clients {
                for batch in batches(&options, clients, index) {
                    assert!(batch.count <= BATCH_ITEMS as u64);
                    actual.extend((0..batch.count).map(|offset| batch.first + offset));
                }
            }
            actual.sort_unstable();
            assert_eq!(actual, expected);
        }
        for invalid in ["0", "5", "many"] {
            assert!(super::options(&["seed", "123", "0", "1", invalid]).is_err());
        }
    }

    #[derive(Clone)]
    struct Owner {
        start_writes: Arc<Barrier>,
        start_reads: Option<Arc<Barrier>>,
        objects: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
        corrupt_read: Arc<AtomicBool>,
    }

    #[tonic::async_trait]
    impl ContentAddressableStorage for Owner {
        async fn batch_update_blobs(
            &self,
            request: Request<BatchUpdateBlobsRequest>,
        ) -> std::result::Result<Response<BatchUpdateBlobsResponse>, Status> {
            // A sequential or channel-limited driver could not reach this gate.
            self.start_writes.wait().await;
            let mut objects = self.objects.lock().unwrap();
            let responses = request
                .into_inner()
                .requests
                .into_iter()
                .map(|item| {
                    let digest = item.digest.unwrap();
                    assert_eq!(digest.size_bytes, item.data.len() as i64);
                    assert!(objects.insert(digest.hash.clone(), item.data).is_none());
                    batch_update_blobs_response::Response {
                        digest: Some(digest),
                        ..Default::default()
                    }
                })
                .collect();
            Ok(Response::new(BatchUpdateBlobsResponse { responses }))
        }

        async fn batch_read_blobs(
            &self,
            request: Request<BatchReadBlobsRequest>,
        ) -> std::result::Result<Response<BatchReadBlobsResponse>, Status> {
            if let Some(barrier) = &self.start_reads {
                barrier.wait().await;
            }
            let objects = self.objects.lock().unwrap();
            let responses = request
                .into_inner()
                .digests
                .into_iter()
                .map(|digest| {
                    let mut data = objects.get(&digest.hash).unwrap().clone();
                    if self.corrupt_read.load(Ordering::Relaxed) {
                        data[0] ^= 1;
                    }
                    batch_read_blobs_response::Response {
                        digest: Some(digest),
                        data: data.into(),
                        ..Default::default()
                    }
                })
                .collect();
            Ok(Response::new(BatchReadBlobsResponse { responses }))
        }
    }

    #[tokio::test]
    async fn four_lanes_write_once_and_verify_exact_bytes_without_retries() {
        timeout(Duration::from_secs(15), async {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let owner = Owner {
                start_writes: Arc::new(Barrier::new(4)),
                start_reads: None,
                objects: Arc::new(Mutex::new(BTreeMap::new())),
                corrupt_read: Arc::new(AtomicBool::new(false)),
            };
            let server = tokio::spawn(
                Server::builder()
                    .add_service(ContentAddressableStorageServer::new(owner.clone()))
                    .serve_with_incoming(TcpListenerStream::new(listener)),
            );
            let port = port.to_string();
            let run = |mode, count, clients| {
                let (options, clients) = options(&[mode, &port, "11", count, clients]).unwrap();
                measure(options, clients)
            };

            let seeded = run("seed", "49", "4").await.unwrap();
            assert_eq!(seeded["passed"], true);
            assert_eq!(seeded["count"], 49);
            assert_eq!(seeded["successfulRpcCalls"], 4);
            assert_eq!(owner.objects.lock().unwrap().len(), 49);

            let verified = run("verify", "49", "4").await.unwrap();
            assert_eq!(verified["passed"], true);
            assert_eq!(verified["count"], 49);
            assert_eq!(verified["totalBytes"], 49 * BLOB_BYTES);
            assert_eq!(
                verified["completedItemsByInitialGroup"],
                seeded["completedItemsByInitialGroup"]
            );
            let mut groups = [0; 4];
            for index in 11..60 {
                let key = Blob::at(index).digest.hash;
                let prefix = u16::from_str_radix(&key[..2], 16).unwrap()
                    | (u16::from_str_radix(&key[2..4], 16).unwrap() << 8);
                groups[usize::from(prefix) % groups.len()] += 1;
            }
            assert_eq!(verified["completedItemsByInitialGroup"]["4"], json!(groups));
            assert_eq!(
                verified["completedItemsByInitialGroup"]["2"],
                json!([groups[0] + groups[2], groups[1] + groups[3]])
            );
            assert_eq!(verified["completedItemsByInitialGroup"]["1"], json!([49]));
            assert!(verified["rpcMs"]["p99"].as_f64().is_some());

            owner.corrupt_read.store(true, Ordering::Relaxed);
            let corrupted = run("verify", "1", "1").await.unwrap();
            assert_eq!(corrupted["passed"], false);
            assert_eq!(corrupted["count"], 0);
            assert_eq!(corrupted["rpcCalls"], 1);
            assert_eq!(corrupted["failedRpcCalls"], 1);
            assert_eq!(corrupted["failures"][0]["first"], 11);
            assert!(corrupted["rpcMs"]["p99"].is_null());
            server.abort();
        })
        .await
        .expect("loopback test deadline");
    }

    #[test]
    fn calibration_activity_counts_unions_and_intersections() {
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let mut activity = Activity::new(start);
        activity.enter(CPU, at(1));
        activity.enter(RPC, at(2));
        activity.enter(CPU, at(3));
        activity.leave(CPU, at(4));
        activity.enter(RPC, at(5));
        activity.leave(CPU, at(6));
        activity.leave(RPC, at(7));
        activity.leave(RPC, at(8));
        assert_eq!(activity.peak, [2, 2]);
        assert_eq!(
            activity.busy,
            [Duration::from_secs(5), Duration::from_secs(6)]
        );
        assert_eq!(activity.overlap, Duration::from_secs(4));
    }

    #[tokio::test]
    async fn headroom_rejects_cpu_work_finishing_after_phase_deadline() {
        let start = Instant::now();
        let deadline = Deadline::now() + Duration::from_millis(500);
        let state = Arc::new(Calibration {
            trial: Headroom::parse(&["local", "0", "1", "1", "1"]).unwrap(),
            activity: Mutex::new(Activity::new(start)),
            cpu_slots: Arc::new(Semaphore::new(1)),
            endpoint: None,
            deadline,
            stop: AtomicBool::new(false),
        });
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, finish) = std::sync::mpsc::sync_channel(1);
        let worker = {
            let state = state.clone();
            tokio::spawn(async move {
                let mut wait = Duration::ZERO;
                state
                    .cpu(
                        move || {
                            entered.send(()).unwrap();
                            finish.recv_timeout(Duration::from_secs(3)).unwrap();
                            true
                        },
                        &mut wait,
                    )
                    .await
                    .map_err(|error| error.to_string())
            })
        };
        timeout_at(deadline, started).await.unwrap().unwrap();
        tokio::time::sleep_until(deadline).await;
        release.try_send(()).unwrap();
        assert_eq!(
            timeout(Duration::from_secs(3), worker)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err(),
            "headroom phase deadline exceeded"
        );
        assert_eq!(state.cpu_slots.available_permits(), 1);
    }

    #[tokio::test]
    async fn local_headroom_checks_the_full_range_without_any_rpc() {
        let scenario = Headroom::parse(&["local", "18446744073709551583", "33", "8", "2"]).unwrap();
        assert_eq!(
            batches(&scenario.options, scenario.lanes, 2)
                .next()
                .unwrap()
                .count,
            1
        );
        let report = calibrate(scenario).await.unwrap();
        assert_eq!(report["workload"], "guest-load-headroom-v1");
        assert_eq!(report["passed"], true);
        assert_eq!(report["count"], 33);
        assert_eq!(report["totalBytes"], 33 * BLOB_BYTES);
        assert_eq!(report["port"], Value::Null);
        assert_eq!(report["rpcCalls"], 0);
        assert_eq!(report["rpcMs"]["p99"], Value::Null);
        assert_eq!(report["timeMs"]["rpcBusyWall"], 0.0);
        assert_eq!(report["timeMs"]["cpuRpcOverlapWall"], 0.0);
        assert!((1..=2).contains(&report["peakCpuWorkers"].as_u64().unwrap()));
        for field in [
            "generationWorkerSum",
            "hashWorkerSum",
            "validationWorkerSum",
            "fixtureCopyWorkerSum",
        ] {
            assert!(report["timeMs"][field].as_f64().unwrap() > 0.0);
        }
        for args in [
            ["local", "0", "33", "9", "1"],
            ["local", "0", "33", "4", "5"],
            ["local", "0", "33", "1", "2"],
            ["local", "0", "33", "4", "0"],
        ] {
            assert!(Headroom::parse(&args).is_err(), "{args:?}");
        }
    }

    #[tokio::test]
    async fn calibration_keeps_rpc_lanes_independent_of_the_cpu_cap_and_checks_bytes() {
        timeout(Duration::from_secs(15), async {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let port = listener.local_addr().unwrap().port().to_string();
            let objects = (11..60)
                .map(|index| {
                    let blob = Blob::at(index);
                    (blob.digest.hash, blob.data)
                })
                .collect();
            let owner = Owner {
                start_writes: Arc::new(Barrier::new(1)),
                start_reads: Some(Arc::new(Barrier::new(4))),
                objects: Arc::new(Mutex::new(objects)),
                corrupt_read: Arc::new(AtomicBool::new(false)),
            };
            let server = tokio::spawn(
                Server::builder()
                    .add_service(ContentAddressableStorageServer::new(owner.clone()))
                    .serve_with_incoming(TcpListenerStream::new(listener)),
            );
            let run =
                || calibrate(Headroom::parse(&["verify", &port, "11", "49", "4", "1"]).unwrap());
            let report = run().await.unwrap();
            assert_eq!(report["passed"], true);
            assert_eq!(report["count"], 49);
            assert_eq!(report["rpcCalls"], 4);
            assert_eq!(report["successfulRpcCalls"], 4);
            assert_eq!(report["peakCpuWorkers"], 1);
            assert_eq!(report["peakRpcs"], 4);
            assert_eq!(report["timeMs"]["fixtureCopyWorkerSum"], 0.0);

            owner.corrupt_read.store(true, Ordering::Relaxed);
            let rejected = run().await.unwrap();
            assert_eq!(rejected["passed"], false);
            assert_eq!(rejected["count"], 0);
            assert_eq!(rejected["rpcCalls"], 4);
            assert_eq!(rejected["failedRpcCalls"], 4);
            server.abort();
        })
        .await
        .expect("loopback calibration deadline");
    }
}

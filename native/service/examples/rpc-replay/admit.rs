use crate::{
    CLIENT, Result, USAGE,
    rpc::{self, Blob, Cas},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, fs::File, io::Read, ops::Range, sync::Arc, time::Instant};

const SEED: u32 = 42;
const BYTES: usize = 60 << 10;
const SERIAL_BLOBS: usize = 2320;
const LANE_BLOBS: usize = 576;
const TRACE: &str = "a252dbcafadcecf3482c55d833f74cf97ce5ca0e4aa0d4f94f1b2a41e7b2ee25";
const LANE_TRACE: &str = "5d3c2ddc7b491b45cc08232152215440a97a97cd1c420628db0deedf6ef99539";

#[derive(Clone, Copy)]
enum Mode {
    Serial(&'static [usize]),
    Lanes(usize),
}

impl Mode {
    fn parse(sequence: &str) -> Result<Self> {
        Ok(match sequence {
            "1,16" => Self::Serial(&[1, 16]),
            "16,1" => Self::Serial(&[16, 1]),
            "0" => Self::Serial(&[0]),
            "lanes=0" => Self::Lanes(0),
            "lanes=1" => Self::Lanes(1),
            "lanes=4" => Self::Lanes(4),
            "lanes=8" => Self::Lanes(8),
            _ => return Err(USAGE.into()),
        })
    }

    fn size(self) -> (usize, &'static str) {
        match self {
            Self::Serial(_) => (SERIAL_BLOBS, TRACE),
            Self::Lanes(_) => (LANE_BLOBS, LANE_TRACE),
        }
    }
}

#[derive(Clone, Copy)]
struct Cell {
    first: usize,
    len: usize,
    width: usize,
    warm: usize,
    count: usize,
    lanes: usize,
    put: bool,
    concurrent: bool,
}

impl Cell {
    fn serial(width: usize, put: bool) -> Self {
        let (first, len, warm, count) = match (put, width) {
            (false, _) => (0, 64, 32, 512),
            (true, 1) => (0, 144, 16, 128),
            (true, _) => (144, 16 * 136, 8, 128),
        };
        Self {
            first,
            len,
            width,
            warm,
            count,
            lanes: 1,
            put,
            concurrent: false,
        }
    }

    fn concurrent(lanes: usize) -> Self {
        Self {
            first: 0,
            len: LANE_BLOBS,
            width: 1,
            warm: 64,
            count: 512,
            lanes,
            put: true,
            concurrent: true,
        }
    }

    fn batch(self, index: usize) -> Range<usize> {
        let first = self.first + index * self.width % self.len;
        first..first + self.width
    }

    fn attempt(self, phase: &'static str, lane: usize, offset: usize, index: usize) -> Attempt {
        Attempt {
            phase,
            lane,
            index,
            request: offset + index,
            blobs: self.batch(offset + index),
            put: self.put,
        }
    }
}

struct Attempt {
    phase: &'static str,
    // Both indices and the half-open blob range are zero-based. The phase
    // index ignores warmup. The request index includes it for the cell.
    lane: usize,
    index: usize,
    request: usize,
    blobs: Range<usize>,
    put: bool,
}

impl Attempt {
    async fn run(self, cas: &mut Cas, blobs: &[Blob]) -> Result<f64> {
        rpc::call(cas, &blobs[self.blobs.clone()], self.put, false)
            .await
            .map_err(|error| {
                let operation = if self.put { "BatchUpdateBlobs" } else { "BatchReadBlobs" };
                let cause = if let Some(status) = error.downcast_ref::<tonic::Status>() {
                    format!("rpc status={} ({:?}): {}", status.code() as i32, status.code(), status.message())
                } else {
                    error.to_string()
                };
                format!(
                    "admit phase={} lane={} phase_index={} request_index={} operation={operation} blobs={}..{}: {cause}",
                    self.phase, self.lane, self.index, self.request, self.blobs.start, self.blobs.end,
                ).into()
            })
    }
}

#[derive(Clone, Copy)]
struct Cpu {
    start: u64,
    user: u64,
    system: u64,
}

fn parse_stat(stat: &str) -> Result<Cpu> {
    // The executable name can contain spaces and right parentheses.
    let mut fields = stat
        .rsplit_once(')')
        .ok_or("invalid proc stat")?
        .1
        .split_whitespace();
    let state = fields.next().ok_or("missing process state")?;
    if matches!(state, "Z" | "X" | "x") {
        return Err("cannot measure an exited process".into());
    }
    let user = fields.nth(10).ok_or("missing process utime")?.parse()?;
    let system = fields.next().ok_or("missing process stime")?.parse()?;
    let start = fields.nth(6).ok_or("missing process starttime")?.parse()?;
    Ok(Cpu {
        start,
        user,
        system,
    })
}

fn proc_text(pid: u32, file: &str) -> Result<String> {
    const MAX: u64 = 64 << 10;
    let mut text = String::new();
    File::open(format!("/proc/{pid}/{file}"))?
        .take(MAX + 1)
        .read_to_string(&mut text)?;
    if text.len() as u64 > MAX {
        return Err("procfs record exceeded size limit".into());
    }
    Ok(text)
}

fn cpu(pid: u32) -> Result<Cpu> {
    parse_stat(&proc_text(pid, "stat")?)
}

impl Cpu {
    fn since(self, previous: Self) -> Result<[u64; 2]> {
        if self.start != previous.start {
            return Err("process identity changed during measurement".into());
        }
        Ok([
            self.user
                .checked_sub(previous.user)
                .ok_or("user CPU counter regressed")?,
            self.system
                .checked_sub(previous.system)
                .ok_or("system CPU counter regressed")?,
        ])
    }
}

fn memory(pid: u32) -> Result<[u64; 2]> {
    let text = proc_text(pid, "status")?;
    let kib = |field| -> Result<u64> {
        let line = text
            .lines()
            .find_map(|line| line.strip_prefix(field))
            .ok_or("missing process RSS field")?;
        let mut words = line.split_whitespace();
        let value = words.next().ok_or("empty RSS field")?.parse()?;
        if words.next() != Some("kB") || words.next().is_some() {
            return Err("invalid process RSS units".into());
        }
        Ok(value)
    };
    Ok([kib("VmRSS:")?, kib("VmHWM:")?])
}

async fn phase(
    cas: &Cas,
    blobs: &Arc<[Blob]>,
    cell: Cell,
    phase: &'static str,
    offset: usize,
    count: usize,
) -> Result<Vec<f64>> {
    if !cell.concurrent {
        let mut client = cas.clone();
        let mut samples = Vec::with_capacity(count);
        for i in 0..count {
            samples.push(
                cell.attempt(phase, 0, offset, i)
                    .run(&mut client, blobs)
                    .await?,
            );
        }
        return Ok(samples);
    }

    // Clones multiplex one channel. The original index determines lane assignment
    // and per-request sample order, regardless of reply order.
    let mut tasks = tokio::task::JoinSet::new();
    for lane in 0..cell.lanes {
        let mut client = cas.clone();
        let blobs = Arc::clone(blobs);
        tasks.spawn(async move {
            let mut samples = Vec::with_capacity(count.div_ceil(cell.lanes));
            for i in (lane..count).step_by(cell.lanes) {
                let ms = cell
                    .attempt(phase, lane, offset, i)
                    .run(&mut client, &blobs)
                    .await?;
                samples.push((i, ms));
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(samples)
        });
    }
    let mut samples = vec![0.0; count];
    while let Some(rows) = tasks.join_next().await {
        for (i, ms) in rows?? {
            samples[i] = ms;
        }
    }
    Ok(samples)
}

fn rounded(value: f64, digits: i32) -> f64 {
    let scale = 10f64.powi(digits);
    (value * scale).round() / scale
}

async fn measure(
    cas: &Cas,
    blobs: &Arc<[Blob]>,
    cell: Cell,
    pid: u32,
    initial: Cpu,
    tick_ms: f64,
) -> Result<Value> {
    phase(cas, blobs, cell, "warmup", 0, cell.warm).await?;
    let before = cpu(pid)?;
    before.since(initial)?;
    let [rss_before, _] = memory(pid)?;
    let client_pid = std::process::id();
    // Like process.cpuUsage(), include all client threads and exclude children.
    // Procfs exposes those counters at CLK_TCK granularity.
    let client_before = cpu(client_pid)?;
    let start = Instant::now();
    let mut samples = phase(cas, blobs, cell, "measured", cell.warm, cell.count).await?;
    let elapsed_ms = rpc::milliseconds(start.elapsed());
    let [client_user, client_system] = cpu(client_pid)?.since(client_before)?;
    let [user, system] = cpu(pid)?.since(before)?;
    let [rss_after, peak] = memory(pid)?;
    cpu(pid)?.since(before)?;

    let input_order = cell.concurrent.then(|| samples.clone());
    samples.sort_unstable_by(f64::total_cmp);
    let n = cell.count;
    let mut report = json!({
            "op": if cell.put { "put" } else { "hot" }, "width": cell.width, "warm": cell.warm,
            "n": n, "errors": 0, "elapsedMs": elapsed_ms, "rps": n as f64 * 1000.0 / elapsed_ms,
            "blobsPerSec": (n * cell.width) as f64 * 1000.0 / elapsed_ms,
            "p50Ms": rounded(rpc::percentile(&samples, 50), 4),
            "p95Ms": rounded(rpc::percentile(&samples, 95), 4),
            "p99Ms": rounded(rpc::percentile(&samples, 99), 4),
            "userMs": user as f64 * tick_ms, "systemMs": system as f64 * tick_ms,
            "clientCpuMs": (client_user as f64 + client_system as f64) * tick_ms,
            "rssBeforeKiB": rss_before, "rssAfterKiB": rss_after, "lifetimePeakKiB": peak,
    });
    if let Some(input_order) = input_order {
        report["samplesMs"] = json!(
            input_order
                .into_iter()
                .map(|ms| rounded(ms, 6))
                .collect::<Vec<_>>()
        );
        report["serverCpuUsPerPut"] =
            json!((user as f64 + system as f64) * tick_ms * 1000.0 / n as f64);
    }
    Ok(report)
}

fn arguments(port: &str, pid: &str, ticks: &str, sequence: &str) -> Result<(u16, u32, u64, Mode)> {
    let (port, pid, ticks): (u16, u32, u64) = (port.parse()?, pid.parse()?, ticks.parse()?);
    if port == 0
        || pid == 0
        || pid > i32::MAX as u32
        || pid == std::process::id()
        || !(1..=9_007_199_254_740_991).contains(&ticks)
    {
        return Err(USAGE.into());
    }
    Ok((port, pid, ticks, Mode::parse(sequence)?))
}

pub async fn run(port: &str, pid: &str, ticks: &str, sequence: &str) -> Result<Value> {
    let (port, pid, ticks, mode) = arguments(port, pid, ticks, sequence)?;
    let initial = cpu(pid)?;
    let (count, expected_hash) = mode.size();
    let mut state = SEED;
    let blobs: Arc<[Blob]> = (0..count).map(|_| rpc::blob(&mut state, BYTES)).collect();
    let mut keys = HashSet::with_capacity(count);
    let mut trace = Sha256::new();
    for blob in &*blobs {
        if !keys.insert(&blob.digest.hash) {
            return Err("fixture generated a duplicate digest".into());
        }
        trace.update(blob.digest.hash.as_bytes());
    }
    let request_hash = format!("{:x}", trace.finalize());
    if request_hash != expected_hash {
        return Err("admission corpus hash differs from the historical fixture".into());
    }

    let tick_ms = 1000.0 / ticks as f64;
    let mut cas = rpc::connect(port)?;
    let mut cells = Vec::new();
    match mode {
        Mode::Lanes(0) | Mode::Serial([0]) => {
            for (index, first) in (0..blobs.len()).step_by(16).enumerate() {
                Attempt {
                    phase: "reopen",
                    lane: 0,
                    index,
                    request: index,
                    blobs: first..(first + 16).min(blobs.len()),
                    put: false,
                }
                .run(&mut cas, &blobs)
                .await?;
            }
        }
        Mode::Lanes(lanes) => {
            cells
                .push(measure(&cas, &blobs, Cell::concurrent(lanes), pid, initial, tick_ms).await?);
        }
        Mode::Serial(widths) => {
            for &width in widths {
                cells.push(
                    measure(
                        &cas,
                        &blobs,
                        Cell::serial(width, true),
                        pid,
                        initial,
                        tick_ms,
                    )
                    .await?,
                );
            }
            cells.push(measure(&cas, &blobs, Cell::serial(1, false), pid, initial, tick_ms).await?);
        }
    }
    cpu(pid)?.since(initial)?;
    let mut report = json!({
        "seed": SEED, "bytes": BYTES, "blobs": count, "node": CLIENT, "tickMs": tick_ms,
        "requestHash": request_hash, "cells": cells,
    });
    match mode {
        Mode::Serial(order) => report["order"] = json!(order),
        Mode::Lanes(lanes) => report["lanes"] = json!(lanes),
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::build::bazel::remote::execution::v2::{
        BatchUpdateBlobsRequest, BatchUpdateBlobsResponse, batch_update_blobs_response,
        content_addressable_storage_server::{
            ContentAddressableStorage, ContentAddressableStorageServer,
        },
    };
    use std::{net::Ipv4Addr, sync::Mutex, time::Duration};
    use tokio::{net::TcpListener, sync::oneshot, time::timeout};
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::{Request, Response, Status, transport::Server};

    #[test]
    fn admission_partition_matches_both_historical_corpora() {
        for width in [1, 16] {
            let cell = Cell::serial(width, true);
            let seen: Vec<_> = (0..cell.warm + cell.count)
                .flat_map(|i| cell.batch(i))
                .collect();
            let expected = if width == 1 { 0..144 } else { 144..2320 };
            assert!(seen.into_iter().eq(expected));
        }
        let mut state = SEED;
        let mut hash = Sha256::new();
        for i in 1..=SERIAL_BLOBS {
            hash.update(rpc::blob(&mut state, BYTES).digest.hash);
            if i == LANE_BLOBS {
                assert_eq!(format!("{:x}", hash.clone().finalize()), LANE_TRACE);
            }
        }
        assert_eq!(format!("{:x}", hash.finalize()), TRACE);
        for lanes in [1, 4, 8] {
            let cell = Cell::concurrent(lanes);
            let ids: Vec<_> = (0..lanes)
                .flat_map(|lane| (lane..cell.count).step_by(lanes))
                .collect();
            assert_eq!(ids.len(), 512);
            assert_eq!(ids.iter().collect::<HashSet<_>>().len(), 512);
            assert_eq!(cell.batch(cell.warm), 64..65);
            assert_eq!(cell.batch(cell.warm + cell.count - 1), 575..576);
        }
    }

    #[test]
    fn cpu_excludes_children_and_rejects_regression_and_reused_pid() {
        let row = |user, system, children, start| {
            format!(
                "42 (worker ) name) R 0 0 0 0 0 0 0 0 0 0 {user} {system} {children} {children} 0 0 1 0 {start}"
            )
        };
        let before = parse_stat(&row(43, 21, 10, 88)).unwrap();
        let after = parse_stat(&row(45, 25, 400, 88)).unwrap();
        assert_eq!(after.since(before).unwrap(), [2, 4]);
        assert!(
            parse_stat(&row(42, 25, 10, 88))
                .unwrap()
                .since(before)
                .is_err()
        );
        assert!(
            parse_stat(&row(45, 25, 10, 99))
                .unwrap()
                .since(before)
                .is_err()
        );
    }

    #[test]
    fn accepts_only_the_historical_sequences_and_positive_arguments() {
        for sequence in [
            "0", "1,16", "16,1", "lanes=0", "lanes=1", "lanes=4", "lanes=8",
        ] {
            assert!(arguments("65535", "1", "100", sequence).is_ok());
        }
        for sequence in ["", "lanes=2", "lanes=04", "1", "16,16"] {
            assert!(arguments("65535", "1", "100", sequence).is_err());
        }
        for (port, pid, tick) in [
            ("0", "1", "100"),
            ("65536", "1", "100"),
            ("1", "0", "100"),
            ("1", "1", "0"),
        ] {
            assert!(arguments(port, pid, tick, "0").is_err());
        }
    }

    struct RefusingOwner {
        refused: String,
        rpc_failure: bool,
        requests: Arc<Mutex<Vec<String>>>,
    }

    #[tonic::async_trait]
    impl ContentAddressableStorage for RefusingOwner {
        async fn batch_update_blobs(
            &self,
            request: Request<BatchUpdateBlobsRequest>,
        ) -> std::result::Result<Response<BatchUpdateBlobsResponse>, Status> {
            let requests = request.into_inner().requests;
            let [item] = requests.as_slice() else {
                panic!("concurrent admission must send singletons");
            };
            let digest = item.digest.as_ref().unwrap();
            self.requests.lock().unwrap().push(digest.hash.clone());
            let refused = digest.hash == self.refused;
            if refused && self.rpc_failure {
                return Err(Status::resource_exhausted("RPC capacity exhausted"));
            }
            let status = refused.then(|| crate::wire::google::rpc::Status {
                code: tonic::Code::DataLoss as i32,
                message: "fixture item refusal".into(),
                ..Default::default()
            });
            Ok(Response::new(BatchUpdateBlobsResponse {
                responses: vec![batch_update_blobs_response::Response {
                    digest: Some(digest.clone()),
                    status,
                }],
            }))
        }
    }

    async fn refused_eight_lane_trial(rejected: usize, rpc_failure: bool) -> (String, Vec<usize>) {
        const LIMIT: Duration = Duration::from_secs(8);
        let mut state = SEED;
        let blobs: Arc<[Blob]> = (0..LANE_BLOBS).map(|_| rpc::blob(&mut state, 16)).collect();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let owner = RefusingOwner {
            refused: blobs[rejected].digest.hash.clone(),
            rpc_failure,
            requests: Arc::clone(&requests),
        };
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (stop, stopping) = oneshot::channel();
        let server = tokio::spawn(async move {
            Server::builder()
                .add_service(ContentAddressableStorageServer::new(owner))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopping.await;
                })
                .await
        });

        let cas = rpc::connect(port).unwrap();
        let pid = std::process::id();
        let result = timeout(
            LIMIT,
            measure(
                &cas,
                &blobs,
                Cell::concurrent(8),
                pid,
                cpu(pid).unwrap(),
                10.0,
            ),
        )
        .await
        .expect("fixture deadline");
        drop(cas);
        stop.send(()).unwrap();
        timeout(LIMIT, server).await.unwrap().unwrap().unwrap();
        let indices = requests
            .lock()
            .unwrap()
            .iter()
            .map(|hash| {
                blobs
                    .iter()
                    .position(|blob| &blob.digest.hash == hash)
                    .unwrap()
            })
            .collect();
        (
            result
                .expect_err("refused trial reported success")
                .to_string(),
            indices,
        )
    }

    #[tokio::test]
    async fn warmup_rpc_and_item_refusals_abort_before_measurement() {
        for (outer, cause) in [
            (
                true,
                "rpc status=8 (ResourceExhausted): RPC capacity exhausted",
            ),
            (false, "item status=15 at request item 0"),
        ] {
            let (error, indices) = refused_eight_lane_trial(3, outer).await;
            assert!(error.contains("phase=warmup lane=3 phase_index=3 request_index=3 operation=BatchUpdateBlobs blobs=3..4"), "{error}");
            assert!(error.contains(cause), "{error}");
            assert_eq!(indices.iter().filter(|&&id| id == 3).count(), 1);
            assert!(indices.into_iter().all(|id| id < 64));
        }
    }

    #[tokio::test]
    async fn measured_refusal_identifies_lane_and_absolute_request_after_warmup() {
        let (error, indices) = refused_eight_lane_trial(69, true).await;
        assert!(error.contains("phase=measured lane=5 phase_index=5 request_index=69 operation=BatchUpdateBlobs blobs=69..70"), "{error}");
        assert!(error.contains("rpc status=8"), "{error}");
        assert_eq!(indices.iter().filter(|&&id| id == 69).count(), 1);
        let warmup: HashSet<_> = indices.into_iter().filter(|&id| id < 64).collect();
        assert_eq!(warmup.len(), 64);
    }
}

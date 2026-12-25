//! Bounded concurrent replay of the deterministic guest workload.
//!
//! The CLI is `guest-load scale seed|verify PORT FIRST COUNT CLIENTS`.
//! Each lane owns a disjoint sequence of at-most-16-item RPC batches; reports
//! include verified object totals, initial group counts and RPC percentiles.
//! `cargo test --example guest-load` covers lane partitioning, exact loopback
//! writes and reads, and rejection of a corrupted read response.
use super::{
    BATCH_ITEMS, BLOB_BYTES, Blob, CONNECT_TIMEOUT, Client, Deadline, Mode, Options, PHASE_TIMEOUT,
    Result, percentile_ms, run_batch,
};
use serde_json::{Value, json};
use std::{
    io::{self, Write},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{task::JoinSet, time::timeout};
use tonic::transport::Endpoint;

const USAGE: &str = "guest-load scale seed|verify PORT FIRST COUNT CLIENTS (CLIENTS 1..=4)";
const MAX_CLIENTS: usize = 4;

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
}

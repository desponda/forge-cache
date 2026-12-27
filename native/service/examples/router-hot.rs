//! Paired hot CAS reads through two supplied loopback routers.
//! Use matching routers and disposable stores. Warmup and optional metrics
//! scrapes are outside the timed cells. Latency samples cover fully verified
//! replies, with admission refusals reported separately.
#![forbid(unsafe_code)]

#[path = "router-hot/origin.rs"]
mod origin;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)] // Generated upstream bindings.
mod wire {
    tonic::include_proto!("api");
}

use prost::bytes::Bytes;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeMap,
    env,
    error::Error,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::Barrier,
    task::JoinSet,
    time::timeout,
};
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2::{
        BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest,
        batch_update_blobs_request::Request as Put,
        content_addressable_storage_client::ContentAddressableStorageClient,
    },
    google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient},
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
type Cas = ContentAddressableStorageClient<Channel>;
type Stream = ByteStreamClient<Channel>;

const USAGE: &str =
    "router-hot OFF_PORT ON_PORT [PAIRS=1..4 [ON_METRICS_PORT | --owners OFF_METRICS ON_METRICS]]";
const WORKLOAD: &str = "forge-router-hot-v1";
const CALL: Duration = Duration::from_secs(5);
const CELL: Duration = Duration::from_secs(30);
const KEYS: usize = 8;
const OBJECT: usize = 128 << 10;
const RANGE: usize = 4096;
const OFFSETS: [usize; 3] = [31, (64 << 10) - 16, OBJECT - RANGE];
const WIDTH: usize = 4;
const LANES: [usize; 2] = [4, 16];
const CALLS: usize = 128;
const METRICS_BODY: usize = 16 << 10;
const METRICS_RESPONSE: usize = METRICS_BODY + 1024;

struct Blob {
    digest: Digest,
    name: String,
    data: Bytes,
}

fn corpus() -> Arc<[Blob; KEYS]> {
    Arc::new(std::array::from_fn(|index| {
        let mut state = 0x453f_219d_768b_1240 + index as u64;
        let mut data = vec![0; OBJECT];
        for word in data.as_chunks_mut::<8>().0 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            word.copy_from_slice(&state.to_le_bytes());
        }
        let hash = format!("{:x}", Sha256::digest(&data));
        Blob {
            name: format!("blobs/{hash}/{OBJECT}"),
            digest: Digest {
                hash,
                size_bytes: OBJECT as i64,
            },
            data: data.into(),
        }
    }))
}

#[derive(Clone, Copy)]
enum Path {
    Full,
    Partial,
    Batch,
}

impl Path {
    fn label(self) -> &'static str {
        match self {
            Self::Full => "bytestream_full",
            Self::Partial => "bytestream_range",
            Self::Batch => "cas_batch",
        }
    }

    fn bytes(self) -> usize {
        match self {
            Self::Full => OBJECT,
            Self::Partial => RANGE,
            Self::Batch => WIDTH * OBJECT,
        }
    }
}

#[derive(Clone, Copy)]
struct Read {
    first: usize,
    offset: usize,
}

fn schedule(lane: usize) -> [Read; CALLS] {
    std::array::from_fn(|call| Read {
        first: (lane + call * 3) % KEYS,
        offset: OFFSETS[(lane + call) % OFFSETS.len()],
    })
}

fn bounded<T>(input: T) -> Request<T> {
    let mut rpc = Request::new(input);
    rpc.set_timeout(CALL);
    rpc
}

async fn connect(port: u16) -> Result<Channel> {
    Ok(timeout(
        CALL,
        Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?
            .connect_timeout(CALL)
            .connect(),
    )
    .await??)
}

async fn seed(channel: Channel, corpus: &[Blob; KEYS]) -> Result<()> {
    let mut cas = Cas::new(channel);
    let reply = timeout(
        CALL,
        cas.batch_update_blobs(bounded(BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: corpus
                .iter()
                .map(|blob| Put {
                    digest: Some(blob.digest.clone()),
                    data: blob.data.to_vec(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        })),
    )
    .await??
    .into_inner();
    if reply.responses.len() != KEYS
        || reply.responses.iter().zip(corpus).any(|(row, blob)| {
            row.digest.as_ref() != Some(&blob.digest)
                || row.status.as_ref().is_some_and(|status| status.code != 0)
        })
    {
        return Err("router did not acknowledge the exact seed batch".into());
    }
    Ok(())
}

#[derive(Debug)]
enum Rejection {
    Rpc(Code),
    InvalidBytes,
}

impl From<Status> for Rejection {
    fn from(error: Status) -> Self {
        Self::Rpc(error.code())
    }
}

type ReadResult = std::result::Result<(), Rejection>;

async fn stream_read(stream: &mut Stream, blob: &Blob, offset: usize, len: usize) -> ReadResult {
    let request = bounded(ReadRequest {
        resource_name: blob.name.clone(),
        read_offset: offset as i64,
        read_limit: if len == OBJECT { 0 } else { len as i64 },
    });
    let mut reader = stream.read(request).await?.into_inner();
    let mut expected = &blob.data[offset..offset + len];
    while let Some(frame) = reader.message().await? {
        if frame.data.is_empty() {
            return Err(Rejection::InvalidBytes);
        }
        expected = expected
            .strip_prefix(frame.data.as_ref())
            .ok_or(Rejection::InvalidBytes)?;
    }
    if expected.is_empty() {
        Ok(())
    } else {
        Err(Rejection::InvalidBytes)
    }
}

async fn batch_read(cas: &mut Cas, corpus: &[Blob; KEYS], first: usize) -> ReadResult {
    let items: [&Blob; WIDTH] = std::array::from_fn(|index| &corpus[(first + index) % KEYS]);
    let reply = cas
        .batch_read_blobs(bounded(BatchReadBlobsRequest {
            digest_function: 1,
            digests: items.iter().map(|blob| blob.digest.clone()).collect(),
            ..Default::default()
        }))
        .await?
        .into_inner();
    if reply.responses.len() != WIDTH {
        return Err(Rejection::InvalidBytes);
    }
    let mut refused = None;
    for (row, blob) in reply.responses.iter().zip(items) {
        if row.digest.as_ref() != Some(&blob.digest) || row.compressor != 0 {
            return Err(Rejection::InvalidBytes);
        }
        let code = row.status.as_ref().map_or(0, |status| status.code);
        if code == 0 && row.data == blob.data {
            continue;
        }
        if code == 0 || !row.data.is_empty() {
            return Err(Rejection::InvalidBytes);
        }
        // Preserve a hard refusal even when another position is out of slots.
        if refused.is_none_or(|prior| prior == Code::ResourceExhausted) {
            refused = Some(Code::from_i32(code));
        }
    }
    refused.map_or(Ok(()), |code| Err(Rejection::Rpc(code)))
}

async fn warm(channel: Channel, corpus: &[Blob; KEYS]) -> Result<()> {
    let mut stream = Stream::new(channel.clone());
    for blob in corpus {
        // The first two verified full reads cover either admission policy.
        for _ in 0..2 {
            timeout(CALL, stream_read(&mut stream, blob, 0, OBJECT))
                .await?
                .map_err(|reason| format!("full warmup failed: {reason:?}"))?;
        }
    }
    timeout(CALL, batch_read(&mut Cas::new(channel), corpus, 0))
        .await?
        .map_err(|reason| format!("batch warmup failed: {reason:?}"))?;
    Ok(())
}

async fn lane(
    channel: Channel,
    barrier: Arc<Barrier>,
    corpus: Arc<[Blob; KEYS]>,
    path: Path,
    schedule: [Read; CALLS],
) -> Vec<(u64, ReadResult)> {
    let mut cas = Cas::new(channel.clone());
    let mut stream = Stream::new(channel);
    let mut samples = Vec::with_capacity(CALLS);
    barrier.wait().await;
    for read in schedule {
        let started = Instant::now();
        let call = async {
            let blob = &corpus[read.first];
            match path {
                Path::Full => stream_read(&mut stream, blob, 0, OBJECT).await,
                Path::Partial => stream_read(&mut stream, blob, read.offset, RANGE).await,
                Path::Batch => batch_read(&mut cas, &corpus, read.first).await,
            }
        };
        let result = timeout(CALL, call)
            .await
            .unwrap_or(Err(Rejection::Rpc(Code::DeadlineExceeded)));
        samples.push((started.elapsed().as_nanos() as u64, result));
    }
    samples
}

async fn metrics(port: u16) -> Result<String> {
    let text = timeout(CALL, async {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await?;
        let host = if port == 80 {
            "127.0.0.1".to_owned()
        } else {
            format!("127.0.0.1:{port}")
        };
        let request = format!("GET /metrics HTTP/1.0\r\nHost: {host}\r\nConnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await?;
        let mut text = String::new();
        stream
            .take(METRICS_RESPONSE as u64 + 1)
            .read_to_string(&mut text)
            .await?;
        Ok::<_, std::io::Error>(text)
    })
    .await??;
    Ok(metrics_body(&text)?.to_string())
}

async fn hits(port: u16) -> Result<u64> {
    hits_count(&metrics(port).await?)
}

fn metrics_body(text: &str) -> Result<&str> {
    let (headers, body) = text
        .split_once("\r\n\r\n")
        .filter(|(headers, body)| headers.len() <= 1020 && body.len() <= METRICS_BODY)
        .ok_or("invalid router metrics response size or framing")?;
    let mut lines = headers.lines();
    let mut status = lines.next().unwrap_or_default().split_ascii_whitespace();
    if !matches!(status.next(), Some("HTTP/1.0" | "HTTP/1.1")) || status.next() != Some("200") {
        return Err("router metrics did not return HTTP 200".into());
    }
    let mut lengths = lines.filter_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("content-length")
            .then_some(value.trim())
    });
    if lengths.next().and_then(|text| text.parse().ok()) != Some(body.len())
        || lengths.next().is_some()
    {
        return Err("ambiguous router metrics response length".into());
    }
    Ok(body)
}

fn hits_count(body: &str) -> Result<u64> {
    let mut values = body
        .lines()
        .filter_map(|line| line.strip_prefix("forge_cache_frontend_ram_hits_total "));
    let hit_count = values
        .next()
        .ok_or("router did not expose RAM hits")?
        .parse()?;
    if values.next().is_some() {
        return Err("duplicate router RAM hit counter".into());
    }
    Ok(hit_count)
}

fn percentile(sorted: &[u64], percent: usize) -> Option<u64> {
    let rank = (percent * sorted.len()).div_ceil(100);
    rank.checked_sub(1).map(|index| sorted[index])
}

async fn measure(
    channels: &[Channel],
    corpus: &Arc<[Blob; KEYS]>,
    path: Path,
    metrics: Option<u16>,
) -> Result<Value> {
    let before = match metrics {
        Some(port) => Some(hits(port).await?),
        None => None,
    };
    let barrier = Arc::new(Barrier::new(channels.len() + 1));
    let mut active = JoinSet::new();
    for (index, channel) in channels.iter().enumerate() {
        active.spawn(lane(
            channel.clone(),
            barrier.clone(),
            corpus.clone(),
            path,
            schedule(index),
        ));
    }
    let mut verified = Vec::with_capacity(channels.len() * CALLS);
    let mut rpc_errors = BTreeMap::<i32, usize>::new();
    let mut integrity_failures = 0usize;
    let started = Instant::now();
    timeout(CELL, async {
        barrier.wait().await;
        while let Some(result) = active.join_next().await {
            for (ns, outcome) in result? {
                match outcome {
                    Ok(()) => verified.push(ns),
                    Err(Rejection::Rpc(code)) => *rpc_errors.entry(code as i32).or_default() += 1,
                    Err(Rejection::InvalidBytes) => integrity_failures += 1,
                }
            }
        }
        Ok::<_, tokio::task::JoinError>(())
    })
    .await
    .map_err(|_| {
        format!(
            "{} with {} clients exceeded the cell deadline",
            path.label(),
            channels.len()
        )
    })??;
    let seconds = started.elapsed().as_secs_f64();
    let cache_hits = match (metrics, before) {
        (Some(port), Some(before)) => Some(
            hits(port)
                .await?
                .checked_sub(before)
                .ok_or("router hit counter reset")?,
        ),
        _ => None,
    };
    let rejected = rpc_errors.values().sum::<usize>();
    let capacity = rpc_errors
        .get(&(Code::ResourceExhausted as i32))
        .copied()
        .unwrap_or_default();
    let expected_hits = verified.len()
        * if matches!(path, Path::Batch) {
            WIDTH
        } else {
            1
        };
    // Count only whole verified RPCs. Never turn a refusal into goodput.
    let good = !verified.is_empty()
        && rejected == capacity
        && integrity_failures == 0
        && cache_hits.is_none_or(|count| count == expected_hits as u64);
    verified.sort_unstable();
    Ok(json!({
        "scenario":path.label(), "clients":channels.len(), "calls":channels.len()*CALLS,
        "verified_calls":verified.len(), "failed_calls":rejected + integrity_failures,
        "verified_bytes":verified.len()*path.bytes(),
        "integrity_failures":integrity_failures, "rpc_errors_by_code":rpc_errors,
        "capacity_refusals":capacity, "elapsed_seconds":seconds,
        "verified_mib_per_s":verified.len() as f64 * path.bytes() as f64 / 1048576.0 / seconds,
        "p50_ns":percentile(&verified,50), "p95_ns":percentile(&verified,95), "p99_ns":percentile(&verified,99),
        "on_router_ram_hits":cache_hits, "complete": rejected == 0 && good, "valid_measurement":good,
    }))
}

struct Trial {
    ports: [u16; 2],
    pairs: u8,
    metrics: Option<u16>,
    owners: Option<[u16; 2]>,
}

fn arguments(mut args: impl Iterator<Item = String>) -> Result<Trial> {
    let off = args.next().ok_or(USAGE)?.parse()?;
    let on = args.next().ok_or(USAGE)?.parse()?;
    let pairs = args.next().map(|n| n.parse()).transpose()?.unwrap_or(1);
    let mut metrics = None;
    let mut owners = None;
    match args.next().as_deref() {
        Some("--owners") => {
            let a = args.next().ok_or(USAGE)?.parse()?;
            let b = args.next().ok_or(USAGE)?.parse()?;
            if [0, off, on].contains(&a) || [0, off, on, a].contains(&b) {
                return Err(USAGE.into());
            }
            owners = Some([a, b]);
        }
        Some(port) => metrics = Some(port.parse()?),
        None => {}
    }
    if off == 0
        || on == 0
        || off == on
        || !(1..=4).contains(&pairs)
        || metrics.is_some_and(|port| [0, off, on].contains(&port))
        || args.next().is_some()
    {
        return Err(USAGE.into());
    }
    Ok(Trial {
        ports: [off, on],
        pairs,
        metrics,
        owners,
    })
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let Trial {
        ports: [off, on],
        pairs,
        metrics,
        owners,
    } = arguments(env::args().skip(1))?;
    let corpus = corpus();
    let fingerprint = corpus.iter().fold(Sha256::new(), |mut hash, blob| {
        hash.update(blob.digest.hash.as_bytes());
        hash
    });
    let mut channels = [Vec::new(), Vec::new()];
    for (arm, port) in [off, on].into_iter().enumerate() {
        for _ in 0..LANES[1] {
            channels[arm].push(connect(port).await?);
        }
    }
    for channel in &channels {
        seed(channel[0].clone(), &corpus).await?;
    }

    println!(
        "{}",
        json!({
            "workload":WORKLOAD, "off_port":off, "on_port":on, "on_metrics_port":metrics, "pairs":pairs,
            "object_bytes":OBJECT, "keys":KEYS, "corpus_sha256":format!("{:x}", fingerprint.finalize()),
        "lanes":LANES, "client_workers":2, "calls_per_lane":CALLS, "batch_items":WIDTH,
        "range_bytes":RANGE, "range_offsets":OFFSETS,
        })
    );
    let mut passed = true;
    for pair in 1..=pairs {
        let order = if pair % 2 == 1 { [0, 1] } else { [1, 0] };
        for clients in LANES {
            for path in [Path::Full, Path::Partial, Path::Batch] {
                for arm in order {
                    let connections = &channels[arm][..clients];
                    let owner = owners.map(|ports| ports[arm]);
                    let before = match owner {
                        Some(port) => Some((port, origin::sample(port).await?)),
                        None => None,
                    };
                    warm(connections[0].clone(), &corpus).await?;
                    let warmed = if let Some((port, previous)) = before {
                        let after = origin::sample(port).await?;
                        let delta = after.delta(previous)?;
                        // The first warmup admits the entire corpus on
                        // second hit. Later warmups must stay local.
                        let first = pair == 1 && clients == LANES[0] && matches!(path, Path::Full);
                        delta.verify(
                            if arm == 0 || first {
                                2 * KEYS as u64
                            } else {
                                0
                            },
                            u64::from(arm == 0),
                        )?;
                        Some((port, after, delta))
                    } else {
                        None
                    };
                    let mut result =
                        measure(connections, &corpus, path, [None, metrics][arm]).await?;
                    if let Some((port, after, warmup)) = warmed {
                        let delta = origin::sample(port).await?.delta(after)?;
                        let served = result["verified_calls"]
                            .as_u64()
                            .ok_or("missing verified count")?;
                        let expected = if arm == 0 { served } else { 0 };
                        match path {
                            Path::Batch => delta.verify(0, expected)?,
                            Path::Full | Path::Partial => delta.verify(expected, 0)?,
                        }
                        result["owner_warmup"] = warmup.json();
                        result["owner_timed"] = delta.json();
                    }
                    result["workload"] = json!(WORKLOAD);
                    result["pair"] = json!(pair);
                    result["ram"] = json!(if arm == 0 { "off" } else { "on" });
                    passed &= result["valid_measurement"] == true;
                    println!("{result}");
                }
            }
        }
    }
    if passed {
        Ok(())
    } else {
        Err("one or more router hot-read cells failed".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn independent_lanes_cover_each_key_and_cross_a_frame_boundary() {
        for lane in 0..16 {
            let plan = schedule(lane);
            for key in 0..KEYS {
                assert_eq!(
                    plan.iter().filter(|read| read.first == key).count(),
                    CALLS / KEYS
                );
            }
            assert!(
                plan.iter()
                    .any(|read| read.offset < 65536 && read.offset + RANGE > 65536)
            );
        }
        assert_eq!(percentile(&[11, 22, 33, 44], 50), Some(22));
        assert_eq!(percentile(&[11, 22, 33, 44], 99), Some(44));
        assert_eq!(percentile(&[], 99), None);
    }

    #[test]
    fn rejects_ambiguous_ports_and_duplicate_or_truncated_metrics() {
        let parse = |values: &[&str]| arguments(values.iter().map(|value| value.to_string()));
        assert!(parse(&["19000", "19000"]).is_err());
        assert!(parse(&["19000", "19001", "1", "19000"]).is_err());
        assert!(parse(&["19000", "19001", "5"]).is_err());
        let row = "forge_cache_frontend_ram_hits_total 42\n";
        let response = |length: usize, body: &str| {
            format!("HTTP/1.0 200 OK\r\nContent-Length: {length}\r\n\r\n{body}")
        };
        assert!(parse(&["19000", "19001", "2", "--owners", "19002", "19003"]).is_ok());
        for tail in [["19000", "19002"], ["19002", "19002"], ["19002", "0"]] {
            assert!(parse(&["19000", "19001", "2", "--owners", tail[0], tail[1]]).is_err());
        }
        let hits_count = |text: &str| hits_count(metrics_body(text)?);
        assert_eq!(hits_count(&response(row.len(), row)).unwrap(), 42);
        assert!(hits_count(&response(row.len() + 1, row)).is_err());
        assert!(hits_count(&response(row.len() * 2, &row.repeat(2))).is_err());
    }
}

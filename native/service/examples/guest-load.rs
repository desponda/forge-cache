//! Deterministic write and readback workload for an existing loopback REAPI endpoint.
#![forbid(unsafe_code)]

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(clippy::doc_lazy_continuation)] // Upstream protobuf comments.
pub mod wire {
    tonic::include_proto!("api");
}

use api::{
    BatchReadBlobsRequest, BatchReadBlobsResponse, BatchUpdateBlobsRequest,
    BatchUpdateBlobsResponse, Digest, batch_update_blobs_request, compressor,
    content_addressable_storage_client, digest_function,
};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use std::{
    collections::HashMap,
    env,
    time::{Duration, Instant},
};
use tokio::time::{Instant as Deadline, timeout_at};
use tonic::{Code, Request, transport::Endpoint};
use wire::{build::bazel::remote::execution::v2 as api, google::rpc};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Client =
    content_addressable_storage_client::ContentAddressableStorageClient<tonic::transport::Channel>;

const USAGE: &str = "guest-load seed|verify PORT FIRST COUNT (PORT 1..=65535, COUNT 1..=1048576)";
const BLOB_BYTES: usize = 128 * 1024;
const BATCH_ITEMS: usize = 16;
const MAX_COUNT: u64 = 1 << 20;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const RPC_TIMEOUT: Duration = Duration::from_secs(30);
const PHASE_TIMEOUT: Duration = Duration::from_secs(30 * 60);
const SHA256: i32 = digest_function::Value::Sha256 as i32;
const IDENTITY: i32 = compressor::Value::Identity as i32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Seed,
    Verify,
}

struct Options {
    mode: Mode,
    port: u16,
    first: u64,
    count: u64,
}

impl Options {
    fn parse(args: &[&str]) -> Result<Self> {
        let [mode, port, first, count] = args else {
            return Err(USAGE.into());
        };
        let mode = match *mode {
            "seed" => Mode::Seed,
            "verify" => Mode::Verify,
            _ => return Err(USAGE.into()),
        };
        let port = port.parse()?;
        let first: u64 = first.parse()?;
        let count = count.parse()?;
        if port == 0 || !(1..=MAX_COUNT).contains(&count) || first.checked_add(count - 1).is_none()
        {
            return Err(USAGE.into());
        }
        Ok(Self {
            mode,
            port,
            first,
            count,
        })
    }
}

struct Blob {
    index: u64,
    digest: Digest,
    data: Vec<u8>,
}

fn mix(mut word: u64) -> u64 {
    word = (word ^ (word >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    word = (word ^ (word >> 27)).wrapping_mul(0x94d049bb133111eb);
    word ^ (word >> 31)
}

impl Blob {
    fn at(index: u64) -> Self {
        let mut data = vec![0; BLOB_BYTES];
        let (words, _) = data.as_chunks_mut::<8>();
        words[0] = index.to_le_bytes();
        // Each object starts from a separately mixed index. Fill the whole
        // payload so an index prefix attached to a shared suffix cannot
        // dominate the storage measurement. Keep this corpus stable.
        let mut state = mix(index ^ 0x2ba3a77479e9b28d);
        for word in &mut words[1..] {
            state = state.wrapping_add(0x9e3779b97f4a7c15);
            *word = mix(state).to_le_bytes();
        }
        let digest = Digest {
            hash: format!("{:x}", Sha256::digest(&data)),
            size_bytes: BLOB_BYTES as i64,
        };
        Self {
            index,
            digest,
            data,
        }
    }
}

struct Replies<'a> {
    remaining: HashMap<&'a str, &'a Blob>,
}

impl<'a> Replies<'a> {
    fn new(expected: &'a [Blob], count: usize) -> Result<Self> {
        if expected.len() != count {
            return Err(format!("expected {} replies, received {count}", expected.len()).into());
        }
        let remaining: HashMap<_, _> = expected
            .iter()
            .map(|blob| (blob.digest.hash.as_str(), blob))
            .collect();
        if remaining.len() != expected.len() {
            return Err("generated duplicate digests within a batch".into());
        }
        Ok(Self { remaining })
    }

    fn item(&mut self, digest: Option<Digest>, status: Option<rpc::Status>) -> Result<&'a Blob> {
        let digest = digest.ok_or("reply has no digest")?;
        let blob = self
            .remaining
            .remove(digest.hash.as_str())
            .ok_or_else(|| format!("unexpected or duplicate reply digest {}", digest.hash))?;
        if digest != blob.digest {
            return Err(format!("blob {} returned the wrong digest size", blob.index).into());
        }
        // Forge emits an absent google.rpc.Status for successful items.
        if let Some(status) = status
            && status.code != Code::Ok as i32
        {
            return Err(format!(
                "blob {} failed with status {} ({})",
                blob.index, status.code, status.message
            )
            .into());
        }
        Ok(blob)
    }
}

fn check_seed(expected: &[Blob], reply: BatchUpdateBlobsResponse) -> Result<()> {
    let mut replies = Replies::new(expected, reply.responses.len())?;
    for item in reply.responses {
        replies.item(item.digest, item.status)?;
    }
    Ok(())
}

fn check_read(expected: &[Blob], reply: BatchReadBlobsResponse) -> Result<()> {
    let mut replies = Replies::new(expected, reply.responses.len())?;
    for item in reply.responses {
        let blob = replies.item(item.digest, item.status)?;
        if item.compressor != IDENTITY || item.data.as_ref() != blob.data {
            return Err(format!("blob {} returned incorrect bytes or encoding", blob.index).into());
        }
    }
    Ok(())
}

async fn run_batch(
    client: &mut Client,
    mode: Mode,
    expected: &mut [Blob],
    deadline: Deadline,
) -> Result<Duration> {
    let limit = deadline.min(Deadline::now() + RPC_TIMEOUT);
    match mode {
        Mode::Seed => {
            let mut request = Request::new(BatchUpdateBlobsRequest {
                digest_function: SHA256,
                requests: expected
                    .iter_mut()
                    .map(|blob| batch_update_blobs_request::Request {
                        digest: Some(blob.digest.clone()),
                        data: std::mem::take(&mut blob.data),
                        compressor: IDENTITY,
                    })
                    .collect(),
                ..Default::default()
            });
            request.set_timeout(limit.saturating_duration_since(Deadline::now()));
            let start = Instant::now();
            let reply = timeout_at(limit, client.batch_update_blobs(request)).await??;
            let elapsed = start.elapsed();
            check_seed(expected, reply.into_inner())?;
            Ok(elapsed)
        }
        Mode::Verify => {
            let mut request = Request::new(BatchReadBlobsRequest {
                digest_function: SHA256,
                digests: expected.iter().map(|blob| blob.digest.clone()).collect(),
                ..Default::default()
            });
            request.set_timeout(limit.saturating_duration_since(Deadline::now()));
            let start = Instant::now();
            let reply = timeout_at(limit, client.batch_read_blobs(request)).await??;
            let elapsed = start.elapsed();
            check_read(expected, reply.into_inner())?;
            Ok(elapsed)
        }
    }
}

fn percentile_ms(sorted: &[Duration], percentile: usize) -> f64 {
    let rank = (sorted.len() * percentile).div_ceil(100);
    sorted[rank - 1].as_secs_f64() * 1000.0
}

async fn run(options: Options) -> Result<()> {
    let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{}", options.port))?
        .connect_timeout(CONNECT_TIMEOUT);
    let channel = tokio::time::timeout(CONNECT_TIMEOUT, endpoint.connect()).await??;
    let mut client = Client::new(channel)
        .max_decoding_message_size(4 << 20)
        .max_encoding_message_size(4 << 20);
    let start = Instant::now();
    let deadline = Deadline::now() + PHASE_TIMEOUT;
    let mut samples = Vec::with_capacity(options.count.div_ceil(BATCH_ITEMS as u64) as usize);
    let mut completed = 0;
    while completed < options.count {
        let first = options.first + completed;
        let count = (options.count - completed).min(BATCH_ITEMS as u64);
        let mut expected: Vec<_> = (0..count).map(|offset| Blob::at(first + offset)).collect();
        let result = if Deadline::now() >= deadline {
            Err("phase deadline expired".into())
        } else {
            run_batch(&mut client, options.mode, &mut expected, deadline).await
        };
        let sample = result.map_err(|error| {
            format!(
                "{:?} failed in batch {}..={} after {completed}/{} verified item replies: {error}",
                options.mode,
                first,
                first + (count - 1),
                options.count,
            )
        })?;
        samples.push(sample);
        completed += count;
    }
    let elapsed = start.elapsed();
    samples.sort_unstable();
    println!(
        "{}",
        json!({
            "workload": "guest-load-v1",
            "mode": if options.mode == Mode::Seed { "seed" } else { "verify" },
            "port": options.port,
            "first": options.first,
            "count": completed,
            "blobBytes": BLOB_BYTES,
            "totalBytes": completed * BLOB_BYTES as u64,
            "batchItems": BATCH_ITEMS,
            "rpcCalls": samples.len(),
            "elapsedMs": elapsed.as_secs_f64() * 1000.0,
            "rpcMs": {
                "p50": percentile_ms(&samples, 50),
                "p95": percentile_ms(&samples, 95),
                "p99": percentile_ms(&samples, 99),
            }
        })
    );
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    let args: Vec<_> = env::args().skip(1).take(5).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    let result = match Options::parse(&args) {
        Ok(options) => run(options).await,
        Err(error) => Err(error),
    };
    if let Err(error) = result {
        eprintln!("guest-load: {error}");
        std::process::ExitCode::FAILURE
    } else {
        std::process::ExitCode::SUCCESS
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use api::{
        batch_read_blobs_response::Response as ReadItem,
        batch_update_blobs_response::Response as WriteItem,
    };

    #[test]
    fn validates_argument_bounds() {
        let options = Options::parse(&["verify", "65535", "18446744073709551615", "1"]).unwrap();
        assert_eq!(
            (options.mode, options.port, options.first, options.count),
            (Mode::Verify, u16::MAX, u64::MAX, 1)
        );
        for args in [
            ["other", "1", "0", "1"],
            ["seed", "0", "0", "1"],
            ["seed", "1", "18446744073709551615", "2"],
            ["seed", "1", "0", "0"],
            ["seed", "1", "0", "1048577"],
            ["seed", "example.com", "0", "1"],
        ] {
            assert!(Options::parse(&args).is_err());
        }
        assert!(Options::parse(&["seed", "1", "0", "1", "extra"]).is_err());
    }

    #[test]
    fn corpus_is_stable_and_differs_across_the_payload() {
        let first = Blob::at(42);
        let later = Blob::at(43);
        assert_eq!(first.data.len(), BLOB_BYTES);
        assert_eq!(first.data[..8], 42u64.to_le_bytes());
        assert_eq!(
            first.digest.hash,
            "426a3050f1b617195d0a949b9959657475350659ee68740521506d3db8ce973a"
        );
        assert_eq!(first.data, Blob::at(42).data);
        assert_ne!(first.data[8..], later.data[8..]);
        for (a, b) in first
            .data
            .chunks_exact(16 * 1024)
            .zip(later.data.chunks_exact(16 * 1024))
        {
            assert_ne!(a, b);
        }
        assert_ne!(first.digest, later.digest);
    }

    #[test]
    fn seed_requires_one_success_for_each_exact_digest() {
        let blobs = [Blob::at(5), Blob::at(6)];
        let item = |index: usize| WriteItem {
            digest: Some(blobs[index].digest.clone()),
            ..Default::default()
        };
        let check = |responses| check_seed(&blobs, BatchUpdateBlobsResponse { responses });
        assert!(check(vec![item(1), item(0)]).is_ok());
        assert!(check(vec![item(0), item(0)]).is_err());
        assert!(check(vec![item(0)]).is_err());
        assert!(check(vec![item(0), item(1), item(1)]).is_err());
        let mut bad_size = item(0);
        bad_size.digest.as_mut().unwrap().size_bytes -= 1;
        assert!(check(vec![bad_size, item(1)]).is_err());
        let mut refused = item(0);
        refused.status = Some(rpc::Status {
            code: Code::ResourceExhausted as i32,
            ..Default::default()
        });
        assert!(check(vec![refused, item(1)]).is_err());
    }

    #[test]
    fn verify_rejects_missing_or_corrupt_bytes_even_with_the_requested_digest() {
        let blob = Blob::at(100);
        let item = || ReadItem {
            digest: Some(blob.digest.clone()),
            data: blob.data.clone().into(),
            ..Default::default()
        };
        let check = |response| {
            check_read(
                std::slice::from_ref(&blob),
                BatchReadBlobsResponse {
                    responses: vec![response],
                },
            )
        };
        assert!(check(item()).is_ok());
        for bad in [
            ReadItem {
                digest: None,
                ..item()
            },
            ReadItem {
                compressor: 1,
                ..item()
            },
            ReadItem {
                data: Blob::at(101).data.into(),
                ..item()
            },
            ReadItem {
                data: item().data.slice(1..),
                ..item()
            },
            ReadItem {
                status: Some(rpc::Status {
                    code: Code::NotFound as i32,
                    ..Default::default()
                }),
                ..item()
            },
        ] {
            assert!(check(bad).is_err());
        }
    }

    #[test]
    fn reports_nearest_rank_rpc_percentiles() {
        let samples = (1..=100).map(Duration::from_millis).collect::<Vec<_>>();
        for percentile in [50, 95, 99] {
            assert_eq!(percentile_ms(&samples, percentile), percentile as f64);
            assert_eq!(percentile_ms(&samples[..1], percentile), 1.0);
        }
    }
}

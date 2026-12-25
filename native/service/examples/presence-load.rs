//! Fixed FindMissingBlobs replay for a disposable Forge owner or cluster.
//! Use the same release client for both service builds and the same topology
//! and quotas. Positional port selects a trusted IPv4 loopback endpoint.
//! Forge preserves missing digest order and multiplicity in this workload.
#![forbid(unsafe_code)]

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use serde_json::json;
use sha2::{Digest as _, Sha256};
use std::{
    io::{self, Write},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    task::JoinSet,
    time::{Instant as Deadline, timeout, timeout_at},
};
use tonic::{
    Request, Status,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest, FindMissingBlobsRequest,
    batch_update_blobs_request,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Client = ContentAddressableStorageClient<Channel>;

const USAGE: &str = "presence-load PORT [CALLS_PER_CELL] (64..=256, multiple of 16, default 128)";
const WIDTHS: [usize; 4] = [1, 64, 1024, 4096];
const CLIENTS: [usize; 2] = [1, 4];
const CLASS: usize = 256;
const TEMPLATES: usize = 16;
const RPC: Duration = Duration::from_secs(5);
const CELL: Duration = Duration::from_secs(30);
const SHA256: i32 = 1;

fn options(args: &[String]) -> Result<(u16, usize)> {
    let (port, calls) = match args {
        [port] => (port.parse()?, 128),
        [port, calls] => (port.parse()?, calls.parse::<usize>()?),
        _ => return Err(USAGE.into()),
    };
    if port == 0 || !(64..=256).contains(&calls) || !calls.is_multiple_of(TEMPLATES) {
        return Err(USAGE.into());
    }
    Ok((port, calls))
}

struct Blob {
    digest: Digest,
    data: [u8; 64],
}

fn corpus() -> Vec<Blob> {
    (0..2 * CLASS)
        .map(|id| {
            let mut data = [0; 64];
            data[..16].copy_from_slice(b"forge-presence-1");
            data[16..20].copy_from_slice(&(id as u32).to_le_bytes());
            Blob {
                digest: Digest {
                    hash: format!("{:x}", Sha256::digest(data)),
                    size_bytes: data.len() as i64,
                },
                data,
            }
        })
        .collect()
}

async fn seed(client: &mut Client, blobs: &[Blob]) -> Result<()> {
    let hits = &blobs[..CLASS];
    let put = BatchUpdateBlobsRequest {
        requests: hits
            .iter()
            .map(|blob| batch_update_blobs_request::Request {
                digest: Some(blob.digest.clone()),
                data: blob.data.to_vec(),
                compressor: 0,
            })
            .collect(),
        digest_function: SHA256,
        ..Default::default()
    };
    let reply = timeout(RPC, client.batch_update_blobs(put))
        .await??
        .into_inner();
    if reply.responses.len() != hits.len()
        || reply.responses.iter().zip(hits).any(|(item, blob)| {
            item.digest.as_ref() != Some(&blob.digest)
                || item.status.as_ref().is_some_and(|status| status.code != 0)
        })
    {
        return Err("incorrect seed acknowledgements".into());
    }
    let read = BatchReadBlobsRequest {
        digests: hits.iter().map(|blob| blob.digest.clone()).collect(),
        digest_function: SHA256,
        ..Default::default()
    };
    let reply = timeout(RPC, client.batch_read_blobs(read))
        .await??
        .into_inner();
    if reply.responses.len() != hits.len()
        || reply.responses.iter().zip(hits).any(|(item, blob)| {
            item.digest.as_ref() != Some(&blob.digest)
                || item.data.as_ref() != blob.data.as_slice()
                || item.compressor != 0
                || item.status.as_ref().is_some_and(|status| status.code != 0)
        })
    {
        return Err("seed readback did not match the expected bytes".into());
    }
    let expected: Vec<_> = blobs[CLASS..]
        .iter()
        .map(|blob| blob.digest.clone())
        .collect();
    let query = FindMissingBlobsRequest {
        blob_digests: blobs.iter().map(|blob| blob.digest.clone()).collect(),
        digest_function: SHA256,
        ..Default::default()
    };
    call(client, query, &expected, Deadline::now() + RPC).await?;
    Ok(())
}

fn fixture_ids(width: usize, row: usize) -> impl Iterator<Item = usize> {
    (0..width).map(move |position| {
        if width == 1 {
            return (row % 2) * CLASS + row / 2;
        }
        let start = (row * 29 + position / 8 * 13) % CLASS;
        let hit = |offset| (start + offset) % CLASS;
        let miss = |offset| CLASS + (start + offset) % CLASS;
        [
            hit(0),
            miss(9),
            miss(3),
            hit(1),
            miss(9),
            hit(0),
            hit(1),
            miss(3),
        ][position % 8]
    })
}

struct Trace {
    query: FindMissingBlobsRequest,
    expected: Arc<[Digest]>,
}

fn trace(blobs: &[Blob], width: usize, row: usize) -> Trace {
    let ids = fixture_ids(width, row);
    let digests = ids.map(|id| blobs[id].digest.clone()).collect();
    let missing = fixture_ids(width, row)
        .filter(|&id| id >= CLASS)
        .map(|id| blobs[id].digest.clone())
        .collect();
    Trace {
        query: FindMissingBlobsRequest {
            blob_digests: digests,
            digest_function: SHA256,
            ..Default::default()
        },
        expected: missing,
    }
}

async fn call(
    client: &mut Client,
    query: FindMissingBlobsRequest,
    expected: &[Digest],
    deadline: Deadline,
) -> std::result::Result<Duration, Status> {
    let now = Deadline::now();
    if now >= deadline {
        return Err(Status::deadline_exceeded("cell deadline"));
    }
    let until = deadline.min(now + RPC);
    let mut request = Request::new(query);
    request.set_timeout(until - now);
    let start = Instant::now();
    let response = timeout_at(until, client.find_missing_blobs(request))
        .await
        .map_err(|_| Status::deadline_exceeded("client RPC deadline"))??;
    let elapsed = start.elapsed();
    let actual = response.into_inner().missing_blob_digests;
    verify(&actual, expected)?;
    Ok(elapsed)
}

fn verify(actual: &[Digest], expected: &[Digest]) -> std::result::Result<(), Status> {
    if actual != expected {
        let at = actual.iter().zip(expected).position(|(a, b)| a != b);
        return Err(Status::data_loss(format!(
            "incorrect ordered missing list: expected {}, got {}, first mismatch {at:?}",
            expected.len(),
            actual.len()
        )));
    }
    Ok(())
}

fn percentile(samples: &[Duration], percent: usize) -> Option<f64> {
    let rank = (samples.len() * percent).div_ceil(100);
    rank.checked_sub(1)
        .map(|i| samples[i].as_secs_f64() * 1000.0)
}

async fn cell(clients: &[Client], blobs: &[Blob], width: usize, calls: usize) -> Result<bool> {
    let lanes = clients.len();
    let templates: Vec<_> = (0..TEMPLATES).map(|row| trace(blobs, width, row)).collect();
    let mut prepared = Vec::with_capacity(lanes);
    for (lane, mut client) in clients.iter().cloned().enumerate() {
        for (row, template) in templates.iter().enumerate().skip(2 * lane).take(2) {
            call(
                &mut client,
                template.query.clone(),
                &template.expected,
                Deadline::now() + RPC,
            )
            .await
            .map_err(|error| format!("width {width}, lanes {lanes}, warmup {row}: {error}"))?;
        }
        let requests: Vec<_> = (lane..calls)
            .step_by(lanes)
            .map(|index| {
                // Flip the low bit every four calls so each four-client
                // singleton lane observes both hits and misses.
                let row = (index % TEMPLATES) ^ ((index / 4) & 1);
                let template = &templates[row];
                (
                    index,
                    template.query.clone(),
                    Arc::clone(&template.expected),
                )
            })
            .collect();
        prepared.push((client, requests));
    }

    let mut tasks = JoinSet::new();
    let start = Instant::now();
    let deadline = Deadline::now() + CELL;
    for (mut client, requests) in prepared {
        tasks.spawn(async move {
            let mut samples = Vec::with_capacity(requests.len());
            for (index, query, expected) in requests {
                match call(&mut client, query, &expected, deadline).await {
                    Ok(elapsed) => samples.push(elapsed),
                    Err(error) => {
                        let detail: String = error.message().chars().take(256).collect();
                        return (samples, Some(json!({
                            "call": index, "code": format!("{:?}", error.code()), "message": detail,
                        })));
                    }
                }
            }
            (samples, None)
        });
    }
    let mut samples = Vec::with_capacity(calls);
    let mut errors = Vec::new();
    while let Some(lane) = tasks.join_next().await {
        let (times, error) = lane?;
        samples.extend(times);
        errors.extend(error);
    }
    let seconds = start.elapsed().as_secs_f64();
    samples.sort_unstable();
    let good = samples.len() * width;
    let passed = samples.len() == calls && errors.is_empty();
    let mut out = io::stdout().lock();
    writeln!(
        out,
        "{}",
        json!({
            "workload": "presence-load-v1", "width": width, "clients": lanes, "calls": calls,
            "verifiedCalls": samples.len(), "goodDigests": good, "seconds": seconds,
            "goodDigestsPerSecond": good as f64 / seconds, "p50Ms": percentile(&samples, 50),
            "p99Ms": percentile(&samples, 99), "errors": errors, "passed": passed,
        })
    )?;
    out.flush()?;
    Ok(passed)
}

async fn run() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).take(3).collect();
    let (port, calls) = options(&args)?;
    let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?.connect_timeout(RPC);
    let mut clients = Vec::with_capacity(4);
    for _ in 0..4 {
        clients.push(Client::new(timeout(RPC, endpoint.connect()).await??));
    }
    let blobs = corpus();
    seed(&mut clients[0], &blobs).await?;
    let mut passed = true;
    for width in WIDTHS {
        for lanes in CLIENTS {
            passed &= cell(&clients[..lanes], &blobs, width, calls).await?;
        }
    }
    if !passed {
        return Err("one or more presence cells failed".into());
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("presence-load: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wide_rows_have_ordered_duplicate_misses_and_hits() {
        let blobs = corpus();
        for width in WIDTHS[1..].iter().copied() {
            let Trace { query, expected } = trace(&blobs, width, 0);
            assert_eq!(query.blob_digests.len(), width);
            assert_eq!(expected.len(), width / 2);
            assert_eq!(query.blob_digests[0], query.blob_digests[5]);
            assert_eq!(
                expected[..4],
                [265, 259, 265, 259].map(|id| blobs[id].digest.clone())
            );
        }
    }

    #[test]
    fn singleton_rows_mix_hits_and_misses() {
        let blobs = corpus();
        for row in 0..TEMPLATES {
            let Trace { query, expected } = trace(&blobs, 1, row);
            assert_eq!(query.blob_digests.len(), 1);
            assert_eq!(expected.len(), row % 2);
        }
    }

    #[test]
    fn oracle_rejects_lost_duplicates_reordering_and_changed_sizes() {
        let blobs = corpus();
        let expected = trace(&blobs, 64, 0).expected;
        assert!(verify(&expected, &expected).is_ok());
        assert!(verify(&expected[1..], &expected).is_err());
        let mut changed = expected.to_vec();
        changed.swap(0, 1);
        assert!(verify(&changed, &expected).is_err());
        changed.swap(0, 1);
        changed[0].size_bytes += 1;
        assert!(verify(&changed, &expected).is_err());
    }
}

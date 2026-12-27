//! Match CAS-only traffic against the one-copy and three-copy routers.
//! Run `replica-cost PORT seed`, `warm`, `duplicate`, then `reads` on each
//! fresh topology. Use one shard group in both arms, with one owner behind
//! the disposable router and three behind the local mirrored router, without
//! a shared catalog. Match store and device settings. Disable router RAM,
//! retention, and background maintenance. Seed checks absence first;
//! warm verifies all seeded bytes; duplicate resends four known objects;
//! reads verifies four full passes. A failed verdict stops the run.
//!
//! Sample each whole owner device around each separately invoked phase. Keep
//! tools and logs off measured disks. Use disk-deltas for device bytes and
//! flushes. Sum the deltas of stat fields 1 and 5 across distinct devices and
//! divide by external phase seconds for read and write completions per second. Use the external window
//! duration, which includes startup and preflight. Report seed through an
//! explicit writeback drain separately from the request window. Compare the
//! sums of owner segment and index allocated blocks (stat %b times 512), both
//! before seed and after drain. Compare matched corpus and request counts
//! before dividing three-copy by one-copy. A zero denominator has no ratio.
//! Filesystem allocation and guest block operations are different measures.
#![forbid(unsafe_code)]

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

#[path = "quorum-load/rpc/strict.rs"]
mod strict;

use api::{
    BatchReadBlobsRequest, BatchReadBlobsResponse, BatchUpdateBlobsRequest,
    BatchUpdateBlobsResponse, Digest, FindMissingBlobsRequest, FindMissingBlobsResponse,
    batch_update_blobs_request, digest_function,
};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    time::{Duration, Instant},
};
use tokio::time::timeout;
use tonic::{
    Code,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2 as api;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const USAGE: &str = "replica-cost PORT seed|warm|duplicate|reads";
const MAX_MESSAGE: usize = 2 << 20;
const RPC: Duration = Duration::from_secs(5);
const RUN: Duration = Duration::from_secs(120);
const SHA256: i32 = digest_function::Value::Sha256 as i32;
const WIDTH: usize = 4;
const UNIQUE: usize = 64;
const READ_PASSES: usize = 4;
const SIZES: [usize; WIDTH] = [64 << 10, 192 << 10, 384 << 10, 640 << 10];
const FIND: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs";
const UPDATE: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs";
const READ: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Seed,
    Warm,
    Duplicate,
    Reads,
}

impl Phase {
    fn parse(s: &str) -> Result<Self> {
        match s {
            "seed" => Ok(Self::Seed),
            "warm" => Ok(Self::Warm),
            "duplicate" => Ok(Self::Duplicate),
            "reads" => Ok(Self::Reads),
            _ => Err(USAGE.into()),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Seed => "seed",
            Self::Warm => "warm",
            Self::Duplicate => "duplicate",
            Self::Reads => "reads",
        }
    }
}

struct Blob {
    digest: Digest,
    bytes: Vec<u8>,
}

fn bytes(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed;
    let mut data = vec![0; len];
    for chunk in data.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_le_bytes()[..chunk.len()]);
    }
    data
}

fn corpus() -> Vec<Blob> {
    let common = bytes(0x7ef2_9401_f02b_aca1, 256 << 10);
    let prefix = forge_storage::split(&common)
        .next()
        .expect("nonempty shared CDC source");
    (0..UNIQUE)
        .map(|index| {
            let size = SIZES[index % WIDTH];
            let mut bytes = bytes(0x38b1_3560_9a1c_72e7 ^ index as u64, size);
            // Only the two larger classes share a canonical prefix.
            if index % WIDTH >= 2 {
                bytes[..prefix.len()].copy_from_slice(prefix);
            }
            Blob {
                digest: Digest {
                    hash: format!("{:x}", Sha256::digest(&bytes)),
                    size_bytes: size as i64,
                },
                bytes,
            }
        })
        .collect()
}

struct Corpus {
    logical_bytes: usize,
    unique_chunk_bytes: usize,
    sha256: String,
}

fn describe(blobs: &[Blob]) -> Result<Corpus> {
    let mut digests = BTreeSet::new();
    let mut chunks = BTreeMap::new();
    let mut fingerprint = Sha256::new();
    let mut logical_bytes = 0;
    for blob in blobs {
        if !digests.insert(&blob.digest.hash) {
            return Err("fixture digests must be distinct".into());
        }
        logical_bytes += blob.bytes.len();
        fingerprint.update(blob.digest.size_bytes.to_be_bytes());
        fingerprint.update(blob.digest.hash.as_bytes());
        for chunk in forge_storage::split(&blob.bytes) {
            chunks.insert(Sha256::digest(chunk), chunk.len());
        }
    }
    Ok(Corpus {
        logical_bytes,
        unique_chunk_bytes: chunks.values().sum(),
        sha256: format!("{:x}", fingerprint.finalize()),
    })
}

fn checked_item(expected: &Blob, digest: Option<&Digest>, code: Option<i32>) -> Result<()> {
    // The routers omit the optional status for a successful item.
    // Digest, position and reply count are mandatory in both encodings.
    if digest != Some(&expected.digest) || code.is_some_and(|code| code != Code::Ok as i32) {
        return Err(format!(
            "item {}: unexpected digest or status {code:?}",
            expected.digest.hash
        )
        .into());
    }
    Ok(())
}

fn check_write(blobs: &[Blob], reply: BatchUpdateBlobsResponse) -> Result<()> {
    if reply.responses.len() != blobs.len() {
        return Err("unexpected write reply count".into());
    }
    for (expected, item) in blobs.iter().zip(reply.responses) {
        checked_item(expected, item.digest.as_ref(), item.status.map(|s| s.code))?;
    }
    Ok(())
}

fn check_read(blobs: &[Blob], reply: BatchReadBlobsResponse) -> Result<()> {
    if reply.responses.len() != blobs.len() {
        return Err("unexpected read reply count".into());
    }
    for (expected, item) in blobs.iter().zip(reply.responses) {
        checked_item(expected, item.digest.as_ref(), item.status.map(|s| s.code))?;
        if item.compressor != 0 || item.data != expected.bytes {
            return Err(format!(
                "item {}: incorrect read bytes or compressor",
                expected.digest.hash
            )
            .into());
        }
    }
    Ok(())
}

async fn call<A, B>(channel: &Channel, path: &'static str, request: A) -> Result<B>
where
    A: prost::Message + Send + Sync + 'static,
    B: prost::Message + Default + Send + Sync + 'static,
{
    strict::unary(channel.clone(), path, request, MAX_MESSAGE)
        .await
        .map_err(|err| {
            format!(
                "{path}: {:?}: {err} ({:?})",
                err.code(),
                err.protocol_reason()
            )
            .into()
        })
}

async fn presence(channel: &Channel, blobs: &[Blob], expect_absent: bool) -> Result<()> {
    let digests: Vec<_> = blobs.iter().map(|blob| blob.digest.clone()).collect();
    let reply: FindMissingBlobsResponse = call(
        channel,
        FIND,
        FindMissingBlobsRequest {
            blob_digests: digests.clone(),
            digest_function: SHA256,
            ..Default::default()
        },
    )
    .await?;
    let expected = if expect_absent {
        digests.as_slice()
    } else {
        &[]
    };
    if reply.missing_blob_digests != expected {
        return Err("fixture presence disagrees with the requested phase".into());
    }
    Ok(())
}

async fn write(channel: &Channel, batch: &[Blob]) -> Result<()> {
    let request = BatchUpdateBlobsRequest {
        requests: batch
            .iter()
            .map(|blob| batch_update_blobs_request::Request {
                digest: Some(blob.digest.clone()),
                data: blob.bytes.clone(),
                compressor: 0,
            })
            .collect(),
        digest_function: SHA256,
        ..Default::default()
    };
    check_write(batch, call(channel, UPDATE, request).await?)
}

async fn read(channel: &Channel, batch: &[Blob]) -> Result<()> {
    let request = BatchReadBlobsRequest {
        digests: batch.iter().map(|blob| blob.digest.clone()).collect(),
        digest_function: SHA256,
        ..Default::default()
    };
    check_read(batch, call(channel, READ, request).await?)
}

async fn run(port: u16, phase: Phase) -> Result<()> {
    let blobs = corpus();
    let corpus = describe(&blobs)?;
    let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?;
    let channel = timeout(RPC, endpoint.connect()).await??;
    let (sample, passes) = match phase {
        Phase::Duplicate => (&blobs[..WIDTH], 1),
        Phase::Reads => (blobs.as_slice(), READ_PASSES),
        _ => (blobs.as_slice(), 1),
    };
    let writes = matches!(phase, Phase::Seed | Phase::Duplicate);
    if writes {
        presence(&channel, sample, phase == Phase::Seed).await?;
    }
    let start = Instant::now();
    for _ in 0..passes {
        for batch in sample.chunks(WIDTH) {
            if writes {
                write(&channel, batch).await?;
            } else {
                read(&channel, batch).await?;
            }
        }
    }
    let elapsed_us = start.elapsed().as_micros();
    let payload_bytes = sample.iter().map(|blob| blob.bytes.len()).sum::<usize>() * passes;
    println!(
        "{}",
        json!({
            "schema": "forge-replica-cost-v1",
            "phase": phase.name(),
            "corpus_sha256": corpus.sha256,
            "corpus_objects": blobs.len(),
            "corpus_logical_bytes": corpus.logical_bytes,
            "modeled_unique_chunk_bytes_one_group": corpus.unique_chunk_bytes,
            "acknowledged_items": sample.len() * passes,
            "verified_read_bytes": if writes { 0 } else { payload_bytes },
            "submitted_write_bytes": if writes { payload_bytes } else { 0 },
            "calls": sample.len().div_ceil(WIDTH) * passes,
            "preflight_calls": usize::from(writes),
            "passes": passes,
            "elapsed_us": elapsed_us,
        })
    );
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let (Some(port), Some(phase), None) = (args.next(), args.next(), args.next()) else {
        return Err(USAGE.into());
    };
    let port: u16 = port.parse()?;
    if port == 0 {
        return Err(USAGE.into());
    }
    timeout(RUN, run(port, Phase::parse(&phase)?)).await?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corpus_is_fixed_unique_bounded_and_has_shared_chunks() {
        let blobs = corpus();
        let description = describe(&blobs).unwrap();
        assert_eq!(blobs.len(), 64);
        assert_eq!(description.logical_bytes, 20 << 20);
        assert_eq!(
            blobs[..4]
                .iter()
                .map(|blob| blob.bytes.len())
                .sum::<usize>(),
            1280 << 10
        );
        assert_eq!(description.unique_chunk_bytes, 20_129_963);
        assert_eq!(
            description.sha256,
            "570d8cab3d955266c03b7066831ee1e98d38b6e550cb1a444946ca9462e03182"
        );
    }

    #[test]
    fn read_requires_exact_payload_and_no_item_error() {
        let blobs = corpus();
        let blob = &blobs[0];
        let mut item = api::batch_read_blobs_response::Response {
            digest: Some(blob.digest.clone()),
            status: Some(Default::default()),
            data: blob.bytes.clone().into(),
            ..Default::default()
        };
        let check = |item| {
            check_read(
                &blobs[..1],
                BatchReadBlobsResponse {
                    responses: vec![item],
                },
            )
        };
        assert!(check(item.clone()).is_ok());
        let mut corrupted = blob.bytes.clone();
        corrupted[0] ^= 1;
        item.data = corrupted.into();
        assert!(check(item.clone()).is_err());
        item.data = blob.bytes.clone().into();
        item.status = None;
        assert!(check(item.clone()).is_ok());
        item.status.get_or_insert_default().code = Code::Unavailable as i32;
        assert!(check(item.clone()).is_err());
        item.status = None;
        item.digest = None;
        assert!(check(item).is_err());
    }

    #[test]
    fn write_checks_every_confirmation() {
        let blobs = corpus();
        let mut reply = BatchUpdateBlobsResponse {
            responses: blobs[..2]
                .iter()
                .map(|blob| api::batch_update_blobs_response::Response {
                    digest: Some(blob.digest.clone()),
                    ..Default::default()
                })
                .collect(),
        };
        reply.responses[0].status = Some(Default::default());
        let check = |r| check_write(&blobs[..2], r);
        assert!(check(reply.clone()).is_ok());
        reply.responses.swap(0, 1);
        assert!(check(reply.clone()).is_err());
        reply.responses.swap(0, 1);
        reply.responses[1].status.get_or_insert_default().code = Code::DataLoss as i32;
        assert!(check(reply.clone()).is_err());
        reply.responses.pop();
        assert!(check(reply).is_err());
    }
}

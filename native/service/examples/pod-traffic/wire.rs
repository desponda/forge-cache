//! Strict REAPI requests for the guest-load-v1 fixture.
use super::{BLOB_BYTES, Failure, Result, Timing};
use sha2::{Digest as _, Sha256};
use std::{future::Future, time::Duration};
use tokio::time::{Instant, timeout_at};
use tonic::{Code, Request, Response, Status, transport::Endpoint};

#[allow(dead_code, clippy::doc_lazy_continuation)] // Upstream generated API.
mod generated {
    tonic::include_proto!("api");
}

use api::{
    BatchReadBlobsRequest, BatchReadBlobsResponse, BatchUpdateBlobsRequest,
    BatchUpdateBlobsResponse, Digest, batch_update_blobs_request, compressor,
    content_addressable_storage_client::ContentAddressableStorageClient, digest_function,
};
use generated::{build::bazel::remote::execution::v2 as api, google::rpc};

pub(super) type Client = ContentAddressableStorageClient<tonic::transport::Channel>;
pub(super) const READ_BATCH: usize = 16;
const RPC_BUDGET: Duration = Duration::from_secs(1);
const MESSAGE_LIMIT: usize = (READ_BATCH + 1) * BLOB_BYTES;
const SHA256: i32 = digest_function::Value::Sha256 as i32;
const IDENTITY: i32 = compressor::Value::Identity as i32;

pub(super) struct Blob {
    pub(super) digest: Digest,
    data: Vec<u8>,
}

impl Blob {
    pub(super) fn at(index: u64) -> Self {
        // Compatibility with guest-load::Blob::generate. The seeded range is
        // supplied by the unmodified smoke workload, so both must agree.
        let mut data = vec![0; BLOB_BYTES];
        let (words, _) = data.as_chunks_mut::<8>();
        words[0] = index.to_le_bytes();
        let mut state = mix(index ^ 0x2ba3a77479e9b28d);
        for word in &mut words[1..] {
            state = state.wrapping_add(0x9e3779b97f4a7c15);
            *word = mix(state).to_le_bytes();
        }
        let hash = format!("{:x}", Sha256::digest(&data));
        Self {
            digest: Digest {
                hash,
                size_bytes: BLOB_BYTES as i64,
            },
            data,
        }
    }
}

fn mix(mut word: u64) -> u64 {
    word = (word ^ (word >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    word = (word ^ (word >> 27)).wrapping_mul(0x94d049bb133111eb);
    word ^ (word >> 31)
}

fn deadline(phase: Instant) -> Result<Instant> {
    let now = Instant::now();
    if now >= phase {
        return Err(Failure::Deadline);
    }
    Ok(phase.min(now + RPC_BUDGET))
}

pub(super) async fn connect(port: u16, phase: Instant) -> Result<Client> {
    let limit = deadline(phase)?;
    let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .map_err(|_| Failure::Integrity("invalid loopback endpoint"))?;
    let channel = timeout_at(limit, endpoint.connect())
        .await
        .map_err(|_| Failure::Deadline)?
        .map_err(|_| Failure::Outage(Code::Unavailable))?;
    on_time(
        limit,
        Ok(Client::new(channel)
            .max_decoding_message_size(MESSAGE_LIMIT)
            .max_encoding_message_size(MESSAGE_LIMIT)),
    )
}

fn grpc(code: Code) -> Failure {
    match code {
        Code::Unavailable | Code::DeadlineExceeded | Code::Cancelled => Failure::Outage(code),
        Code::ResourceExhausted => Failure::Pressure,
        other => Failure::Rpc(other),
    }
}

async fn call<T>(
    limit: Instant,
    response: impl Future<Output = std::result::Result<Response<T>, Status>>,
) -> Result<T> {
    timeout_at(limit, response)
        .await
        .map_err(|_| Failure::Deadline)?
        .map(Response::into_inner)
        .map_err(|status| grpc(status.code()))
}

fn on_time<T>(limit: Instant, result: Result<T>) -> Result<T> {
    // Never mask evidence of corruption with a deadline that also expired.
    if result.is_ok() && Instant::now() >= limit {
        return Err(Failure::Deadline);
    }
    result
}

fn check_status(status: Option<&rpc::Status>) -> Result<()> {
    let code = status.map_or(0, |status| status.code);
    if !(0..=16).contains(&code) {
        return Err(Failure::Integrity("invalid item status code"));
    }
    if code == 0 {
        return Ok(());
    }
    Err(grpc(Code::from_i32(code)))
}

pub(super) async fn upload(client: &mut Client, blob: Blob, phase: Instant) -> Result<Timing> {
    let limit = deadline(phase)?;
    let mut request = Request::new(BatchUpdateBlobsRequest {
        digest_function: SHA256,
        requests: vec![batch_update_blobs_request::Request {
            digest: Some(blob.digest.clone()),
            data: blob.data,
            compressor: IDENTITY,
        }],
        ..Default::default()
    });
    request.set_timeout(limit.saturating_duration_since(Instant::now()));
    let reply = call(limit, client.batch_update_blobs(request)).await?;
    upload_timing(&blob.digest, reply, limit)
}

fn upload_timing(
    expected: &Digest,
    reply: BatchUpdateBlobsResponse,
    limit: Instant,
) -> Result<Timing> {
    check_upload(expected, reply)?;
    // A validated acknowledgement remains evidence even when its deadline
    // expires. Only on-time writes may qualify as a foreground witness.
    Ok(if Instant::now() >= limit {
        Timing::Late
    } else {
        Timing::OnTime
    })
}

fn check_upload(expected: &Digest, reply: BatchUpdateBlobsResponse) -> Result<()> {
    let [item] = reply.responses.as_slice() else {
        return Err(Failure::Integrity("wrong update reply count"));
    };
    if item.digest.as_ref() != Some(expected) {
        return Err(Failure::Integrity("unexpected update digest"));
    }
    check_status(item.status.as_ref())
}

pub(super) async fn read(client: &mut Client, blobs: &[Blob], phase: Instant) -> Result<()> {
    let limit = deadline(phase)?;
    let mut request = Request::new(BatchReadBlobsRequest {
        digest_function: SHA256,
        digests: blobs.iter().map(|blob| blob.digest.clone()).collect(),
        ..Default::default()
    });
    request.set_timeout(limit.saturating_duration_since(Instant::now()));
    let reply = call(limit, client.batch_read_blobs(request)).await?;
    on_time(limit, check_read(blobs, reply))
}

fn check_read(blobs: &[Blob], reply: BatchReadBlobsResponse) -> Result<()> {
    if reply.responses.len() != blobs.len() {
        return Err(Failure::Integrity("wrong read reply count"));
    }
    let mut seen = 0u32;
    let mut transient = Ok(());
    for item in reply.responses {
        let index = blobs
            .iter()
            .position(|blob| item.digest.as_ref() == Some(&blob.digest))
            .ok_or(Failure::Integrity("unexpected read digest"))?;
        let bit = 1 << index;
        if seen & bit != 0 || item.compressor != IDENTITY {
            return Err(Failure::Integrity(
                "duplicate digest or unexpected read compressor",
            ));
        }
        seen |= bit;
        match check_status(item.status.as_ref()) {
            Ok(()) if item.data.as_ref() == blobs[index].data.as_slice() => (),
            Err(error) if error.is_transient() && item.data.is_empty() => {
                if transient.is_ok() || error.is_outage() {
                    transient = Err(error);
                }
            }
            _ => {
                return Err(Failure::Integrity(
                    "read returned wrong bytes or failed for an acknowledged digest",
                ));
            }
        }
    }
    transient
}

#[cfg(test)]
#[path = "wire_tests.rs"]
mod tests;

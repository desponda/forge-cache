//! Send one bounded batch to the selected large rebuild owner.

use super::{
    Frontend, RequestChannel, WaveKind, WriteItem, apply_write_replies, verified_batch_write,
};
use crate::api::{self, batch_update_blobs_request::Request as Put};
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use tokio::time::Instant;
use tonic::{Code, Status};

pub(in crate::frontend::cluster) const MAX_ITEMS: usize = 16;
pub(in crate::frontend::cluster) const MAX_BYTES: usize = 1 << 20;

pub(in crate::frontend::cluster) struct Prepared {
    channel: RequestChannel,
    request: api::BatchUpdateBlobsRequest,
    until: Instant,
}

#[cfg(test)]
mod tests;

/// Take the unary slot first. The worker must recheck its claim before
/// using the returned channel. Dropping an unissued batch releases the slot.
pub(in crate::frontend::cluster) async fn prepare(
    peer: &Frontend,
    items: Vec<([u8; 32], Bytes)>,
    until: Instant,
) -> Result<Prepared, Status> {
    let id = peer
        .replica
        .as_ref()
        .and_then(|header| header.to_str().ok())
        .and_then(|pin| pin.strip_prefix("large-v1."))
        .and_then(|pin| crate::parse_hash(pin).ok());
    if id.is_none_or(|id| id == [0; 32]) {
        return Err(Status::failed_precondition(
            "rebuild batch requires a typed large owner pin",
        ));
    }

    check_deadline(until)?;
    let request = batch_request(items)?;
    let permit = WaveKind::AdmittedUnary(until)
        .reserve(&peer.unary, "owner unary queue full")
        .await?;
    check_deadline(until)?;
    Ok(Prepared {
        channel: peer.dispatch(permit)?,
        request,
        until,
    })
}

#[cfg(test)]
async fn send(peer: &Frontend, items: &[([u8; 32], Bytes)], until: Instant) -> Result<(), Status> {
    prepare(peer, items.to_vec(), until).await?.dispatch().await
}

impl Prepared {
    /// The first await issues the single request. A failed batch can have
    /// committed a subset, so it must never be retried as scalar writes.
    pub(in crate::frontend::cluster) async fn dispatch(self) -> Result<(), Status> {
        let Self {
            channel,
            request,
            until,
        } = self;
        let positions: Vec<_> = (0..request.requests.len()).collect();
        let mut responses: Vec<_> = request
            .requests
            .iter()
            .map(|item| WriteItem {
                digest: item.digest.clone(),
                status: None,
            })
            .collect();
        check_deadline(until)?;
        let reply = verified_batch_write(channel, request, until).await?;
        apply_write_replies(&positions, &mut responses, reply.responses, true)?;
        if let Some(error) = responses.into_iter().find_map(|item| item.status) {
            return Err(Status::new(Code::from_i32(error.code), error.message));
        }
        check_deadline(until)
    }
}

fn batch_request(items: Vec<([u8; 32], Bytes)>) -> Result<api::BatchUpdateBlobsRequest, Status> {
    if !(1..=MAX_ITEMS).contains(&items.len()) {
        return Err(Status::invalid_argument(
            "rebuild batch requires 1 to 16 items",
        ));
    }
    let mut requests = Vec::with_capacity(items.len());
    let mut remaining = MAX_BYTES;
    let mut keys = Vec::with_capacity(items.len());
    for (key, data) in items {
        if data.is_empty() || keys.contains(&key) {
            return Err(Status::invalid_argument(
                "rebuild batch items must be nonempty and distinct",
            ));
        }
        remaining = remaining
            .checked_sub(data.len())
            .ok_or_else(|| Status::invalid_argument("rebuild batch exceeds 1 MiB"))?;
        keys.push(key);
        let hash = Sha256::digest(&data);
        if hash[..] != key[..] {
            return Err(Status::data_loss("rebuild batch payload digest mismatch"));
        }
        requests.push(Put {
            digest: Some(api::Digest {
                hash: format!("{hash:x}"),
                size_bytes: data.len() as i64,
            }),
            data: Vec::from(data),
            compressor: 0,
        });
    }
    Ok(api::BatchUpdateBlobsRequest {
        requests,
        digest_function: 1,
        ..Default::default()
    })
}

fn check_deadline(until: Instant) -> Result<(), Status> {
    if Instant::now() >= until {
        return Err(Status::deadline_exceeded("rebuild batch write timed out"));
    }
    Ok(())
}

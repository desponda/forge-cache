//! Deadline-bounded background repair through one authenticated scratch file.

use super::{CopyFailure, Frontend, blob_name, check_peer};
use crate::frontend::{
    cluster::{
        members::check_large_repair_pin,
        stream::{payload_peer_timeout, replay_fetch, replay_upload},
    },
    spool_lease::SpoolLease,
};
use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT};
use std::sync::Arc;
use tokio::{sync::OwnedSemaphorePermit, time::Instant};
use tonic::{Code, Status};

// Both buffered and streamed tickets in a large catalog depend on the
// same typed owner identities. Confirm a refusal after releasing the
// transfer and scratch, without retrying any read or mutation.
pub(in crate::frontend::cluster) async fn copy_catalog(
    peers: &[Frontend; 3],
    key: [u8; 32],
    size: u64,
    permit: OwnedSemaphorePermit,
    lease: &SpoolLease,
    first: usize,
    compact: bool,
) -> Result<usize, CopyFailure> {
    let mut result = if size > OBJECT_LIMIT as u64 {
        copy_verified(peers, key, size, permit, lease, first, compact).await
    } else {
        // Spool-backed authorities always verify the returned bytes.
        super::copy_verified(peers, key, size, permit, false, first).await
    };
    if let Err(failure) = &mut result {
        crate::frontend::cluster::members::confirm_repair_refusal(
            &peers[failure.member],
            &mut failure.status,
        )
        .await;
    }
    result
}

pub(in crate::frontend::cluster) async fn copy_verified(
    peers: &[Frontend; 3],
    key: [u8; 32],
    size: u64,
    permit: OwnedSemaphorePermit,
    lease: &SpoolLease,
    first: usize,
    compact: bool,
) -> Result<usize, CopyFailure> {
    let order =
        std::array::from_fn::<_, 3, _>(|offset| (first % peers.len() + offset) % peers.len());
    if size <= OBJECT_LIMIT as u64 || size > LARGE_OBJECT_LIMIT as u64 {
        return Err(CopyFailure {
            member: order[0],
            status: Status::invalid_argument("blob outside the streamed repair size range"),
        });
    }

    // Refuse a disconnected or mismatched owner before fetching payload.
    // The probes establish identity and profile. The reads below establish
    // presence, absence and verified bytes for this exact object.
    for member in order {
        check_large_repair_pin(&peers[member])
            .await
            .map_err(|status| CopyFailure { member, status })?;
    }

    let transfer = Arc::new(permit);
    let deadline = || Instant::now() + payload_peer_timeout(size);
    let mut spool = None;
    let mut missing = [false; 3];
    for member in order {
        let peer = &peers[member];
        // A receipt can replace a presence check only after we hold all
        // source bytes in a sealed, digest-verified file. The upload below
        // always replays that file, including for a second missing owner.
        let result = if spool.is_some() {
            check_peer(peer, key, size, compact).await
        } else {
            replay_fetch::fetch(
                peer,
                key,
                size,
                lease,
                transfer.clone(),
                deadline(),
                replay_fetch::Purpose::Growth,
            )
            .await
            .map(|file| spool = Some(file))
        };
        match result {
            Ok(()) => {}
            Err(status) if status.code() == Code::NotFound => missing[member] = true,
            Err(status) => return Err(CopyFailure { member, status }),
        }
    }
    let spool = spool.ok_or_else(|| CopyFailure {
        member: order[0],
        status: Status::not_found("no healthy large replica"),
    })?;

    // No write is dispatched until all three reads have either verified
    // cleanly or given an exact miss. A later failed write or readback
    // leaves the ticket pending and already durable copies safe to retry.
    let name = format!("uploads/repair/{}", blob_name(key, size));
    let mut copies = 0;
    for member in order {
        if !missing[member] {
            continue;
        }
        let peer = &peers[member];
        let failed = |status| CopyFailure { member, status };
        let slot = peer.upload_slot().map_err(failed)?;
        let channel = peer.dispatch(slot).map_err(failed)?;
        replay_upload::send(channel, &name, spool.clone(), transfer.clone(), deadline())
            .await
            .map_err(failed)?;
        check_peer(peer, key, size, compact).await.map_err(failed)?;
        copies += 1;
    }
    Ok(copies)
}

#[cfg(test)]
mod tests;

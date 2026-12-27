//! Rebuild one receipt on the selected large triple using a verified survivor.

use crate::frontend::{
    Frontend,
    cluster::stream::{blob_name, check_peer, payload_peer_timeout, replay_fetch, replay_upload},
    spool_lease::SpoolLease,
};
use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::OwnedSemaphorePermit,
    time::{Instant, timeout_at},
};
use tonic::{Code, Status};

pub(super) mod probe;

#[cfg(all(test, target_os = "linux"))]
mod tests;

pub(super) fn validate_pins(peers: &[Frontend; 3]) -> Result<(), Status> {
    let mut ids = [[0; 32]; 3];
    let bad_pin =
        || Status::failed_precondition("large rebuild requires distinct typed owner pins");
    for (member, peer) in peers.iter().enumerate() {
        let raw = peer
            .replica
            .as_ref()
            .and_then(|header| header.to_str().ok())
            .and_then(|pin| pin.strip_prefix("large-v1."))
            .ok_or_else(bad_pin)?;
        let id = crate::parse_hash(raw).map_err(|_| bad_pin())?;
        if id == [0; 32] || ids[..member].contains(&id) {
            return Err(bad_pin());
        }
        ids[member] = id;
    }
    Ok(())
}

/// The caller rechecks the selected CONFIG and worker claim before dispatch,
/// checks typed capabilities and supplies its dedicated one-file lease.
/// A successful return counts newly replayed copies, after verification of
/// every member. This helper makes no catalog or repair-ticket changes.
pub(super) async fn copy(
    peers: &[Frontend; 3],
    candidate: usize,
    key: [u8; 32],
    size: u64,
    permit: OwnedSemaphorePermit,
    lease: &SpoolLease,
) -> Result<usize, Status> {
    if candidate >= peers.len() || !(1..=LARGE_OBJECT_LIMIT as u64).contains(&size) {
        return Err(Status::invalid_argument(
            "invalid large rebuild slot or size",
        ));
    }
    validate_pins(peers)?;

    // Three initial probes, at most two writes and one verification
    // budget per write. Contention never extends these budgets.
    let peer_budget = payload_peer_timeout(size);
    let until = Instant::now() + 7 * peer_budget;
    let deadline = || until.min(Instant::now() + peer_budget);
    let expired = || Status::deadline_exceeded("large rebuild object timed out");
    let transfer = Arc::new(permit);
    let restored = timeout_at(until, async {
        let survivors = [(candidate + 1) % 3, (candidate + 2) % 3];
        let mut missing = [false; 3];
        let mut source = None;
        for member in survivors {
            let peer = &peers[member];
            let result = if source.is_some() {
                check_peer(peer, key, size, false).await
            } else {
                // The dedicated lease has no foreground arrivals to reserve
                // space for. Fail fast rather than wait for scratch.
                replay_fetch::fetch(
                    peer,
                    key,
                    size,
                    lease,
                    transfer.clone(),
                    deadline(),
                    replay_fetch::Purpose::Foreground,
                )
                .await
                .map(|spool| source = Some(spool))
            };
            missing[member] = exact_miss(result)?;
        }

        // Even a populated candidate cannot replace the survivor evidence.
        let spool =
            source.ok_or_else(|| Status::not_found("no verified large rebuild survivor"))?;
        missing[candidate] = exact_miss(check_peer(&peers[candidate], key, size, false).await)?;

        // All three peers have either verified bytes or an exact miss.
        // Restore a missing survivor first so the candidate is never needed
        // as a source. An existing corrupt copy is an error, never a write.
        let name = format!("uploads/rebuild/{}", blob_name(key, size));
        let mut restored = 0;
        for member in survivors.into_iter().chain([candidate]) {
            if !missing[member] {
                continue;
            }
            let peer = &peers[member];
            let channel = peer.dispatch(peer.upload_slot()?)?;
            match replay_upload::send(channel, &name, spool.clone(), transfer.clone(), deadline())
                .await
            {
                Ok(()) => {
                    check_peer(peer, key, size, false).await?;
                    restored += 1;
                }
                Err(error)
                    if size > OBJECT_LIMIT as u64
                        && error.code() == Code::ResourceExhausted
                        && error.message() == crate::bytestream::STAGING_BUSY =>
                {
                    // Both routers may already be repairing the same digest.
                    // A refusal earns no credit. Only a fresh complete read
                    // from this exact pin can substitute for our own copy.
                    timeout_at(deadline(), verify_concurrent_copy(peer, key, size, error))
                        .await
                        .map_err(|_| {
                            Status::deadline_exceeded("concurrent repair verification timed out")
                        })??;
                }
                Err(error) => return Err(error),
            }
        }
        Ok::<_, Status>(restored)
    })
    .await
    .map_err(|_| expired())??;
    if Instant::now() >= until {
        return Err(expired());
    }
    Ok(restored)
}

async fn verify_concurrent_copy(
    peer: &Frontend,
    key: [u8; 32],
    size: u64,
    refused: Status,
) -> Result<(), Status> {
    // Six probes at most, sharing the normal eight-second readback.
    // Repeat only clean absence. Never replay the write or trust presence.
    for delay in [100, 200, 400, 800, 1600, 3200] {
        tokio::time::sleep(Duration::from_millis(delay)).await;
        if !exact_miss(check_peer(peer, key, size, false).await)? {
            return Ok(());
        }
    }
    Err(refused)
}

fn exact_miss(result: Result<(), Status>) -> Result<bool, Status> {
    match result {
        Ok(()) => Ok(false),
        // The whole-stream readers turn a NotFound after payload evidence
        // into DataLoss, so only an initial absence authorizes a write.
        Err(status) if status.code() == Code::NotFound => Ok(true),
        Err(status) => Err(status),
    }
}

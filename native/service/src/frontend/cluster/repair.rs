//! Explicit one-digest maintenance. Ordinary reads never schedule writes.
use super::stream::{blob_name, check_peer, read_peer, write_peer};
use crate::bytestream::transfer;
use crate::frontend::{Frontend, stream::Upload};
use forge_service::store::OBJECT_LIMIT;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::{Code, Status};

mod large;
pub(super) use large::{copy_catalog as copy_large_catalog, copy_verified as copy_large_verified};

pub(super) async fn repair(
    peers: &[Frontend; 3],
    key: [u8; 32],
    size: u64,
) -> Result<usize, Status> {
    let first = &peers[0];
    let permit = transfer(&first.transfers, &first.transfer_waiters).await?;
    copy_verified(peers, key, size, permit, false, 0)
        .await
        .map_err(|failure| failure.status)
}

/// Reserve one buffer only when at least one more slot is available.
/// An atomic pair acquisition avoids racing a foreground arrival between
/// a capacity check and an acquire. Never join the foreground wait queue.
pub(super) fn background_permit(slots: &Arc<Semaphore>) -> Option<OwnedSemaphorePermit> {
    let mut pair = slots.clone().try_acquire_many_owned(2).ok()?;
    pair.split(1)
}

// A failed member is only an ordering hint for the next background attempt.
// It is never a proof of absence, success or identity.
pub(super) struct CopyFailure {
    pub(super) member: usize,
    pub(super) status: Status,
}

pub(super) async fn copy_verified(
    peers: &[Frontend; 3],
    key: [u8; 32],
    size: u64,
    permit: OwnedSemaphorePermit,
    local_verify: bool,
    first: usize,
) -> Result<usize, CopyFailure> {
    if size > OBJECT_LIMIT as u64 {
        return Err(CopyFailure {
            member: first,
            status: Status::invalid_argument("blob exceeds owner limit"),
        });
    }
    let mut source = None;
    let mut missing = Vec::new();
    let mut bytes = Vec::with_capacity(size as usize);

    // Finish validation before dispatching any write. A transport failure
    // or corrupt copy must be investigated separately from absent data.
    for offset in 0..peers.len() {
        let member = (first + offset) % peers.len();
        let peer = &peers[member];
        // A receipt can confirm a replica but can never supply bytes.
        // Stream through the first complete source even in local mode.
        let result = if source.is_some() {
            check_peer(peer, key, size, local_verify).await
        } else {
            read_peer(peer, key, size, &mut bytes).await
        };
        match result {
            Ok(()) if source.is_none() => source = Some(std::mem::take(&mut bytes)),
            Ok(()) => {}
            Err(error) if error.code() == Code::NotFound => missing.push(member),
            Err(status) => return Err(CopyFailure { member, status }),
        }
    }
    let payload = Arc::new(Upload {
        bytes: source.ok_or_else(|| CopyFailure {
            member: first,
            status: Status::not_found("no healthy replica"),
        })?,
        _transfer: permit,
    });
    let name = format!("uploads/repair/{}", blob_name(key, size));
    for &member in &missing {
        let peer = &peers[member];
        let failed = |status| CopyFailure { member, status };
        write_peer(peer, name.clone(), &payload)
            .await
            .map_err(failed)?;
        check_peer(peer, key, size, local_verify)
            .await
            .map_err(failed)?;
    }
    Ok(missing.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repair_never_uses_the_last_slot_or_waits_for_a_transfer() {
        for used in 0..=4 {
            let slots = Arc::new(Semaphore::new(4));
            let active = slots.try_acquire_many(used).unwrap();
            let repair = background_permit(&slots);
            assert_eq!(repair.is_some(), used <= 2);
            let remaining = 4 - used as usize - usize::from(repair.is_some());
            assert_eq!(slots.available_permits(), remaining);
            if repair.is_some() {
                let _foreground = slots.try_acquire().unwrap();
            }
            drop(repair);
            drop(active);
            assert_eq!(slots.available_permits(), 4);
        }
    }
}

//! Explicit one-digest maintenance. Ordinary reads never schedule writes.
use super::stream::{blob_name, read_peer, write_peer};
use crate::bytestream::transfer;
use crate::frontend::{Frontend, stream::Upload};
use forge_service::store::OBJECT_LIMIT;
use std::sync::Arc;
use tonic::{Code, Status};

pub(super) async fn repair(peers: &[Frontend], key: [u8; 32], size: u64) -> Result<usize, Status> {
    let [first, _, _] = peers else {
        return Err(Status::invalid_argument("expected three replicas"));
    };
    if size > OBJECT_LIMIT as u64 {
        return Err(Status::invalid_argument("blob exceeds owner limit"));
    }
    let permit = transfer(&first.transfers, &first.transfer_waiters).await?;
    let _scratch = transfer(&first.transfers, &first.transfer_waiters).await?;
    let mut source = None;
    let mut missing = Vec::new();
    let mut bytes = Vec::with_capacity(size as usize);

    // Finish validation before dispatching any write. A transport failure
    // or corrupt copy must be investigated separately from absent data.
    for peer in peers {
        match read_peer(peer, key, size, &mut bytes).await {
            Ok(()) if source.is_none() => {
                source = Some(std::mem::replace(
                    &mut bytes,
                    Vec::with_capacity(size as usize),
                ));
            }
            Ok(()) => {}
            Err(error) if error.code() == Code::NotFound => missing.push(peer),
            Err(error) => return Err(error),
        }
    }
    let payload = Arc::new(Upload {
        bytes: source.ok_or_else(|| Status::not_found("no healthy replica"))?,
        _transfer: permit,
    });
    let name = format!("uploads/repair/{}", blob_name(key, size));
    for peer in &missing {
        write_peer(peer, name.clone(), &payload).await?;
        read_peer(peer, key, size, &mut bytes).await?;
    }
    Ok(missing.len())
}

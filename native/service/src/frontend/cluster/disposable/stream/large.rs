//! Replay a fully verified large object from its pinned route.
use super::{Frontend, OwnedSemaphorePermit, ReadRange, ReadResponse};
use crate::frontend::{
    cluster::stream::{payload_peer_timeout, replay_fetch, replay_response},
    spool_lease::SpoolLease,
};
use std::sync::Arc;
use tokio::time::Instant;
use tonic::{Code, Response, Status, codegen::BoxStream};

pub(super) async fn read<'a>(
    primary: &'a Frontend,
    alternatives: impl IntoIterator<Item = &'a Frontend>,
    range: ReadRange,
    permit: OwnedSemaphorePermit,
    lease: &SpoolLease,
    until: Instant,
) -> Result<Response<BoxStream<ReadResponse>>, Status> {
    let transfer = Arc::new(permit);
    let peer_deadline = until.min(Instant::now() + payload_peer_timeout(range.size));
    let retain = range.start..range.end;
    let fetch = |peer| {
        replay_fetch::disposable_foreground(
            peer,
            ReadRange { ..range },
            lease,
            transfer.clone(),
            peer_deadline,
        )
    };
    // Strict replay turns post-opening NotFound into DataLoss. An opening
    // miss has already released its scratch reservation when it returns.
    let mut payload = fetch(primary).await;
    for peer in alternatives {
        if !matches!(&payload, Err(error) if error.code() == Code::NotFound) {
            break;
        }
        payload = fetch(peer).await;
    }
    let output = match payload? {
        replay_fetch::ReadPayload::Spooled(spool) => {
            replay_response::stream(spool, retain, transfer, until)
        }
        replay_fetch::ReadPayload::Buffered(bytes) => {
            replay_response::buffered(bytes, retain.start, transfer, until)
        }
    };
    Ok(Response::new(output))
}

#[cfg(all(test, target_os = "linux"))]
mod tests;

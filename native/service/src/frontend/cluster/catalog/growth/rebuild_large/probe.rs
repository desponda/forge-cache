//! Read-only inspection of one small receipt in the selected large triple.

#[cfg(test)]
mod tests;

use super::exact_miss;
use crate::frontend::{
    Frontend,
    cluster::stream::{check_peer, payload_peer_timeout, read_peer},
};
use prost::bytes::Bytes;
use tokio::time::{Instant, timeout_at};
use tonic::Status;

#[derive(Debug)]
pub(in crate::frontend::cluster::catalog::growth) enum Probe {
    Complete,
    MissingCandidate(Bytes),
    MissingSurvivor,
}

/// The caller owns the worker and placement fences and validates the
/// three distinct large owner pins before dispatch.
pub(in crate::frontend::cluster::catalog::growth) async fn inspect(
    peers: &[Frontend; 3],
    candidate: usize,
    key: [u8; 32],
    size: u64,
) -> Result<Probe, Status> {
    if candidate >= peers.len() || !(1..=1 << 20).contains(&size) {
        return Err(Status::invalid_argument(
            "invalid small rebuild slot or size",
        ));
    }

    let deadline = Instant::now() + 3 * payload_peer_timeout(size);
    let expired = || Status::deadline_exceeded("small rebuild probe timed out");
    let probe = timeout_at(deadline, async {
        let first = &peers[(candidate + 1) % peers.len()];
        let second = &peers[(candidate + 2) % peers.len()];
        let mut bytes = Vec::with_capacity(size as usize);
        if exact_miss(read_peer(first, key, size, &mut bytes).await)?
            || exact_miss(check_peer(second, key, size, false).await)?
        {
            // Leave survivor repair to the scalar copy path. The candidate
            // has no authority to supply payload for either survivor.
            return Ok(Probe::MissingSurvivor);
        }

        if exact_miss(check_peer(&peers[candidate], key, size, false).await)? {
            return Ok(Probe::MissingCandidate(Bytes::from(bytes)));
        }
        Ok::<_, Status>(Probe::Complete)
    })
    .await
    .map_err(|_| expired())??;
    if Instant::now() >= deadline {
        return Err(expired());
    }
    Ok(probe)
}

//! One parallel triple per operation kind across the entire router. The
//! primary uses its normal body budget. Two extra permits stay attached to
//! outbound requests even if the client cancels before HTTP/2 finishes.
use super::{Cluster, availability::transient};
use crate::frontend::RequestChannel;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::Status;

pub(super) enum WaveKind {
    Upload,
    Lookup,
}

struct Budget {
    wave: Semaphore,
    extra: Arc<Semaphore>,
}

impl Default for Budget {
    fn default() -> Self {
        Self {
            wave: Semaphore::new(1),
            extra: Arc::new(Semaphore::new(2)),
        }
    }
}

#[derive(Default)]
pub(super) struct Waves {
    upload: Budget,
    lookup: Budget,
}

// None is an intentional omission, never a successful reply. Resolve errors
// in membership order independent of scheduling, with hard failures first.
fn decide<T>(
    tolerate_one: bool,
    replies: [Option<Result<T, Status>>; 3],
) -> Result<[Option<T>; 3], Status> {
    let mut values = [None, None, None];
    let mut failed = 0;
    let mut first = None;
    for (i, reply) in replies.into_iter().enumerate() {
        match reply {
            Some(Ok(value)) => values[i] = Some(value),
            Some(Err(error)) if !transient(&error) => {
                return Err(error);
            }
            Some(Err(error)) => {
                failed += 1;
                first.get_or_insert(error);
            }
            None => failed += 1,
        }
    }
    if failed > usize::from(tolerate_one) {
        return Err(first.unwrap_or_else(|| Status::unavailable("mirror reply omitted")));
    }
    Ok(values)
}

impl Cluster {
    pub(super) async fn mirror_wave<T>(
        &self,
        group: usize,
        kind: WaveKind,
        call: impl AsyncFn(RequestChannel) -> Result<T, Status>,
    ) -> Result<[Option<T>; 3], Status> {
        let peers = &self.shards[group];
        let (common, busy) = match kind {
            WaveKind::Lookup => (&peers[0].unary, "owner unary queue full"),
            WaveKind::Upload => (&peers[0].upload_bodies, "owner upload queue full"),
        };
        let parallel = self.waves.as_ref().and_then(|pools| {
            let budget = match kind {
                WaveKind::Lookup => &pools.lookup,
                WaveKind::Upload => &pools.upload,
            };
            // Reserve before dispatch. Cancellation can leave older HTTP/2
            // bodies holding spare permits beyond the life of their wave.
            let wave = budget.wave.try_acquire().ok()?;
            let mut extra = budget.extra.clone().try_acquire_many_owned(2).ok()?;
            let second = extra.split(1)?;
            Some((wave, second, extra))
        });
        let Some((_wave, second, third)) = parallel else {
            let mut skipped = false;
            let mut result = [None, None, None];
            for (member, peer) in peers.iter().enumerate() {
                let send = async { call(peer.request_channel(common, busy)?).await };
                result[member] = self.mirror(group, member, &mut skipped, send).await?;
            }
            return Ok(result);
        };
        let first = common
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted(busy))?;
        let omit = if self.tolerate_one {
            (0..3).find(|&member| self.rotation.cooling(group, member))
        } else {
            None
        };
        let send = async |member: usize, slot: OwnedSemaphorePermit| {
            if Some(member) == omit {
                if let Some(metrics) = self.mirror_metrics(group) {
                    metrics.peers[member].skipped_calls.add(1);
                }
                return None;
            }
            let result = match peers[member].dispatch(slot) {
                Ok(channel) => call(channel).await,
                Err(error) => Err(error),
            };
            if let Err(error) = &result {
                self.observe_failure(group, member, error);
            }
            Some(result)
        };
        // No detached tasks, no splicing partial results, no retries.
        let (a, b, c) = tokio::join!(send(0, first), send(1, second), send(2, third));
        decide(self.tolerate_one, [a, b, c])
    }
}

#[cfg(test)]
mod tests;

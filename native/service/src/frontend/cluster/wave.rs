//! One parallel wave per operation kind across the entire router. The
//! primary uses its normal body budget. Extra permits stay attached to
//! outbound requests even if the client cancels before HTTP/2 finishes.
use super::{Cluster, availability::mirror_outage};
use crate::frontend::{Frontend, RequestChannel};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::Status;

#[cfg(test)]
mod disconnect_tests;

#[derive(Clone, Copy)]
pub(super) enum WaveKind {
    Upload,
    Lookup,
    AdmittedUnary(tokio::time::Instant),
}

impl WaveKind {
    pub(super) async fn reserve(
        self,
        pool: &Arc<Semaphore>,
        busy: &'static str,
    ) -> Result<OwnedSemaphorePermit, Status> {
        if let Ok(slot) = pool.clone().try_acquire_owned() {
            return Ok(slot);
        }
        // Only already-admitted unary requests wait. All groups and
        // members share one deadline, including the serial fallback.
        let Self::AdmittedUnary(deadline) = self else {
            return Err(Status::resource_exhausted(busy));
        };
        let permit = tokio::time::timeout_at(deadline, pool.clone().acquire_owned())
            .await
            .map_err(|_| Status::resource_exhausted(busy))?
            .map_err(|_| Status::unavailable("owner unary queue closed"))?;
        // A delayed poll can see both the timer and a newly granted permit
        // ready. Only the immediate attempt above may bypass the cutoff.
        if tokio::time::Instant::now() >= deadline {
            return Err(Status::resource_exhausted(busy));
        }
        Ok(permit)
    }

    async fn reserve_member(self, peer: &Frontend) -> Result<OwnedSemaphorePermit, Status> {
        match self {
            Self::Upload => peer.upload_slot(),
            Self::Lookup | Self::AdmittedUnary(_) => {
                self.reserve(&peer.unary, "owner unary queue full").await
            }
        }
    }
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

pub(super) struct Waves {
    upload: Budget,
    lookup: Budget,
    sibling: Arc<Semaphore>,
}

impl Default for Waves {
    fn default() -> Self {
        Self {
            upload: Budget::default(),
            lookup: Budget::default(),
            sibling: Arc::new(Semaphore::new(3)),
        }
    }
}

pub(super) type Slots = [OwnedSemaphorePermit; 3];

pub(super) struct Pair<'a> {
    _wave: tokio::sync::SemaphorePermit<'a>,
    pub(super) first: Slots,
    pub(super) second: Slots,
}

impl Waves {
    pub(super) fn read_pair(&self) -> Option<tokio::sync::SemaphorePermit<'_>> {
        self.lookup.wave.try_acquire().ok()
    }

    // All or nothing. If a cancelled call still holds any dedicated body
    // permits, the caller can use the original single-group scheduler.
    fn pair(&self, common: &Arc<Semaphore>) -> Option<Pair<'_>> {
        let wave = self.lookup.wave.try_acquire().ok()?;
        let mut extra = self.lookup.extra.clone().try_acquire_many_owned(2).ok()?;
        let mut sibling = self.sibling.clone().try_acquire_many_owned(3).ok()?;
        Some(Pair {
            _wave: wave,
            first: [
                common.clone().try_acquire_owned().ok()?,
                extra.split(1)?,
                extra,
            ],
            second: [sibling.split(1)?, sibling.split(1)?, sibling],
        })
    }
}

// None is an intentional omission, never a successful reply. Resolve errors
// in membership order independent of scheduling, with hard failures first.
fn decide<T>(
    tolerate_one: bool,
    replies: [Option<Result<T, Status>>; 3],
) -> Result<[Option<T>; 3], Status> {
    decide_with_policy(tolerate_one, false, replies)
}

fn decide_with_policy<T>(
    tolerate_one: bool,
    disconnect_only: bool,
    replies: [Option<Result<T, Status>>; 3],
) -> Result<[Option<T>; 3], Status> {
    let mut values = [None, None, None];
    let mut failed = 0;
    let mut first = None;
    let mut capacity = None;
    for (i, reply) in replies.into_iter().enumerate() {
        match reply {
            Some(Ok(value)) => values[i] = Some(value),
            // A saturated candidate may abort an append. It must never
            // mask a bad acknowledgement or identity mismatch elsewhere.
            Some(Err(error)) if error.code() == tonic::Code::ResourceExhausted => {
                capacity.get_or_insert(error);
            }
            Some(Err(error)) if !mirror_outage(&error, disconnect_only) => {
                return Err(error);
            }
            Some(Err(error)) => {
                failed += 1;
                // A separate refusal from the application or local
                // scheduler cannot be turned into a disconnect by a sibling.
                if first.as_ref().is_none_or(crate::frontend::disconnected) {
                    first = Some(error);
                }
            }
            None if disconnect_only => {
                return Err(Status::internal("large mirror member was not attempted"));
            }
            None => failed += 1,
        }
    }
    if let Some(error) = capacity {
        return Err(error);
    }
    if failed > usize::from(tolerate_one) {
        return Err(first.unwrap_or_else(|| Status::unavailable("mirror reply omitted")));
    }
    Ok(values)
}

impl Cluster {
    pub(super) fn lookup_pair(&self, group: usize) -> Option<Pair<'_>> {
        self.waves.as_ref()?.pair(&self.shards[group][0].unary)
    }

    pub(super) async fn mirror_wave<T>(
        &self,
        group: usize,
        kind: WaveKind,
        call: impl AsyncFn(RequestChannel) -> Result<T, Status>,
    ) -> Result<[Option<T>; 3], Status> {
        let peers = &self.shards[group];
        let parallel = self.waves.as_ref().and_then(|pools| {
            let budget = match kind {
                WaveKind::Lookup | WaveKind::AdmittedUnary(_) => &pools.lookup,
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
                let send =
                    async { call(peer.dispatch(kind.reserve_member(&peers[0]).await?)?).await };
                result[member] = self.mirror(group, member, &mut skipped, send).await?;
            }
            return Ok(result);
        };
        let first = kind.reserve_member(&peers[0]).await?;
        self.parallel_group(group, [first, second, third], call)
            .await
    }

    pub(super) async fn parallel_group<T>(
        &self,
        group: usize,
        [first, second, third]: Slots,
        call: impl AsyncFn(RequestChannel) -> Result<T, Status>,
    ) -> Result<[Option<T>; 3], Status> {
        let peers = &self.shards[group];
        let disconnect_only = self.mirror_requires_disconnect();
        let omit = if self.tolerate_one && !disconnect_only {
            self.masked_member(group)
                .or_else(|| (0..3).find(|&member| self.rotation.cooling(group, member)))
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
            let attempt = async { call(peers[member].dispatch(slot)?).await };
            Some(self.observe_mirror(group, member, attempt).await)
        };
        // No detached tasks, no splicing partial results, no retries.
        let (a, b, c) = tokio::join!(send(0, first), send(1, second), send(2, third));
        if disconnect_only {
            decide_with_policy(true, true, [a, b, c])
        } else {
            decide(self.tolerate_one, [a, b, c])
        }
    }
}

#[cfg(test)]
mod large_omission_tests;
#[cfg(test)]
mod tests;

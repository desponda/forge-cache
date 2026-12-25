//! Abandon staged proof and restore the exact predecessor as separate decisions.

use super::{Frontend, Result, Route, State, connect_owner, incoming, rotation};
use crate::{
    Backend, Store, api,
    frontend::{
        cluster::replacement::{PlacementLease, reopen_authority},
        completion,
    },
};
use forge_service::store::{ReplacementIntent, ReplacementPhase, ReplacementState};
use sha2::{Sha256, digest::Output};
use std::{
    io,
    sync::{Arc, RwLock, TryLockError, Weak},
    time::Duration,
};
use tokio::time::{Instant, sleep, timeout, timeout_at};
use tonic::Status;

const DRAIN: Duration = Duration::from_secs(35);
const PROBE: Duration = Duration::from_secs(3);

impl State {
    /// Invalidate successor proof before returning to masked-only writes.
    /// The coordinator separately closes and drains candidate egress.
    pub(super) async fn abort_replacement(
        &mut self,
        intent: ReplacementIntent,
    ) -> Result<Result<String>> {
        let current = self.router.snapshot();
        let (store, phase) = match inspect(&current, intent).await {
            Ok(exact) => exact,
            Err(error) => return Ok(Err(error)),
        };
        match phase {
            ReplacementPhase::Aborted => return Ok(restored(&current, intent)),
            ReplacementPhase::Copying
            | ReplacementPhase::Prepared
            | ReplacementPhase::Abandoned => {}
            _ => return Ok(Err("replacement cannot be abandoned in this phase".into())),
        }
        if let Err(error) = validate_mask(&current, intent) {
            return Ok(Err(error));
        }
        let lease = self
            .replacement_lease
            .clone()
            .ok_or("missing replacement placement lease")?;
        // A prior route from installing the bridge can still have work.
        // Keep its tracking entry until it drains.
        let until = Instant::now() + DRAIN;
        if let Err(error) = drain(&self.retired, until).await {
            return Ok(Err(error));
        }
        if let Some(bridge) = &current.cluster.staging {
            if !bridge.abandon_replacement() {
                return Ok(Err("replacement publication already won".into()));
            }
            if let Err(error) = bridge.drain_mutations(until).await {
                return Ok(Err(error.into()));
            }
        }
        let base = self.base.clone();
        if let Err(error) = persist(store, move |db| {
            predecessor(&lease, &base, intent, false)?;
            let row = db.abandon_replacement(intent, intent.plan.current)?;
            if row.phase != ReplacementPhase::Abandoned {
                return Err("replacement did not enter the abandoned phase".into());
            }
            Ok(())
        })
        .await?
        {
            return Ok(Err(error));
        }

        if current.cluster.staging.is_some() {
            let mut masked = current.as_ref().clone();
            masked.cluster.staging = None;
            self.retired = Arc::downgrade(&self.router.swap(Arc::new(masked)));
        }
        drop(current);
        if let Err(error) = drain(&self.retired, until).await {
            // Abandoned is durable. An exact retry rechecks the same drain.
            return Ok(Err(error));
        }
        Ok(Ok(report(intent, "abandoned")))
    }

    /// The coordinator must first fence and drain the candidate endpoint.
    /// Confirm the original pin on the unchanged listener and both survivors
    /// before electing restoration. Keep the original action pin and receipt.
    pub(super) async fn restore_replacement(
        &mut self,
        intent: ReplacementIntent,
    ) -> Result<Result<String>> {
        let current = self.router.snapshot();
        let (store, phase) = match inspect(&current, intent).await {
            Ok(exact) => exact,
            Err(error) => return Ok(Err(error)),
        };
        if phase == ReplacementPhase::Aborted {
            return Ok(restored(&current, intent));
        }
        if !matches!(
            phase,
            ReplacementPhase::Abandoned | ReplacementPhase::Restoring
        ) || current.cluster.staging.is_some()
        {
            return Ok(Err(
                "abandon the replacement before restoring the original owner".into(),
            ));
        }
        let (group, slot) = match validate_mask(&current, intent) {
            Ok(indices) => indices,
            Err(error) => return Ok(Err(error)),
        };
        if let Err(error) = drain(&self.retired, Instant::now() + DRAIN).await {
            return Ok(Err(error));
        }
        let lease = self
            .replacement_lease
            .clone()
            .ok_or("missing replacement placement lease")?;
        let members = lease.load(&self.base)?;
        let restored_pin = super::follower_pin(&self.root, self.port, true, members.members())?;
        let follower_header = restored_pin.parse()?;
        let mut fresh = current.as_ref().clone();
        fresh.follower_pin = Some(restored_pin);
        let mut shards = fresh.cluster.shards.as_ref().clone();
        shards[group][slot].owner = match connect_owner(intent.plan.port) {
            Ok(owner) => owner,
            Err(error) => return Ok(Err(error)),
        };
        if let Err(error) = confirm_triple(&shards[group]).await {
            return Ok(Err(error));
        }
        fresh.cluster.rotation = Arc::new(rotation::Rotation::new(shards.len()));
        fresh.cluster.shards = Arc::new(shards);

        let base = self.base.clone();
        if let Err(error) = persist(store, move |db| {
            predecessor(&lease, &base, intent, phase == ReplacementPhase::Restoring)?;
            let row = db.resolve_abandoned_replacement(intent, intent.plan.current)?;
            if row.phase != ReplacementPhase::Restoring {
                return Err("replacement did not enter the restoring phase".into());
            }
            lease.restore_predecessor(&base, db, intent)?;
            let canonical = lease.load(&base)?;
            if canonical.intent().is_some()
                || reopen_authority(db, &canonical, &base, true, true)?.is_some()
                || exact_phase(db.replacement_state()?, intent) != Some(ReplacementPhase::Aborted)
            {
                return Err("strict restoration did not finalize the exact predecessor".into());
            }
            Ok(())
        })
        .await?
        {
            return Ok(Err(error));
        }
        self.retired = Arc::downgrade(&self.router.swap(Arc::new(fresh)));
        self.admission.replace_follower_pin(Some(follower_header));
        self.replacement_lease = None;
        Ok(Ok(report(intent, "restored")))
    }
}

type SharedStore = Arc<RwLock<Backend>>;

fn exact_phase(state: ReplacementState, intent: ReplacementIntent) -> Option<ReplacementPhase> {
    state
        .active
        .or(state.last)
        .filter(|row| row.intent == intent)
        .map(|row| row.phase)
}

async fn inspect(
    route: &Route,
    intent: ReplacementIntent,
) -> Result<(SharedStore, ReplacementPhase)> {
    if route.generation != intent.plan.current.0
        || route.fingerprint != format!("{:x}", Output::<Sha256>::from(intent.plan.current.1))
    {
        return Err("replacement predecessor differs from serving receipt".into());
    }
    let cache = route.cluster.local_actions()?;
    let phase = cache
        .run(move |store| {
            super::audit::read(store, |db| {
                let invalid =
                    || Status::failed_precondition("unknown or conflicting replacement intent");
                if db.placement_receipt().map_err(crate::storage_error)?
                    != Some(intent.plan.current)
                {
                    return Err(invalid());
                }
                exact_phase(
                    db.replacement_state().map_err(crate::storage_error)?,
                    intent,
                )
                .ok_or_else(invalid)
            })
        })
        .await?
        .into_inner();
    Ok((cache.store.clone(), phase))
}

pub(super) fn validate_mask(route: &Route, intent: ReplacementIntent) -> Result<(usize, usize)> {
    let group = usize::from(intent.plan.group);
    let slot = usize::from(intent.plan.slot);
    let peers = route
        .cluster
        .shards
        .get(group)
        .ok_or("replacement group outside serving route")?;
    if !route.cluster.tolerate_one
        || slot >= peers.len()
        || peers
            .iter()
            .zip(&intent.plan.members)
            .enumerate()
            .any(|(at, (peer, id))| {
                peer.owner.is_masked() != (at == slot)
                    || peer.replica.as_ref() != Some(&incoming::member_header(id))
            })
    {
        return Err("serving route differs from masked replacement predecessor".into());
    }
    Ok((group, slot))
}

fn restored(route: &Route, intent: ReplacementIntent) -> Result<String> {
    let peers = route
        .cluster
        .shards
        .get(usize::from(intent.plan.group))
        .ok_or("restored group outside serving route")?;
    if route.cluster.staging.is_some()
        || peers.iter().zip(&intent.plan.members).any(|(peer, id)| {
            peer.owner.is_masked() || peer.replica.as_ref() != Some(&incoming::member_header(id))
        })
    {
        return Err("restored receipt differs from serving route".into());
    }
    Ok(report(intent, "restored"))
}

fn report(intent: ReplacementIntent, state: &str) -> String {
    format!(
        "operation={} generation={} state={state}",
        intent.id, intent.plan.current.0
    )
}

fn predecessor(
    lease: &PlacementLease,
    base: &[super::Ports],
    intent: ReplacementIntent,
    canonical_allowed: bool,
) -> Result<()> {
    let snapshot = lease.load(base)?;
    let plan = intent.plan;
    if snapshot
        .members()
        .replacement_plan(base, plan.group, plan.slot, plan.candidate)?
        != plan
        || snapshot.intent() != Some(intent) && !(canonical_allowed && snapshot.intent().is_none())
    {
        return Err("replacement membership is no longer the exact predecessor".into());
    }
    Ok(())
}

async fn persist(
    store: SharedStore,
    change: impl FnOnce(&mut Store) -> Result<()> + Send + 'static,
) -> Result<Result<()>> {
    let applied = tokio::task::spawn_blocking(move || -> io::Result<bool> {
        let mut guard = match store.try_write() {
            Ok(guard) => guard,
            Err(TryLockError::WouldBlock) => return Ok(false),
            Err(TryLockError::Poisoned(_)) => {
                return Err(io::Error::other("action store unavailable"));
            }
        };
        let Backend::Standard(db) = &mut *guard else {
            return Err(io::Error::other("replacement requires standard storage"));
        };
        change(db).map_err(|error| io::Error::other(error.to_string()))?;
        Ok(true)
    })
    .await??;
    if applied {
        Ok(Ok(()))
    } else {
        Ok(Err("action store busy, retry replacement operation".into()))
    }
}

pub(super) async fn drain(previous: &Weak<Route>, until: Instant) -> Result<()> {
    timeout_at(until, async {
        while previous.strong_count() != 0 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .map_err(|_| "previous replacement route is still draining".into())
}

async fn confirm_triple(peers: &[Frontend; 3]) -> Result<()> {
    let [left, middle, right] = peers;
    timeout(PROBE, async {
        tokio::try_join!(confirm(left), confirm(middle), confirm(right))?;
        Ok(())
    })
    .await
    .map_err(|_| Status::deadline_exceeded("original triple confirmation timed out"))?
}

async fn confirm(peer: &Frontend) -> Result<()> {
    let invalid = || Status::failed_precondition("original pinned standard owner did not confirm");
    let pin = peer.replica.as_ref().ok_or_else(invalid)?;
    let mut grpc = tonic::client::Grpc::new(peer.unary_channel()?).max_decoding_message_size(4096);
    grpc.ready()
        .await
        .map_err(|_| Status::unavailable("original owner unavailable"))?;
    let reply = grpc.server_streaming(
        tonic::Request::new(api::GetCapabilitiesRequest::default()),
        hyper::http::uri::PathAndQuery::from_static(
            "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities",
        ),
        tonic_prost::ProstCodec::<api::GetCapabilitiesRequest, api::ServerCapabilities>::default(),
    ).await?;
    let pins = reply.metadata().get_all(incoming::REPLICA);
    let mut pins = pins.iter();
    if pins.next().map(|value| value.as_encoded_bytes()) != Some(pin.as_bytes())
        || pins.next().is_some()
    {
        return Err(invalid().into());
    }
    let mut body = completion::body(reply)?;
    let caps = body
        .message()
        .await?
        .and_then(|reply| reply.cache_capabilities)
        .ok_or_else(invalid)?;
    if caps.max_cas_blob_size_bytes != forge_service::store::OBJECT_LIMIT as i64
        || !caps.digest_functions.contains(&1)
        || body.message().await?.is_some()
        || completion::finish(&mut body)
            .await?
            .contains_key(incoming::REPLICA)
    {
        return Err(invalid().into());
    }
    Ok(())
}

#[cfg(test)]
mod tests;

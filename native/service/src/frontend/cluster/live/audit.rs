//! Final closure check while the live write bridge still protects new actions.

use super::super::{Cluster, reconcile, stream};
use crate::{
    Backend,
    action_record::Edge,
    actions::{OutputProfile, stored_dependencies_with_profile},
    storage_error,
};
use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT, Store};
use std::{
    collections::{HashSet, VecDeque},
    error::Error,
    sync::RwLock,
    time::Duration,
};
use tokio::time::timeout;
use tonic::Status;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Clone, Copy)]
enum Profile {
    Standard { local_verify: bool },
    Large,
}

impl Profile {
    fn for_target(target: &Cluster) -> std::result::Result<Self, Status> {
        if target.action_output_profile() == OutputProfile::Standard {
            return Ok(Self::Standard {
                local_verify: target.local_verify,
            });
        }
        if target.tolerate_one
            || target.local_verify
            || target.early_fallback
            || target.debt.is_some()
        {
            return Err(Status::failed_precondition(
                "large live action audit requires strict streaming verification",
            ));
        }
        Ok(Self::Large)
    }

    fn dependencies(self, bytes: &[u8]) -> std::io::Result<Vec<Edge>> {
        let outputs = match self {
            Self::Standard { .. } => OutputProfile::Standard,
            Self::Large => OutputProfile::Large,
        };
        stored_dependencies_with_profile(bytes, outputs)
    }
}

/// Check the action rows visible during a bounded keyset walk. Call after
/// draining old-route handlers and before publication, with the bridge still
/// admitting only actions whose dependencies it verified on the next route.
/// New rows behind the cursor and replacements of audited rows rely on that
/// admission rule. Neither the index snapshot nor the store lock spans an
/// owner RPC.
pub(super) async fn verify(target: &Cluster) -> Result<u64> {
    walk(target, None, &|| Ok(())).await
}

pub(in crate::frontend::cluster) async fn verify_group(
    target: &Cluster,
    group: usize,
    advanced: &impl Fn() -> Result<()>,
) -> Result<u64> {
    walk(target, Some(group), advanced).await
}

async fn walk(
    target: &Cluster,
    group: Option<usize>,
    advanced: &impl Fn() -> Result<()>,
) -> Result<u64> {
    let actions = target.local_actions()?;
    let profile = Profile::for_target(target)?;
    let mut after = None;
    let mut checked = 0u64;
    // Dedicated pinned owners do not evict during the walk. Remember only
    // successful full-triple checks, local to this one target and attempt.
    // Exact keys avoid re-reading and pacing two large dependencies on
    // every action when their digest prefixes coincide. Bound both the
    // membership index and its FIFO to a single walk.
    const REMEMBER: usize = 4096;
    let mut verified = HashSet::with_capacity(REMEMBER);
    let mut order = VecDeque::with_capacity(REMEMBER);

    loop {
        let page = actions
            .run(move |backend| {
                read(backend, |store| {
                    store.action_page_after(after).map_err(storage_error)
                })
            })
            .await?
            .into_inner();
        if page.more && page.entries.is_empty() {
            return Err(
                Status::data_loss("live action audit returned an empty nonterminal page").into(),
            );
        }
        for entry in page.entries {
            let key = (entry.digest, entry.size);
            let dependencies = actions
                .run(move |backend| {
                    let bytes = read(backend, |store| {
                        store
                            .get_action(key.0, key.1)
                            .map_err(storage_error)?
                            .ok_or_else(|| {
                                Status::data_loss("listed action disappeared during live growth")
                            })
                    })?;
                    profile.dependencies(&bytes).map_err(storage_error)
                })
                .await?
                .into_inner();
            let proof = async {
                for (digest, size) in dependencies {
                    if group.is_some_and(|group| target.shard(&digest) != group) {
                        continue;
                    }
                    let dependency = (digest, size);
                    if !verified.contains(&dependency) {
                        verify_dependency(target, profile, digest, size).await?;
                        advanced()?;
                        if order.len() == REMEMBER {
                            verified.remove(&order.pop_front().expect("nonempty audit FIFO"));
                        }
                        verified.insert(dependency);
                        order.push_back(dependency);
                    }
                }
                Ok::<_, Box<dyn Error>>(())
            };
            if matches!(profile, Profile::Large) {
                // At 32 MiB/s the three-copy pacing charge for the full
                // 192 MiB closure is 18 seconds, before owner readback.
                timeout(Duration::from_secs(45), proof)
                    .await
                    .map_err(|_| {
                        Status::deadline_exceeded("large action audit proof timed out")
                    })??;
            } else {
                proof.await?;
            }
            if after.is_some_and(|cursor| key <= cursor) {
                return Err(Status::data_loss("live action audit cursor did not advance").into());
            }
            advanced()?;
            after = Some(key);
            checked = checked
                .checked_add(1)
                .ok_or("live action audit count overflow")?;
        }
        if !page.more {
            return Ok(checked);
        }
    }
}

pub(in crate::frontend::cluster) fn read<T>(
    backend: &RwLock<Backend>,
    inspect: impl FnOnce(&Store) -> std::result::Result<T, Status>,
) -> std::result::Result<T, Status> {
    let guard = backend
        .try_read()
        .map_err(|_| Status::resource_exhausted("action store busy or unavailable"))?;
    let Backend::Standard(store) = &*guard else {
        return Err(Status::failed_precondition(
            "live action audit requires standard storage",
        ));
    };
    inspect(store)
}

async fn verify_dependency(
    target: &Cluster,
    profile: Profile,
    digest: [u8; 32],
    size: u64,
) -> Result<()> {
    let (limit, local_verify) = match profile {
        Profile::Standard { local_verify } => (OBJECT_LIMIT, local_verify),
        Profile::Large => (LARGE_OBJECT_LIMIT, false),
    };
    if size > limit as u64 {
        return Err(Status::data_loss("stored dependency exceeds owner limit").into());
    }
    let peers = &target.shards[target.shard(&digest)];
    if peers.iter().any(|peer| peer.replica.is_none()) {
        return Err(Status::failed_precondition("live action audit requires pinned owners").into());
    }
    if matches!(profile, Profile::Large)
        && peers.iter().any(|peer| {
            !peer
                .replica
                .as_ref()
                .is_some_and(|pin| pin.as_bytes().starts_with(b"large-v1."))
        })
    {
        return Err(Status::failed_precondition(
            "large live action audit requires large owner pins",
        )
        .into());
    }
    // Budget all three checks. Verify only, with no retained payload and no
    // degraded-write allowance, repair or cache of previously checked bytes.
    reconcile::pace(size * peers.len() as u64).await;
    let _permit = super::copy::reserve_audit(&target.transport().transfers).await?;
    for peer in peers {
        stream::check_peer(peer, digest, size, local_verify).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;

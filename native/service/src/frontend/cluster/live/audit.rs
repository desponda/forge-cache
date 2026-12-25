//! Final closure check while the live write bridge still protects new actions.

use super::super::{Cluster, reconcile, stream};
use crate::{Backend, actions::stored_dependencies, storage_error};
use forge_service::store::{OBJECT_LIMIT, Store};
use std::{error::Error, sync::RwLock};
use tonic::Status;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

/// Check the action rows visible during a bounded keyset walk. Call after
/// draining old-route handlers and before publication, with the bridge still
/// admitting only actions whose dependencies it verified on the next route.
/// New rows behind the cursor and replacements of audited rows rely on that
/// admission rule. Neither the index snapshot nor the store lock spans an
/// owner RPC.
pub(super) async fn verify(target: &Cluster) -> Result<u64> {
    walk(target, None).await
}

pub(in crate::frontend::cluster) async fn verify_group(
    target: &Cluster,
    group: usize,
) -> Result<u64> {
    walk(target, Some(group)).await
}

async fn walk(target: &Cluster, group: Option<usize>) -> Result<u64> {
    let actions = target.local_actions()?;
    let mut after = None;
    let mut checked = 0u64;
    // Dedicated pinned owners do not evict during the walk. Remember only
    // successful full-triple checks, local to this one target and attempt.
    // A collision replaces the slot and can only cause a repeat check.
    let mut verified = vec![None; 4096];

    loop {
        let page = actions
            .run(move |backend| {
                read(backend, |store| {
                    store.action_page_after(after).map_err(storage_error)
                })
            })
            .await?
            .into_inner();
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
                    stored_dependencies(&bytes).map_err(storage_error)
                })
                .await?
                .into_inner();
            for (digest, size) in dependencies {
                if group.is_some_and(|group| target.shard(&digest) != group) {
                    continue;
                }
                let index =
                    usize::from(u16::from_le_bytes([digest[0], digest[1]])) % verified.len();
                if verified[index] != Some((digest, size)) {
                    verify_dependency(target, digest, size).await?;
                    verified[index] = Some((digest, size));
                }
            }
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

async fn verify_dependency(target: &Cluster, digest: [u8; 32], size: u64) -> Result<()> {
    if size > OBJECT_LIMIT as u64 {
        return Err(Status::data_loss("stored dependency exceeds owner limit").into());
    }
    let peers = &target.shards[target.shard(&digest)];
    if peers.iter().any(|peer| peer.replica.is_none()) {
        return Err(Status::failed_precondition("live action audit requires pinned owners").into());
    }
    // Budget all three checks. Verify only, with no retained payload and no
    // degraded-write allowance, repair or cache of previously checked bytes.
    reconcile::pace(size * peers.len() as u64).await;
    let _permit = super::copy::reserve_audit(&target.transport().transfers).await?;
    for peer in peers {
        stream::check_peer(peer, digest, size, target.local_verify).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;

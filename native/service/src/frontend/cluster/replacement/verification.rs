//! Baseline closure proof under the drained replacement write bridge.

use super::{Key, Result, copy::copy_closure_page};
use crate::{
    frontend::cluster::{Cluster, Placement, live::audit, reconcile, repair},
    incoming::member_header,
    storage_error,
};
use forge_service::store::{RepairSnapshot, ReplacementPlan};
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};
use tonic::{Code, Status};

#[derive(Debug, Default, PartialEq, Eq)]
pub(in crate::frontend::cluster) struct Verification {
    pub(in crate::frontend::cluster) scanned: u64,
    pub(in crate::frontend::cluster) objects: u64,
    pub(in crate::frontend::cluster) candidate_copies: u64,
    pub(in crate::frontend::cluster) candidate_bytes: u64,
    pub(in crate::frontend::cluster) survivor_copies: u64,
    pub(in crate::frontend::cluster) debt: u64,
    pub(in crate::frontend::cluster) debt_copies: u64,
    pub(in crate::frontend::cluster) actions: u64,
}

/// Hold the placement fence and keep the bridge active for this entire walk.
/// Supply the original masked view, the strict successor sharing its action
/// store and survivor channels, and the placement history of that authority.
/// Old-route handlers and repair retirement must already be drained. Bridge
/// admission covers new objects, debt and action rows behind our cursors.
///
/// The coordinator can cancel by dropping this future. Copy acknowledgements
/// already made durable can be checked on retry. Debt stays in the ledger.
pub(in crate::frontend::cluster) async fn verify(
    source: &Cluster,
    target: &Cluster,
    plan: &ReplacementPlan,
    previous: &[Placement],
    until: Instant,
) -> Result<Verification> {
    if Instant::now() >= until {
        return Err(Status::deadline_exceeded("replacement verification timed out").into());
    }
    timeout_at(until, walk(source, target, plan, previous))
        .await
        .map_err(|_| Status::deadline_exceeded("replacement verification timed out"))?
}

async fn walk(
    source: &Cluster,
    target: &Cluster,
    plan: &ReplacementPlan,
    previous: &[Placement],
) -> Result<Verification> {
    let group = usize::from(plan.group);
    let slot = usize::from(plan.slot);
    let invalid =
        || Status::failed_precondition("replacement verification requires matching routes");
    let old = source.shards.get(group).ok_or_else(invalid)?;
    let next = target.shards.get(group).ok_or_else(invalid)?;
    let candidate = next.get(slot).ok_or_else(invalid)?;
    let actions = source.local_actions()?;
    if !source.tolerate_one
        || target.tolerate_one
        || source.shards.len() != target.shards.len()
        || source.placement.weights() != target.placement.weights()
        || source.placement.buckets() != target.placement.buckets()
        || !Arc::ptr_eq(&actions.store, &target.local_actions()?.store)
        || !old[slot].owner.is_masked()
        || old[slot].replica.as_ref() != Some(&member_header(&plan.members[slot]))
        || next.iter().any(|peer| peer.owner.is_masked())
    {
        return Err(invalid().into());
    }
    let [left, right] = match slot {
        0 => [1, 2],
        1 => [0, 2],
        _ => [0, 1],
    };
    for member in [left, right] {
        if !Arc::ptr_eq(&old[member].owner, &next[member].owner)
            || old[member].replica != next[member].replica
        {
            return Err(invalid().into());
        }
    }
    let survivors = [&next[left], &next[right]];
    // The union, debt and action walks all share the foreground budget.
    if !Arc::ptr_eq(&source.transport().transfers, &survivors[0].transfers)
        || !Arc::ptr_eq(&target.transport().transfers, &survivors[0].transfers)
    {
        return Err(invalid().into());
    }
    let mut verified = Verification::default();
    let mut after = None;
    loop {
        let page = copy_closure_page(
            plan,
            &source.placement,
            previous,
            survivors,
            candidate,
            after,
        )
        .await?;
        verified.scanned += page.scanned as u64;
        verified.objects += page.verified as u64;
        verified.candidate_copies += page.copied as u64;
        verified.candidate_bytes = verified
            .candidate_bytes
            .checked_add(page.copied_bytes)
            .ok_or("replacement candidate byte count overflow")?;
        verified.survivor_copies += page.survivor_copies;
        let Some(frontier) = page.next else { break };
        if after.is_some_and(|key| frontier <= key) {
            return Err(Status::data_loss("replacement inventory cursor did not advance").into());
        }
        after = Some(frontier);
    }

    // The union is ordered by owner inventory and can omit a debt object if
    // neither survivor lists it. Walk the durable obligation keys directly.
    let mut after: Option<Key> = None;
    let mut scanned = 0u64;
    loop {
        let page = actions
            .run(move |backend| {
                audit::read(backend, |store| {
                    store.pending_repairs(after).map_err(storage_error)
                })
            })
            .await?
            .into_inner();
        if page.is_empty() {
            break;
        }
        for (key, size) in page {
            scanned += 1;
            if scanned > RepairSnapshot::CAPACITY || after.is_some_and(|prev| key <= prev) {
                return Err(Status::data_loss("invalid replacement debt scan").into());
            }
            after = Some(key);
            if source.shard(&key) != group {
                continue;
            }
            reconcile::pace(size * 7).await;
            let permit = repair::background_permit(&survivors[0].transfers).ok_or_else(|| {
                Status::resource_exhausted("replacement debt transfer budget exhausted")
            })?;
            let copies = repair::copy_verified(next, key, size, permit, false, left)
                .await
                .map_err(|failure| {
                    if failure.status.code() == Code::NotFound {
                        Status::data_loss("replacement debt lacks complete successor evidence")
                    } else {
                        failure.status
                    }
                })?;
            verified.debt += 1;
            verified.debt_copies += copies as u64;
        }
    }
    verified.actions = audit::verify_group(target, group).await?;
    Ok(verified)
}

#[cfg(all(test, not(feature = "guest-lab")))]
mod tests;

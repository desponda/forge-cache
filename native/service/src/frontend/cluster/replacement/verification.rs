//! Baseline closure proof under the drained replacement write bridge.

use super::{Key, Result, copy::copy_closure_page};
use crate::{
    frontend::cluster::{Cluster, Placement, live::audit, reconcile, repair},
    incoming::member_header,
    storage_error,
};
use forge_service::store::{RepairSnapshot, ReplacementPlan};
use std::{cell::Cell, sync::Arc, time::Duration};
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
    let deadline = Cell::new(until);
    let advanced = || {
        deadline.set(after_progress(deadline.get(), Instant::now())?);
        Ok(())
    };
    let walk = walk(source, target, plan, previous, &advanced);
    supervise(&deadline, walk).await
}

// A healthy walk can span hours. Keep a single timer and a single walk
// alive. Only a completed page, obligation, action or dependency can earn
// another window. Polls, queued work and failed checks never count.
pub(in crate::frontend::cluster) const IDLE: Duration = Duration::from_secs(120);

fn after_progress(current: Instant, now: Instant) -> Result<Instant> {
    if now >= current {
        return Err(
            Status::deadline_exceeded("replacement verification stopped making progress").into(),
        );
    }
    Ok(now + IDLE)
}

async fn supervise<T>(
    deadline: &Cell<Instant>,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    tokio::pin!(work);
    after_progress(deadline.get(), Instant::now())?;
    loop {
        let until = deadline.get();
        let result = timeout_at(until, &mut work).await;
        // A completed step can have extended the deadline while the old
        // timer slept. Never restart the walk, even in that case.
        after_progress(deadline.get(), Instant::now())?;
        if let Ok(result) = result {
            return result;
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn stalled_verification_expires_even_when_its_future_never_wakes() {
    let deadline = Cell::new(Instant::now() + Duration::from_millis(5));
    let err = supervise::<()>(&deadline, std::future::pending())
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<Status>().unwrap().code(),
        Code::DeadlineExceeded
    );
}

#[cfg(test)]
#[tokio::test]
async fn deadline_change_keeps_the_in_flight_walk() {
    let start = Instant::now();
    let deadline = Cell::new(start + Duration::from_millis(5));
    let completed = supervise(&deadline, async {
        deadline.set(after_progress(deadline.get(), start)?);
        tokio::time::sleep(Duration::from_millis(20)).await;
        Ok(42)
    })
    .await
    .unwrap();
    assert_eq!(completed, 42);
}

#[cfg(test)]
#[test]
fn steady_verified_progress_may_outlast_one_hour() {
    // Even without any IO, an already populated candidate used to time
    // out on the 1,029th full-size object and start again at the first.
    let start = Instant::now();
    let mut at = start;
    let mut deadline = start + IDLE;
    for _ in 0..515 {
        // One page of two 16 MiB objects at 7x byte pacing and 32 MiB/s.
        at += Duration::from_millis(7002);
        assert!(
            at < deadline,
            "a healthy page lost the entire verification window"
        );
        deadline = after_progress(deadline, at).unwrap();
    }
    assert!(at - start > Duration::from_secs(3600));
    assert!(after_progress(deadline, deadline).is_err());
}

async fn walk(
    source: &Cluster,
    target: &Cluster,
    plan: &ReplacementPlan,
    previous: &[Placement],
    advanced: &impl Fn() -> Result<()>,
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
        advanced()?;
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
            advanced()?;
            verified.debt += 1;
            verified.debt_copies += copies as u64;
        }
    }
    verified.actions = audit::verify_group(target, group, advanced).await?;
    Ok(verified)
}

#[cfg(all(test, not(feature = "guest-lab")))]
mod tests;

//! Join the durable intent to the canonical membership read under the placement lock.

use super::{AuthorityMembership, Members, Result};
use crate::{Store, frontend::cluster::Ports};
use forge_service::store::{
    ReplacementPhase, ReplacementPlan, ReplacementRecord, ReplacementRecovery,
};

impl Members {
    pub(in crate::frontend::cluster) fn replacement_plan(
        &self,
        base: &[Ports],
        group: u8,
        slot: u8,
        candidate: [u8; 32],
    ) -> Result<ReplacementPlan> {
        let groups = self.ports(base)?;
        let port = *groups
            .get(usize::from(group))
            .and_then(|ports| ports.get(usize::from(slot)))
            .ok_or("replacement slot outside membership")?;
        let start = usize::from(group) * 3;
        let current = (self.generation, self.fingerprint(base)?);
        let members = self.ids[start..start + 3]
            .try_into()
            .expect("validated member triple");
        let mut next = self.clone();
        next.generation = self
            .generation
            .checked_add(1)
            .ok_or("replacement generation exhausted")?;
        next.ids[start + usize::from(slot)] = candidate;
        if self.ids.contains(&candidate) {
            return Err("replacement candidate is already enrolled".into());
        }
        Ok(ReplacementPlan {
            current,
            next: (next.generation, next.fingerprint(base)?),
            group,
            slot,
            port,
            members,
            candidate,
        })
    }

    pub(super) fn replacement_receipt(
        &self,
        base: &[Ports],
        plan: ReplacementPlan,
    ) -> Result<(u64, [u8; 32])> {
        let published = (self.generation, self.fingerprint(base)?);
        let mut predecessor = self.clone();
        if published == plan.next {
            let at = usize::from(plan.group) * 3 + usize::from(plan.slot);
            if self.ids.get(at) != Some(&plan.candidate) {
                return Err("published replacement candidate differs from intent".into());
            }
            predecessor.generation = plan.current.0;
            predecessor.ids[at] = *plan
                .members
                .get(usize::from(plan.slot))
                .ok_or("replacement slot outside pinned triple")?;
        } else if published != plan.current {
            return Err("published membership differs from replacement intent".into());
        }
        if predecessor.replacement_plan(base, plan.group, plan.slot, plan.candidate)? != plan {
            return Err("replacement intent differs from the pinned member triple".into());
        }
        Ok(published)
    }
}

/// The caller loaded and synced this snapshot under the placement lease.
/// An envelope or an active intent requires the exclusive lease.
pub(in crate::frontend::cluster) fn reopen_authority(
    store: &mut Store,
    snapshot: &AuthorityMembership,
    base: &[Ports],
    strict: bool,
    replacement_profile: bool,
) -> Result<Option<ReplacementRecord>> {
    let state = store.replacement_state()?;
    let membership = snapshot.members();
    let envelope = snapshot.intent();
    if envelope.is_none() && state.active.is_none() {
        if strict {
            membership.require_receipt(base, store)?;
        } else {
            membership.accept(base, store)?;
        }
        return Ok(None);
    }
    if !strict || !replacement_profile {
        return Err(
            "mirror replacement requires strict reopen of a two-ack local authority with RAM and edge repair disabled".into(),
        );
    }
    if let Some(intent) = envelope {
        match state.active {
            Some(active) if active.intent == intent => (),
            Some(_) => {
                return Err("membership envelope differs from active replacement intent".into());
            }
            None => {
                // The envelope became durable before the redb commit. The
                // index checks the exact receipt, operation ID, and growth
                // exclusion before creating a record. Never replay a
                // terminal receipt into an active intent.
                if state.last.is_some_and(|last| last.intent.id >= intent.id)
                    || store.begin_replacement(intent)?.phase != ReplacementPhase::Copying
                {
                    return Err("membership envelope refers to a resolved replacement".into());
                }
            }
        }
        return match store.recover_replacement(intent.plan.current)? {
            Some(ReplacementRecovery::Masked(record)) => Ok(Some(record)),
            _ => Err("membership envelope did not recover a masked predecessor".into()),
        };
    }

    let active = state.active.ok_or("missing replacement intent")?;
    let receipt = membership.replacement_receipt(base, active.intent.plan)?;
    if active.phase == ReplacementPhase::Restoring && receipt == active.intent.plan.current {
        store.finish_restoring_replacement(active.intent, receipt)?;
        return Ok(None);
    }
    if receipt != active.intent.plan.next {
        return Err(
            "active replacement predecessor lacks the authority membership envelope".into(),
        );
    }
    match store.recover_replacement(receipt)? {
        Some(ReplacementRecovery::Published(_)) => Ok(None),
        _ => Err("replacement successor did not finalize during strict reopen".into()),
    }
}

#[cfg(test)]
mod tests;

//! Join the durable intent to the canonical membership read under the placement lock.

use super::{Members, Result};
use crate::{Store, frontend::cluster::Ports};
use forge_service::store::{ReplacementPlan, ReplacementRecord, ReplacementRecovery};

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

    fn replacement_receipt(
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

pub(in crate::frontend::cluster) fn reopen_authority(
    store: &mut Store,
    membership: &Members,
    base: &[Ports],
    strict: bool,
    replacement_profile: bool,
) -> Result<Option<ReplacementRecord>> {
    let Some(active) = store.replacement_state()?.active else {
        if strict {
            membership.require_receipt(base, store)?;
        } else {
            membership.accept(base, store)?;
        }
        return Ok(None);
    };
    if !strict || !replacement_profile {
        return Err(
            "mirror replacement requires strict reopen of a two-ack local authority with RAM and edge repair disabled".into(),
        );
    }
    let receipt = membership.replacement_receipt(base, active.intent.plan)?;
    match store.recover_replacement(receipt)? {
        Some(ReplacementRecovery::Published(_)) => Ok(None),
        Some(ReplacementRecovery::Masked(record)) => Ok(Some(record)),
        None => Err("mirror replacement disappeared during strict reopen".into()),
    }
}

#[cfg(test)]
mod tests;

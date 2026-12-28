//! Test-only bridge from a completed rolling replacement to enrollment.
use super::{
    core::{CompletedRotation, Digest, Owner, RotationGuard},
    *,
};

pub(crate) struct RotationIdentity {
    pub(crate) old: Owner,
    pub(crate) old_disk: Digest,
    pub(crate) replacement: Owner,
    pub(crate) replacement_disk: Digest,
    pub(crate) observation: Snapshot,
}

/// Implemented by the externally held provider guard. Success certifies
/// authorization, the durable fence/exclusions, and current disk and routes.
pub(crate) trait RotationCustody {
    fn verify_and_observe(
        &mut self,
        scope: Scope,
        before: Epoch,
        after: Epoch,
        slot: usize,
        old_route: (u16, Digest),
        replacement_route: (u16, Digest),
    ) -> TickResult<RotationIdentity>;
}

pub(crate) struct RotationSession<'a, P> {
    link: &'a Link,
    path: &'a Path,
    custody: &'a mut P,
    journal: Option<Journal>,
}

impl Link {
    pub(crate) fn rotation_session<'a, P: RotationCustody>(
        &'a self,
        journal: &'a Path,
        custody: &'a mut P,
    ) -> RotationSession<'a, P> {
        RotationSession {
            link: self,
            path: journal,
            custody,
            journal: None,
        }
    }
}

impl<P: RotationCustody> RotationGuard for RotationSession<'_, P> {
    fn completed_rotation(&mut self, current: &Mapping) -> TickResult<CompletedRotation> {
        if current.scope != self.link.scope {
            return Err(Error::Stale);
        }
        if self.journal.is_none() {
            let path = destination(path_text(self.path).map_err(rolling)?).map_err(rolling)?;
            self.journal = Some(Journal::open(path).map_err(rolling)?);
        }
        let journal = self.journal.as_ref().ok_or(Error::Unsafe)?;
        let terminal = terminal(self.link, journal).map_err(rolling)?;
        let before = terminal.before[0].epoch;
        let after = terminal.after[0].epoch;
        let expected = if current.epoch == before {
            &terminal.before[0].roster
        } else if current.epoch == after {
            &terminal.after[0].roster
        } else {
            return Err(Error::Stale);
        };
        if current.enrolled.len() != expected.len()
            || !current
                .enrolled
                .iter()
                .map(route)
                .eq(expected.iter().copied())
        {
            return Err(Error::Stale);
        }
        let slot = terminal.slot;
        let old_route = terminal.before[0].roster[slot];
        let replacement_route = terminal.after[0].roster[slot];
        let identity = self.custody.verify_and_observe(
            current.scope,
            before,
            after,
            slot,
            old_route,
            replacement_route,
        )?;
        let incumbent = if current.epoch == before {
            identity.old
        } else {
            identity.replacement
        };
        if identity.observation.pods.len() > core::MAX {
            return Err(Error::Capacity);
        }
        if identity.observation.scope != current.scope
            || identity.observation.actions != self.link.actions().map_err(rolling)?
            || route(&identity.old) != old_route
            || route(&identity.replacement) != replacement_route
            || current.enrolled[slot] != incumbent
            || identity.old_disk == [0; 32]
            || identity.replacement_disk == [0; 32]
            || identity.old_disk == identity.replacement_disk
        {
            return Err(Error::Unsafe);
        }
        Ok(CompletedRotation {
            scope: current.scope,
            before,
            after,
            slot,
            old: identity.old,
            replacement: identity.replacement,
            roots: terminal.after,
            observation: identity.observation,
        })
    }
}

fn route(owner: &Owner) -> (u16, Digest) {
    (owner.alias, owner.pin)
}

struct Terminal {
    before: [core::Receipt; 2],
    after: [core::Receipt; 2],
    slot: usize,
}

fn terminal(link: &Link, journal: &Journal) -> Result<Terminal> {
    let intent = Intent::decode_operation(&journal.read_intent()?, true)?;
    let slot = intent
        .replacement
        .as_ref()
        .ok_or("missing replacement")?
        .index;
    check_destination(&intent.roots, &journal.path)?;
    if intent.forge != link.forge
        || intent.map != link.map
        || intent.roots.len() != link.roots.len()
        || !link.roots.iter().all(|root| intent.roots.contains(root))
    {
        return Err("rotation journal does not match the enrollment paths".into());
    }
    let before = scoped_receipts(link.scope, &intent.before)?;
    for (i, row) in intent.before.iter().enumerate() {
        require_saved(journal, "before", i, &row.raw)?;
    }

    let service = Service {
        deadline: Instant::now() + Duration::from_secs(25),
    };
    let rows = service.statuses(&link.forge, &link.map, &intent.roots)?;
    let (phases, head) = classify_reconciliation(&intent, journal, &rows)?;
    if head.is_none() || phases != [Phase::Active; 2] {
        return Err("rotation is not active on both original roots".into());
    }
    let after = scoped_receipts(link.scope, &rows)?;
    for (i, row) in rows.iter().enumerate() {
        let mut prepared = row.info.clone();
        prepared["phase"] = json!("prepared");
        require_saved(journal, "prepared", i, format!("{prepared}\n").as_bytes())?;
        require_saved(journal, "active", i, &row.raw)?;
        require_saved(journal, "verified", i, &row.raw)?;
    }
    Ok(Terminal {
        before,
        after,
        slot,
    })
}

fn require_saved(journal: &Journal, phase: &str, index: usize, bytes: &[u8]) -> Result<()> {
    let name = evidence(phase, index);
    if !journal.matches_saved(&name, bytes, RECEIPT_LIMIT)? {
        return Err(format!("missing terminal rotation receipt {name}").into());
    }
    Ok(())
}

//! One immutable pair of routes per RPC. A commit can race an old upload.
//! Prepared and active edges can both read that upload on the old owner.
use super::{
    super::{Frontend, Placement, connect_owner, incoming},
    Result, Stage,
};
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, Ordering},
};

#[derive(Clone)]
pub(in super::super) struct Routes {
    pub(in super::super) owners: Arc<[Frontend]>,
    primary: Arc<Placement>,
    alternate: Option<Arc<Placement>>,
}

impl Routes {
    pub(in super::super) fn base(owners: Arc<[Frontend]>, primary: Arc<Placement>) -> Self {
        Self {
            owners,
            primary,
            alternate: None,
        }
    }

    pub(in super::super) fn dual(&self) -> bool {
        self.alternate.is_some()
    }

    pub(in super::super) fn index(&self, key: &[u8; 32]) -> usize {
        self.primary.route(key)
    }

    pub(in super::super) fn other(&self, key: &[u8; 32]) -> Option<usize> {
        let slot = self.alternate.as_ref()?.route(key);
        (slot != self.index(key)).then_some(slot)
    }

    pub(in super::super) fn primary(&self, key: &[u8; 32]) -> &Frontend {
        &self.owners[self.index(key)]
    }

    pub(in super::super) fn secondary(&self, key: &[u8; 32]) -> Option<&Frontend> {
        self.other(key).map(|slot| &self.owners[slot])
    }
}

pub(super) fn placement(base: &Placement, stage: &Stage) -> Result<Placement> {
    let mut final_map = base.append(1)?;
    for _ in 1..stage.added.len() {
        final_map = final_map.append(1)?;
    }
    Ok(final_map)
}

// Clone only the existing router's admission pools, never a fresh set per
// new destination. Command-line probes have their own bounded lifetime.
pub(super) fn added_owners(stage: &Stage, base: Option<&Frontend>) -> Result<Vec<Frontend>> {
    let mut peers = Vec::with_capacity(stage.added.len());
    for &(port, pin) in &stage.added {
        let owner = connect_owner(port)?;
        let mut peer = match base.or_else(|| peers.first()) {
            Some(first) => Frontend {
                owner,
                ..first.clone()
            },
            None => Frontend::new(owner, false),
        };
        let identity = incoming::member_header(&pin);
        peer.replica = Some(if stage.large {
            incoming::large_member_pin(&identity)
        } else {
            identity
        });
        peers.push(peer);
    }
    Ok(peers)
}

struct Expanded {
    stage: [u8; 32],
    prepared: Routes,
    active: Routes,
}

#[derive(Default)]
pub(in super::super) struct Switch {
    expanded: OnceLock<Expanded>,
    active: AtomicBool,
}

impl Switch {
    pub(super) fn install(&self, base: &Routes, stage: &Stage, port: u16) -> Result<()> {
        if stage.added.iter().any(|&(p, _)| p == port) {
            return Err("live edge and added owner share a port".into());
        }
        if let Some(seen) = self.expanded.get() {
            return if seen.stage == stage.id {
                Ok(())
            } else {
                Err("cannot replace a prepared live growth plan".into())
            };
        }
        let next = Arc::new(placement(&base.primary, stage)?);
        let mut owners = base.owners.to_vec();
        owners.extend(added_owners(stage, base.owners.first())?);
        let owners: Arc<[Frontend]> = owners.into();
        let prepared = Routes {
            owners: owners.clone(),
            primary: base.primary.clone(),
            alternate: Some(next.clone()),
        };
        let active = Routes {
            owners,
            primary: next,
            alternate: Some(base.primary.clone()),
        };
        self.expanded
            .set(Expanded {
                stage: stage.id,
                prepared,
                active,
            })
            .map_err(|_| "live growth already prepared".into())
    }

    pub(super) fn activate(&self, id: [u8; 32]) -> Result<()> {
        if self.expanded.get().is_none_or(|e| e.stage != id) {
            return Err("unprepared live growth activation".into());
        }
        self.active.store(true, Ordering::Release);
        Ok(())
    }

    pub(in super::super) fn routes(&self) -> Option<Routes> {
        let expanded = self.expanded.get()?;
        Some(if self.active.load(Ordering::Acquire) {
            expanded.active.clone()
        } else {
            expanded.prepared.clone()
        })
    }
}

//! One immutable view per RPC. A commit can race an old upload.
//! Prepared and active edges can both read that upload on the old owner.
use super::{
    super::{Frontend, Placement, connect_owner, incoming},
    Result, Stage,
    paths::Paths,
};
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, Ordering},
};

#[derive(Clone)]
pub(in super::super) struct Routes {
    pub(in super::super) owners: Arc<[Frontend]>,
    pub(super) paths: Paths,
    // A candidate can receive reads from lagging prepared peers before
    // the local operator authorizes publication to the replacement.
    pub(in super::super) blocked_write: Option<usize>,
}

impl Routes {
    pub(in super::super) fn base(owners: Arc<[Frontend]>, primary: Arc<Placement>) -> Self {
        Self {
            owners,
            paths: Paths::initial(primary),
            blocked_write: None,
        }
    }

    pub(in super::super) fn expanded(&self) -> bool {
        self.paths.expanded()
    }

    pub(in super::super) fn index(&self, key: &[u8; 32]) -> usize {
        self.paths.index(key)
    }

    pub(in super::super) fn other_slots(
        &self,
        key: &[u8; 32],
    ) -> impl Iterator<Item = usize> + use<> {
        self.paths.alternatives(key)
    }

    pub(in super::super) fn same_sources(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.owners, &other.owners) && self.paths.same_map(&other.paths)
    }

    // A wide append can drop an earlier home without changing any pin.
    // An ordinal still in the roster need not be a source for this bucket.
    pub(in super::super) fn covers_sources(&self, earlier: &Self, key: &[u8; 32]) -> bool {
        std::iter::once(earlier.index(key))
            .chain(earlier.other_slots(key))
            .all(|slot| self.covers_slot(earlier, key, slot))
    }

    pub(in super::super) fn covers_slot(
        &self,
        earlier: &Self,
        key: &[u8; 32],
        slot: usize,
    ) -> bool {
        (self.index(key) == slot || self.other_slots(key).any(|s| s == slot))
            && self.owners[slot].replica == earlier.owners[slot].replica
    }

    pub(in super::super) fn primary(&self, key: &[u8; 32]) -> &Frontend {
        &self.owners[self.index(key)]
    }

    pub(in super::super) fn alternatives<'a>(
        &'a self,
        key: &[u8; 32],
    ) -> impl Iterator<Item = &'a Frontend> + use<'a> {
        self.other_slots(key).map(|slot| &self.owners[slot])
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
    connect_members(&stage.added, base, stage.large)
}

pub(super) fn connect_members(
    members: &[(u16, [u8; 32])],
    base: Option<&Frontend>,
    large: bool,
) -> Result<Vec<Frontend>> {
    let mut peers = Vec::with_capacity(members.len());
    for &(port, pin) in members {
        let owner = connect_owner(port)?;
        let mut peer = match base.or_else(|| peers.first()) {
            Some(first) => Frontend {
                owner,
                ..first.clone()
            },
            None => Frontend::new(owner, false),
        };
        let identity = incoming::member_header(&pin);
        peer.replica = Some(if large {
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
    rolling: OnceLock<std::sync::RwLock<Routes>>,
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
        let original = base.paths.base()?;
        let next = Arc::new(placement(&original, stage)?);
        let [before, after] = Paths::pair(original, next);
        let mut owners = base.owners.to_vec();
        owners.extend(added_owners(stage, base.owners.first())?);
        let owners: Arc<[Frontend]> = owners.into();
        let prepared = Routes {
            owners: owners.clone(),
            paths: before,
            blocked_write: None,
        };
        let active = Routes {
            owners,
            paths: after,
            blocked_write: None,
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

    pub(super) fn install_roster(
        &self,
        owners: Vec<Frontend>,
        paths: Paths,
        blocked_write: Option<usize>,
    ) -> Result<()> {
        let view = Routes {
            owners: owners.into(),
            paths,
            blocked_write,
        };
        // Exactly one watcher writes. No I/O or connection setup under
        // the lock. Every call takes a snapshot before the first await.
        if let Some(current) = self.rolling.get() {
            *current.write().unwrap() = view;
        } else {
            self.rolling
                .set(std::sync::RwLock::new(view))
                .map_err(|_| "rolling roster already initialized")?;
        }
        Ok(())
    }

    pub(in super::super) fn routes(&self) -> Option<Routes> {
        if let Some(current) = self.rolling.get() {
            return Some(current.read().unwrap().clone());
        }
        let expanded = self.expanded.get()?;
        Some(if self.active.load(Ordering::Acquire) {
            expanded.active.clone()
        } else {
            expanded.prepared.clone()
        })
    }
}

//! Private append-only enrollment executor. No network or CLI trust boundary.
mod disk;
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::Path,
};

pub const MAX: usize = 1024;
pub type Id = [u8; 16];
pub type Digest = [u8; 32];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Owner {
    pub uid: Id,
    pub alias: u16,
    pub pin: Digest,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Scope {
    pub deployment: Id,
    pub replica_set: Id,
    pub fleet: Digest,
    pub roots: [Digest; 2],
    pub layout: Digest,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Epoch {
    pub head: Digest,
    pub generation: u64,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Mapping {
    pub scope: Scope,
    pub epoch: Epoch,
    pub enrolled: Vec<Owner>,
    pub observation: u64,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Plan {
    pub base: Mapping,
    pub target: Vec<Owner>,
    pub observation: u64,
}

impl Plan {
    pub(super) fn check_base(&self, roots: &[Receipt; 2]) -> Result<(), Error> {
        exact(
            roots,
            &self.base,
            &self.base.enrolled,
            self.base.epoch.generation,
            Some(self.base.epoch.head),
        )?;
        Ok(())
    }

    /// Exact ordered CSV. Bind the companion journal path to scope and
    /// predecessor, and pass base.epoch.head as the original HEAD.
    pub fn desired_csv(&self) -> String {
        use std::fmt::Write;
        let mut csv = String::new();
        for (index, owner) in self.target.iter().enumerate() {
            if index != 0 {
                csv.push(',');
            }
            write!(&mut csv, "{}=", owner.alias).unwrap();
            for byte in owner.pin {
                write!(&mut csv, "{byte:02x}").unwrap();
            }
        }
        csv
    }
}

#[derive(Clone, Copy)]
pub enum Pod {
    /// A live strict binding, independently proven by both edges and admin.
    Verified {
        owner: Owner,
        witnesses: [Owner; 3],
    },
    Pending(Id),
    Surge,
    Terminating,
}

#[derive(Clone)]
pub struct Snapshot {
    pub scope: Scope,
    /// Monotonic sequence from the trusted provider, durable across restarts.
    pub sequence: u64,
    pub desired: usize,
    pub pods: Vec<Pod>,
    /// Verified immutable action roster, disjoint from every CAS alias and pin.
    pub actions: Vec<(u16, Digest)>,
}
#[derive(Debug, Eq, PartialEq)]
pub enum Phase {
    Active,
    Prepared,
}
pub struct Receipt {
    pub root: Digest,
    pub fleet: Digest,
    pub layout: Digest,
    pub epoch: Epoch,
    pub phase: Phase,
    pub roster: Vec<(u16, Digest)>,
}
/// A completed journal and fresh identity evidence checked under a provider guard.
pub struct CompletedRotation {
    pub scope: Scope,
    pub before: Epoch,
    pub after: Epoch,
    pub slot: usize,
    pub old: Owner,
    pub replacement: Owner,
    pub roots: [Receipt; 2],
    pub observation: Snapshot,
}

/// Owns custody of the completed journal, old-owner fence, retired identity
/// exclusions and live disk/routes throughout adoption. Inputs are in-process.
pub trait RotationGuard {
    fn completed_rotation(&mut self, current: &Mapping) -> Result<CompletedRotation, Error>;
}

#[derive(Debug, Eq, PartialEq)]
pub enum Adoption {
    Adopted,
    AlreadyAdopted,
}

pub enum Progress {
    /// Provider verified both roots at the exact base, with no conflicting intent.
    AtBase,
    /// Provider verified the existing companion journal and all observed root
    /// positions against this exact Plan. Mixed or partial roots are permitted
    /// only when the companion can resume them.
    Resumable,
    /// Provider checked the complete companion lineage from Plan's exact base
    /// to these fresh root receipts. It must hold on missing or ambiguous lineage.
    Finished {
        journal_head: Digest,
        roots: [Receipt; 2],
    },
}

/// Trusted in-process adapter. Its guard must hold scope, fresh observations
/// and authenticated aliases stable throughout a tick (including command
/// execution). No file parsed from the operator can implement these proofs.
/// All calls have provider-enforced deadlines and bounded returned allocations.
pub trait Guard {
    fn snapshot(&mut self) -> Result<Snapshot, Error>;
    fn active(&mut self) -> Result<[Receipt; 2], Error>;
    /// Check a fresh, unpublished append against the exact base and every
    /// new destination. Return the base receipts revalidated after the sweep.
    /// Never call this on an existing pending operation.
    fn preflight(&mut self, plan: &Plan) -> Result<[Receipt; 2], Error>;
    fn progress(&mut self, plan: &Plan) -> Result<Progress, Error>;
    fn converge(&mut self, plan: &Plan) -> Result<(), Error>;
}
pub trait Provider {
    type Session<'a>: Guard
    where
        Self: 'a;
    fn acquire(&mut self, scope: Scope) -> Result<Self::Session<'_>, Error>;
}

#[derive(Debug)]
pub enum Error {
    Invalid,
    Stale,
    Unsafe,
    Capacity,
    Unknown,
    Rolling(String),
    Pending(Counts),
    Surge,
    Terminating,
    Duplicate,
    RouteMismatch,
    Io(io::Error),
}
impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}
#[derive(Debug, Eq, PartialEq)]
pub struct Counts {
    pub desired: usize,
    pub enrolled: usize,
    pub available: usize,
}
#[derive(Debug, Eq, PartialEq)]
pub enum Step {
    Idle(Counts),
    Submitted(Counts),
    Promoted(Counts),
}

pub struct Executor {
    disk: disk::Disk,
    state: Mapping,
    pending: Option<Plan>,
    floor: u64,
    poisoned: bool,
    #[cfg(test)]
    cut_adoption_after_rename: bool,
}
impl Executor {
    pub(super) fn directory(&self) -> &Path {
        self.disk.directory()
    }

    pub fn initialize(
        dir: &Path,
        mapping: Mapping,
        provider: &mut impl Provider,
    ) -> Result<Self, Error> {
        validate(&mapping)?;
        let mut disk = disk::Disk::lock(dir)?;
        if disk.load()?.is_some() {
            return Err(Error::Unsafe);
        }
        let mut guard = provider.acquire(mapping.scope)?;
        exact(
            &guard.active()?,
            &mapping,
            &mapping.enrolled,
            mapping.epoch.generation,
            Some(mapping.epoch.head),
        )?;
        let snap = guard.snapshot()?;
        if admitted(&snap, &mapping, mapping.observation)?.0 != mapping.enrolled {
            return Err(Error::Unsafe);
        }
        let floor = snap.sequence;
        let mapping = Mapping {
            observation: floor,
            ..mapping
        };
        disk.publish(&mapping, None, floor)?;
        Ok(Self {
            disk,
            state: mapping,
            pending: None,
            floor,
            poisoned: false,
            #[cfg(test)]
            cut_adoption_after_rename: false,
        })
    }
    pub fn open(dir: &Path) -> Result<Self, Error> {
        let disk = disk::Disk::lock(dir)?;
        let (state, pending, floor) = disk.load()?.ok_or(Error::Unknown)?;
        Ok(Self {
            disk,
            state,
            pending,
            floor,
            poisoned: false,
            #[cfg(test)]
            cut_adoption_after_rename: false,
        })
    }
    pub fn adopt_rotation(&mut self, guard: &mut impl RotationGuard) -> Result<Adoption, Error> {
        if self.poisoned {
            return Err(Error::Unknown);
        }
        if self.pending.is_some() {
            return Err(Error::Unsafe);
        }
        let proof = guard.completed_rotation(&self.state)?;
        let replay = proof.after == self.state.epoch;
        if proof.scope != self.state.scope
            || (!replay && proof.before != self.state.epoch)
            || proof.observation.sequence < self.floor
            || (!replay && proof.observation.sequence == self.floor)
        {
            return Err(Error::Stale);
        }
        if proof.before.head == [0; 32]
            || proof.before.head == proof.after.head
            || proof.before.generation.checked_add(1) != Some(proof.after.generation)
            || !valid_owners(&[proof.old])
            || proof.old.uid == proof.replacement.uid
            || proof.old.alias == proof.replacement.alias
            || proof.old.pin == proof.replacement.pin
        {
            return Err(Error::Unsafe);
        }

        let mut next = self.state.clone();
        let slot = next.enrolled.get_mut(proof.slot).ok_or(Error::Unsafe)?;
        if replay {
            if *slot != proof.replacement {
                return Err(Error::Unsafe);
            }
        } else {
            if *slot != proof.old {
                return Err(Error::Unsafe);
            }
            *slot = proof.replacement;
        }
        if !valid_owners(&next.enrolled)
            || next.enrolled.iter().any(|owner| {
                owner.uid == proof.old.uid
                    || owner.alias == proof.old.alias
                    || owner.pin == proof.old.pin
            })
            || proof.observation.desired != next.enrolled.len()
        {
            return Err(Error::Unsafe);
        }
        exact(
            &proof.roots,
            &next,
            &next.enrolled,
            proof.after.generation,
            Some(proof.after.head),
        )?;
        if admitted(&proof.observation, &next, self.floor)?.0 != next.enrolled {
            return Err(Error::Unsafe);
        }
        if replay {
            return Ok(Adoption::AlreadyAdopted);
        }
        next.epoch = proof.after;
        next.observation = proof.observation.sequence;
        self.poisoned = true;
        #[cfg(test)]
        if std::mem::take(&mut self.cut_adoption_after_rename) {
            self.disk.fault = Some(disk::Fault::AfterRename);
        }
        self.disk.publish(&next, None, next.observation)?;
        self.floor = next.observation;
        self.state = next;
        self.poisoned = false;
        Ok(Adoption::Adopted)
    }

    #[cfg(test)]
    pub(crate) fn fail_next_adoption_after_rename(&mut self) {
        self.cut_adoption_after_rename = true;
    }

    pub fn tick(&mut self, provider: &mut impl Provider) -> Result<Step, Error> {
        if self.poisoned {
            return Err(Error::Unknown);
        }
        let mut guard = provider.acquire(self.state.scope)?;
        let snap = guard.snapshot()?;
        let (target, counts) = admitted(&snap, &self.state, self.floor)?;
        if self.pending.is_none() {
            if counts.desired == counts.enrolled {
                exact(
                    &guard.active()?,
                    &self.state,
                    &self.state.enrolled,
                    self.state.epoch.generation,
                    Some(self.state.epoch.head),
                )?;
                if snap.sequence > self.state.observation {
                    let next = Mapping {
                        observation: snap.sequence,
                        ..self.state.clone()
                    };
                    self.poisoned = true;
                    self.disk.publish(&next, None, snap.sequence)?;
                    self.floor = snap.sequence;
                    self.state = next;
                    self.poisoned = false;
                }
                return Ok(Step::Idle(counts));
            }
            if snap.sequence <= self.state.observation {
                return Err(Error::Stale);
            }
            let plan = Plan {
                base: self.state.clone(),
                target: target.clone(),
                observation: snap.sequence,
            };
            plan.check_base(&guard.preflight(&plan)?)?;
            self.poisoned = true;
            self.disk.publish(&self.state, Some(&plan), snap.sequence)?;
            self.floor = snap.sequence;
            self.pending = Some(plan);
            self.poisoned = false;
        }
        let plan = self.pending.as_ref().ok_or(Error::Unknown)?;
        if plan.target != target {
            return Err(Error::Unsafe);
        }
        if snap.sequence > self.floor {
            self.poisoned = true;
            self.disk.publish(&self.state, Some(plan), snap.sequence)?;
            self.floor = snap.sequence;
            self.poisoned = false;
        }
        match guard.progress(plan)? {
            Progress::Finished {
                journal_head,
                roots,
            } => {
                let generation = self
                    .state
                    .epoch
                    .generation
                    .checked_add((target.len() - self.state.enrolled.len()).div_ceil(8) as u64)
                    .ok_or(Error::Capacity)?;
                let epoch = exact(&roots, &self.state, &target, generation, Some(journal_head))?;
                if epoch.head == self.state.epoch.head {
                    return Err(Error::Unsafe);
                };
                let next = Mapping {
                    scope: self.state.scope,
                    epoch,
                    enrolled: target,
                    observation: snap.sequence,
                };
                self.poisoned = true;
                self.disk.publish(&next, None, snap.sequence)?;
                self.floor = snap.sequence;
                self.pending = None;
                self.state = next;
                self.poisoned = false;
                Ok(Step::Promoted(Counts {
                    enrolled: counts.desired,
                    ..counts
                }))
            }
            progress @ (Progress::AtBase | Progress::Resumable) => {
                if matches!(progress, Progress::AtBase) {
                    exact(
                        &guard.active()?,
                        &self.state,
                        &self.state.enrolled,
                        self.state.epoch.generation,
                        Some(self.state.epoch.head),
                    )?;
                }
                guard.converge(plan)?;
                // Even successful process exit requires later live receipts.
                Ok(Step::Submitted(counts))
            }
        }
    }
}

fn valid_owners(rows: &[Owner]) -> bool {
    let mut uids = BTreeSet::new();
    let mut pins = BTreeSet::new();
    let mut aliases = BTreeSet::new();
    !rows.is_empty()
        && rows.len() <= MAX
        && rows.iter().all(|o| {
            o.uid != [0; 16]
                && o.pin != [0; 32]
                && o.alias != 0
                && uids.insert(o.uid)
                && pins.insert(o.pin)
                && aliases.insert(o.alias)
        })
}
fn validate(m: &Mapping) -> Result<(), Error> {
    let s = m.scope;
    if !valid_owners(&m.enrolled)
        || s.deployment == [0; 16]
        || s.replica_set == [0; 16]
        || [s.fleet, s.layout, s.roots[0], s.roots[1], m.epoch.head].contains(&[0; 32])
        || s.roots[0] >= s.roots[1]
    {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn admitted(s: &Snapshot, m: &Mapping, floor: u64) -> Result<(Vec<Owner>, Counts), Error> {
    if s.scope != m.scope || s.sequence < floor {
        return Err(Error::Stale);
    }
    if s.desired > MAX || s.pods.len() > MAX {
        return Err(Error::Capacity);
    }
    if s.desired < m.enrolled.len() {
        return Err(Error::Unsafe);
    }
    let mut seen = BTreeSet::new();
    let mut available = Vec::new();
    for pod in &s.pods {
        let uid = match *pod {
            Pod::Verified { owner, witnesses } if witnesses == [owner; 3] => {
                available.push(owner);
                owner.uid
            }
            Pod::Pending(uid) => uid,
            Pod::Surge => return Err(Error::Surge),
            Pod::Terminating => return Err(Error::Terminating),
            Pod::Verified { .. } => return Err(Error::RouteMismatch),
        };
        if uid == [0; 16] {
            return Err(Error::Invalid);
        }
        if !seen.insert(uid) {
            return Err(Error::Duplicate);
        }
    }
    let counts = Counts {
        desired: s.desired,
        enrolled: m.enrolled.len(),
        available: available.len(),
    };
    if s.actions.len() < 2
        || s.actions.len() > 8
        || s.actions.iter().any(|(alias, pin)| {
            *alias == 0
                || *pin == [0; 32]
                || available.iter().any(|o| o.alias == *alias || o.pin == *pin)
        })
    {
        return Err(Error::Unsafe);
    }
    if seen.len() > s.desired {
        return Err(Error::Surge);
    }
    if available.len() < s.desired {
        return Err(Error::Pending(counts));
    }
    let by_uid: BTreeMap<_, _> = available.iter().map(|o| (o.uid, *o)).collect();
    if !valid_owners(&available)
        || available.len() != s.desired
        || seen.len() != s.desired
        || !m.enrolled.iter().all(|o| by_uid.get(&o.uid) == Some(o))
    {
        return Err(Error::Unsafe);
    }
    available.sort_unstable_by_key(|o| o.uid);
    let incumbent: BTreeSet<_> = m.enrolled.iter().map(|o| o.uid).collect();
    available.retain(|o| !incumbent.contains(&o.uid));
    let mut target = m.enrolled.clone();
    target.extend(available);
    Ok((target, counts))
}

fn exact(
    roots: &[Receipt; 2],
    m: &Mapping,
    roster: &[Owner],
    generation: u64,
    expected: Option<Digest>,
) -> Result<Epoch, Error> {
    let epoch = roots[0].epoch;
    let members: Vec<_> = roster.iter().map(|o| (o.alias, o.pin)).collect();
    if epoch.head == [0; 32]
        || epoch.generation != generation
        || expected.map_or(epoch.head == m.epoch.head, |h| epoch.head != h)
        || !roots.iter().zip(m.scope.roots).all(|(r, id)| {
            r.root == id
                && r.fleet == m.scope.fleet
                && r.layout == m.scope.layout
                && r.epoch == epoch
                && r.phase == Phase::Active
                && r.roster == members
        })
    {
        return Err(Error::Unsafe);
    }
    Ok(epoch)
}

#[cfg(test)]
pub(super) mod tests;

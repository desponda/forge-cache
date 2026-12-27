//! Durable intent and receipt transitions for one local mirror replacement.

use super::*;

pub(in crate::store) const REPLACEMENTS: TableDefinition<u8, &[u8]> =
    TableDefinition::new("placement.replacement.v1");
pub(in crate::store) const CANDIDATES: TableDefinition<&Key, u64> =
    TableDefinition::new("placement.replacement.candidates.v1");
const MAX_ATTEMPTS: u64 = 4096;
const ACTIVE: u8 = 0;
const LAST: u8 = 1;
const MAGIC: &[u8] = b"forge-replacement-v1\0";
const RECORD_LEN: usize = MAGIC.len() + 213 + 32;

/// Exact predecessor and successor for a same-port, two-ack replacement.
/// The authority derives the receipts and ordered pins from validated membership.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplacementPlan {
    pub current: (u64, [u8; 32]),
    pub next: (u64, [u8; 32]),
    pub group: u8,
    pub slot: u8,
    pub port: u16,
    pub members: [[u8; 32]; 3],
    pub candidate: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplacementIntent {
    pub id: u64,
    pub plan: ReplacementPlan,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ReplacementPhase {
    Copying = 1,
    Prepared = 2,
    Abandoned = 3,
    Committed = 4,
    Aborted = 5,
    Restoring = 6,
}

impl ReplacementPhase {
    fn terminal(self) -> bool {
        matches!(self, Self::Committed | Self::Aborted)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplacementRecord {
    pub intent: ReplacementIntent,
    pub phase: ReplacementPhase,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReplacementState {
    pub active: Option<ReplacementRecord>,
    pub last: Option<ReplacementRecord>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplacementRecovery {
    /// The predecessor may only serve with the retired slot masked.
    Masked(ReplacementRecord),
    Published(ReplacementRecord),
}

fn refused(message: &'static str) -> Error {
    Error::new(ErrorKind::InvalidInput, message)
}

impl ReplacementIntent {
    fn valid(self) -> bool {
        let plan = self.plan;
        self.id != 0
            && plan.current.0 != 0
            && plan.current.0.checked_add(1) == Some(plan.next.0)
            && plan.current.1 != [0; 32]
            && plan.next.1 != [0; 32]
            && plan.current.1 != plan.next.1
            && plan.group < 8
            && plan.slot < 3
            && plan.port != 0
            && plan.candidate != [0; 32]
            && plan.members.iter().enumerate().all(|(at, pin)| {
                *pin != [0; 32] && *pin != plan.candidate && !plan.members[..at].contains(pin)
            })
    }
}

fn encode(record: ReplacementRecord) -> Vec<u8> {
    let ReplacementIntent { id, plan } = record.intent;
    let mut bytes = Vec::with_capacity(RECORD_LEN);
    bytes.extend_from_slice(MAGIC);
    bytes.push(record.phase as u8);
    bytes.extend_from_slice(&id.to_le_bytes());
    bytes.extend_from_slice(&plan.current.0.to_le_bytes());
    bytes.extend_from_slice(&plan.current.1);
    bytes.extend_from_slice(&plan.next.1);
    bytes.extend([plan.group, plan.slot]);
    bytes.extend_from_slice(&plan.port.to_le_bytes());
    bytes.extend_from_slice(plan.members.as_flattened());
    bytes.extend_from_slice(&plan.candidate);
    bytes.extend_from_slice(&digest(&bytes));
    bytes
}

fn take<const N: usize>(bytes: &mut &[u8]) -> io::Result<[u8; N]> {
    let (value, tail) = bytes.split_first_chunk().ok_or_else(corrupt)?;
    *bytes = tail;
    Ok(*value)
}

fn decode(bytes: &[u8]) -> io::Result<ReplacementRecord> {
    let (body, seal) = bytes.split_last_chunk::<32>().ok_or_else(corrupt)?;
    if bytes.len() != RECORD_LEN || digest(body) != *seal {
        return Err(corrupt());
    }
    let mut row = body.strip_prefix(MAGIC).ok_or_else(corrupt)?;
    let phase = match take::<1>(&mut row)?[0] {
        1 => ReplacementPhase::Copying,
        2 => ReplacementPhase::Prepared,
        3 => ReplacementPhase::Abandoned,
        4 => ReplacementPhase::Committed,
        5 => ReplacementPhase::Aborted,
        6 => ReplacementPhase::Restoring,
        _ => return Err(corrupt()),
    };
    let id = u64::from_le_bytes(take(&mut row)?);
    let generation = u64::from_le_bytes(take(&mut row)?);
    let current = (generation, take(&mut row)?);
    let next = (
        generation.checked_add(1).ok_or_else(corrupt)?,
        take(&mut row)?,
    );
    let [group, slot] = take(&mut row)?;
    let port = u16::from_le_bytes(take(&mut row)?);
    let members = [take(&mut row)?, take(&mut row)?, take(&mut row)?];
    let candidate = take(&mut row)?;
    let intent = ReplacementIntent {
        id,
        plan: ReplacementPlan {
            current,
            next,
            group,
            slot,
            port,
            members,
            candidate,
        },
    };
    if !row.is_empty() || !intent.valid() {
        return Err(corrupt());
    }
    Ok(ReplacementRecord { intent, phase })
}

pub(in crate::store) fn state(tx: &redb::ReadTransaction) -> io::Result<ReplacementState> {
    let receipt = read_fenced(tx)?;
    let table = match tx.open_table(REPLACEMENTS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => {
            return if receipt.is_some_and(|(_, fenced)| fenced) || candidates(tx)?.is_some() {
                Err(corrupt())
            } else {
                Ok(ReplacementState::default())
            };
        }
        Err(error) => return Err(Error::other(error)),
    };
    let row = |key| -> io::Result<Option<ReplacementRecord>> {
        table
            .get(key)
            .map_err(Error::other)?
            .map(|value| decode(value.value()))
            .transpose()
    };
    let (active, last) = (row(ACTIVE)?, row(LAST)?);
    let len = table.len().map_err(Error::other)?;
    if len == 0 || len != u64::from(active.is_some()) + u64::from(last.is_some()) {
        return Err(corrupt());
    }
    let (current, fenced) = receipt.ok_or_else(corrupt)?;
    if fenced != active.is_some() || member::read(tx)?.is_some() {
        return Err(corrupt());
    }
    if let Some(last) = last {
        let resolved = match last.phase {
            ReplacementPhase::Committed => last.intent.plan.next,
            ReplacementPhase::Aborted => last.intent.plan.current,
            _ => return Err(corrupt()),
        };
        if current.0 < resolved.0 || current.0 == resolved.0 && current != resolved {
            return Err(corrupt());
        }
    }
    if let Some(active) = active {
        let plan = active.intent.plan;
        let expected = (active.phase == ReplacementPhase::Prepared).then_some(Pending {
            current: plan.current,
            next: plan.next,
        });
        if active.phase.terminal()
            || last.map_or(0, |last| last.intent.id).checked_add(1) != Some(active.intent.id)
            || current != plan.current
            || read_pending(tx, current)? != expected
        {
            return Err(corrupt());
        }
    }
    let ledger = candidates(tx)?.ok_or_else(corrupt)?;
    let attempts = active.or(last).ok_or_else(corrupt)?.intent.id;
    if attempts > MAX_ATTEMPTS || ledger.len().map_err(Error::other)? != attempts {
        return Err(corrupt());
    }
    for record in active.into_iter().chain(last) {
        let intent = record.intent;
        if !ledger
            .get(&intent.plan.candidate)
            .map_err(Error::other)?
            .is_some_and(|entry| entry.value() == intent.id)
        {
            return Err(corrupt());
        }
    }
    Ok(ReplacementState { active, last })
}

fn candidates(
    tx: &redb::ReadTransaction,
) -> io::Result<Option<redb::ReadOnlyTable<&'static Key, u64>>> {
    match tx.open_table(CANDIDATES) {
        Ok(table) => Ok(Some(table)),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(None),
        Err(error) => Err(Error::other(error)),
    }
}

impl ReplacementState {
    fn find(self, intent: ReplacementIntent) -> io::Result<ReplacementRecord> {
        self.active
            .into_iter()
            .chain(self.last)
            .find(|row| row.intent == intent)
            .ok_or_else(|| refused("unknown or conflicting replacement intent"))
    }
}

impl Store {
    pub fn replacement_state(&self) -> io::Result<ReplacementState> {
        state(&self.index()?.begin_read().map_err(Error::other)?)
    }

    pub(in crate::store) fn require_no_replacement(&self) -> io::Result<()> {
        self.require_non_disposable()?;
        if self.replacement_state()?.active.is_some() {
            return Err(refused(
                "an unresolved mirror replacement fences this operation",
            ));
        }
        Ok(())
    }

    /// Validate before publishing the authority envelope or masking a slot.
    /// An exact retry returns its existing receipt without allocating history.
    /// The caller holds the placement fence through envelope and intent writes.
    pub fn check_replacement_start(
        &self,
        intent: ReplacementIntent,
    ) -> io::Result<Option<ReplacementRecord>> {
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        let state = state(&tx)?;
        if let Ok(record) = state.find(intent) {
            return Ok(Some(record));
        }
        if !intent.valid()
            || state.active.is_some()
            || state.last.map_or(0, |last| last.intent.id).checked_add(1) != Some(intent.id)
        {
            return Err(refused("invalid, stale or concurrent replacement intent"));
        }
        if intent.id > MAX_ATTEMPTS {
            return Err(Error::new(
                ErrorKind::StorageFull,
                "replacement candidate history exhausted",
            ));
        }
        if let Some(ledger) = candidates(&tx)?
            && ledger
                .get(&intent.plan.candidate)
                .map_err(Error::other)?
                .is_some()
        {
            return Err(refused("replacement candidate was already used"));
        }
        if self.format != StoreFormat::Standard
            || self.repair_policy != crate::store::debt::Policy::Standard
            || member::read(&tx)?.is_some()
        {
            return Err(refused(
                "replacement intent requires a standard action authority",
            ));
        }
        let (current, _) = read_fenced(&tx)?.ok_or_else(corrupt)?;
        if current != intent.plan.current || read_pending(&tx, current)?.is_some() {
            return Err(refused(
                "committed placement changed or a transition is prepared",
            ));
        }
        Ok(None)
    }

    /// Recheck before atomically allocating the candidate and active intent.
    pub fn begin_replacement(
        &mut self,
        intent: ReplacementIntent,
    ) -> io::Result<ReplacementRecord> {
        self.index_mutation(|store| {
            if let Some(record) = store.check_replacement_start(intent)? {
                return Ok(record);
            }
            store.commit_replacement(intent, ReplacementPhase::Copying)
        })
    }

    /// Arm publication after the authority's mutation fence and complete
    /// successor verification. This is a persisted decision, not a copy proof.
    pub fn prepare_replacement(
        &mut self,
        intent: ReplacementIntent,
    ) -> io::Result<ReplacementRecord> {
        self.index_mutation(|store| {
            let record = store.replacement_state()?.find(intent)?;
            match record.phase {
                ReplacementPhase::Copying => {
                    store.commit_replacement(intent, ReplacementPhase::Prepared)
                }
                ReplacementPhase::Prepared | ReplacementPhase::Committed => Ok(record),
                _ => Err(refused("replacement can no longer be prepared")),
            }
        })
    }

    /// Invalidate copy proof while the placement fence still shows the predecessor.
    pub fn abandon_replacement(
        &mut self,
        intent: ReplacementIntent,
        published: Receipt,
    ) -> io::Result<ReplacementRecord> {
        self.index_mutation(|store| {
            if published != intent.plan.current {
                return Err(refused("replacement predecessor is no longer published"));
            }
            let record = store.replacement_state()?.find(intent)?;
            match record.phase {
                ReplacementPhase::Copying | ReplacementPhase::Prepared => {
                    store.commit_replacement(intent, ReplacementPhase::Abandoned)
                }
                ReplacementPhase::Abandoned
                | ReplacementPhase::Restoring
                | ReplacementPhase::Aborted => Ok(record),
                ReplacementPhase::Committed => Err(refused("replacement already committed")),
            }
        })
    }

    /// Record permission to restore the predecessor after the coordinator
    /// drains and fences the candidate and verifies the original pin.
    /// The active fence remains through the membership rename and sync.
    pub fn resolve_abandoned_replacement(
        &mut self,
        intent: ReplacementIntent,
        published: Receipt,
    ) -> io::Result<ReplacementRecord> {
        self.index_mutation(|store| {
            if published != intent.plan.current {
                return Err(refused("replacement predecessor is no longer published"));
            }
            let record = store.replacement_state()?.find(intent)?;
            match record.phase {
                ReplacementPhase::Abandoned => {
                    store.commit_replacement(intent, ReplacementPhase::Restoring)
                }
                ReplacementPhase::Restoring | ReplacementPhase::Aborted => Ok(record),
                _ => Err(refused("replacement is not abandoned")),
            }
        })
    }

    /// Finalize only after the coordinator has loaded the matching canonical
    /// predecessor and synced both it and its containing directory.
    pub fn finish_restoring_replacement(
        &mut self,
        intent: ReplacementIntent,
        published: Receipt,
    ) -> io::Result<ReplacementRecord> {
        self.index_mutation(|store| {
            if published != intent.plan.current {
                return Err(refused("restored membership differs from the predecessor"));
            }
            let record = store.replacement_state()?.find(intent)?;
            match record.phase {
                ReplacementPhase::Restoring => {
                    store.commit_replacement(intent, ReplacementPhase::Aborted)
                }
                ReplacementPhase::Aborted => Ok(record),
                _ => Err(refused("replacement is not restoring the predecessor")),
            }
        })
    }

    /// Recover from the exact durable membership under the placement lock.
    /// A decision made before the rename never authorizes a reused proof.
    pub fn recover_replacement(
        &mut self,
        published: Receipt,
    ) -> io::Result<Option<ReplacementRecovery>> {
        self.index_mutation(|store| {
            let Some(record) = store.replacement_state()?.active else {
                return Ok(None);
            };
            let intent = record.intent;
            if published == intent.plan.current {
                let record = if record.phase == ReplacementPhase::Prepared {
                    store.commit_replacement(intent, ReplacementPhase::Abandoned)?
                } else {
                    record
                };
                return Ok(Some(ReplacementRecovery::Masked(record)));
            }
            if published == intent.plan.next && record.phase == ReplacementPhase::Prepared {
                let record = store.commit_replacement(intent, ReplacementPhase::Committed)?;
                return Ok(Some(ReplacementRecovery::Published(record)));
            }
            Err(refused(
                "published membership has no matching replacement prepare",
            ))
        })
    }

    fn commit_replacement(
        &mut self,
        intent: ReplacementIntent,
        phase: ReplacementPhase,
    ) -> io::Result<ReplacementRecord> {
        let record = ReplacementRecord { intent, phase };
        let mut tx = self.index()?.begin_write().map_err(Error::other)?;
        tx.set_durability(Durability::Immediate);
        match phase {
            ReplacementPhase::Copying => {
                if tx
                    .open_table(CANDIDATES)
                    .map_err(Error::other)?
                    .insert(&intent.plan.candidate, intent.id)
                    .map_err(Error::other)?
                    .is_some()
                {
                    return Err(corrupt());
                }
                let current = intent.plan.current;
                // Legacy authority readers require one receipt row and fail
                // closed while replacement-specific recovery is required.
                tx.open_table(RECEIPT)
                    .map_err(Error::other)?
                    .insert(1, (current.0, &current.1, &replacement_fence(current)))
                    .map_err(Error::other)?;
            }
            ReplacementPhase::Prepared => Pending {
                current: intent.plan.current,
                next: intent.plan.next,
            }
            .stage(&tx)?,
            ReplacementPhase::Abandoned => {
                tx.delete_table(PENDING).map_err(Error::other)?;
            }
            ReplacementPhase::Restoring => (),
            ReplacementPhase::Committed => stage_receipt(&tx, intent.plan.next)?,
            ReplacementPhase::Aborted => {
                tx.open_table(RECEIPT)
                    .map_err(Error::other)?
                    .remove(1)
                    .map_err(Error::other)?;
            }
        }
        {
            let mut table = tx.open_table(REPLACEMENTS).map_err(Error::other)?;
            let bytes = encode(record);
            let key = if phase.terminal() {
                table.remove(ACTIVE).map_err(Error::other)?;
                LAST
            } else {
                ACTIVE
            };
            table.insert(key, bytes.as_slice()).map_err(Error::other)?;
        }
        self.commit(tx)?;
        Ok(record)
    }
}

#[cfg(test)]
mod tests;

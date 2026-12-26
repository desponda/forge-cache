//! A replacement installs the new pin before reconstruction starts. Keep
//! every prior pin so a cold router can verify the full chain back to the
//! original bootstrap and a later operation cannot resurrect a retired pin.

use super::{Config, Members, Routes, invalid, successor_generation};
use std::{collections::HashSet, io};

const MAX_CHANGES: usize = 32;
const RECORD_BYTES: usize = 8 + 1 + 32 + 32;

#[derive(Clone, Default)]
pub(super) struct Lineage {
    pub(super) changes: Vec<Change>,
    rebuilding: bool,
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Change {
    generation: u64,
    slot: u8,
    old: [u8; 32],
    new: [u8; 32],
}

impl Lineage {
    pub(super) const MAX_BYTES: usize = 2 + MAX_CHANGES * RECORD_BYTES;

    pub(super) fn encoded_len(&self) -> usize {
        if self.changes.is_empty() {
            return 0;
        }
        2 + self.changes.len() * RECORD_BYTES
    }

    pub(super) fn encode(&self, bytes: &mut Vec<u8>) {
        if self.changes.is_empty() {
            return;
        }
        bytes.extend([self.changes.len() as u8, u8::from(self.rebuilding)]);
        for change in &self.changes {
            bytes.extend(change.generation.to_le_bytes());
            bytes.push(change.slot);
            bytes.extend(change.old);
            bytes.extend(change.new);
        }
    }

    pub(super) fn decode(bytes: &[u8]) -> io::Result<(Self, &[u8])> {
        let (&[count, rebuilding], payload) = bytes
            .split_first_chunk::<2>()
            .ok_or_else(|| invalid("missing replacement history header"))?;
        let count = usize::from(count);
        if !(1..=MAX_CHANGES).contains(&count) || rebuilding > 1 {
            return Err(invalid("invalid replacement history header"));
        }
        let (records, members) = payload
            .split_at_checked(count * RECORD_BYTES)
            .ok_or_else(|| invalid("truncated replacement history"))?;
        let changes = records
            .as_chunks::<RECORD_BYTES>()
            .0
            .iter()
            .map(|record| Change {
                generation: u64::from_le_bytes(record[..8].try_into().unwrap()),
                slot: record[8],
                old: record[9..41].try_into().unwrap(),
                new: record[41..].try_into().unwrap(),
            })
            .collect();
        Ok((
            Self {
                changes,
                rebuilding: rebuilding != 0,
            },
            members,
        ))
    }

    pub(super) fn validate(
        &self,
        base: &Config,
        current: &Members,
        next: Option<&Members>,
    ) -> io::Result<()> {
        if self.changes.is_empty() {
            if self.rebuilding || !current.ids.starts_with(&base.members.ids) {
                return Err(invalid("invalid initial catalog route pins"));
            }
            return Ok(());
        }
        if !base.two_copy
            || self.changes.len() > MAX_CHANGES
            || (self.rebuilding
                && (next.is_some()
                    || self.changes.last().map(|c| c.generation) != Some(current.generation)))
        {
            return Err(invalid("invalid catalog replacement state"));
        }

        let mut original = current.ids.clone();
        let mut later = current.generation + 1;
        for (index, change) in self.changes.iter().enumerate().rev() {
            // Before this replacement, the only other generation changes
            // were earlier replacements and committed appends.
            let prior_appends = change
                .generation
                .checked_sub(2 + index as u64)
                .filter(|&n| n <= current.added.len() as u64)
                .ok_or_else(|| invalid("invalid replacement generation"))?;
            let slot = usize::from(change.slot);
            if change.generation >= later
                || slot >= base.members.ids.len() + 3 * prior_appends as usize
                || original.get(slot) != Some(&change.new)
            {
                return Err(invalid("invalid replacement order or slot"));
            }
            original[slot] = change.old;
            later = change.generation;
        }
        if !original.starts_with(&base.members.ids) {
            return Err(invalid("replacement history changed the bootstrap pins"));
        }
        // Reserve original pins of appended groups as well. Their positions
        // may be introduced later, but no pin may appear twice in history.
        let pins = original
            .into_iter()
            .chain(self.changes.iter().map(|c| c.new))
            .chain(
                next.into_iter()
                    .flat_map(|m| m.ids[current.ids.len()..].iter().copied()),
            );
        let mut seen = HashSet::new();
        if pins
            .into_iter()
            .any(|pin| pin == [0; 32] || !seen.insert(pin))
        {
            return Err(invalid("catalog route reuses a member pin"));
        }
        Ok(())
    }

    // Compare the exact historical state, unwinding only changes newer than
    // the requested generation. The lower generation also fixes how many
    // appends could already have committed.
    fn preserves(&self, current: &Members, earlier: &Members) -> bool {
        let (past, future) = self.changes.split_at(
            self.changes
                .partition_point(|change| change.generation <= earlier.generation),
        );
        earlier.large == current.large
            && earlier.generation <= current.generation
            && earlier.generation == 1 + (past.len() + earlier.added.len()) as u64
            && current.added.starts_with(&earlier.added)
            && current.ids.get(..earlier.ids.len()).is_some_and(|prefix| {
                prefix
                    .iter()
                    .zip(&earlier.ids)
                    .enumerate()
                    .all(|(slot, (now, old))| {
                        future
                            .iter()
                            .find(|c| usize::from(c.slot) == slot)
                            .map_or(now, |c| &c.old)
                            == old
                    })
            })
    }
}

impl Routes {
    pub(in crate::frontend::cluster::catalog) fn begin_replacement(
        &self,
        base: &Config,
        slot: usize,
        old: [u8; 32],
        new: [u8; 32],
    ) -> io::Result<Self> {
        if !base.two_copy || !self.is_active() || !self.marked().is_empty() {
            return Err(invalid("replacement requires an active two-copy placement"));
        }
        if self.lineage.changes.len() >= MAX_CHANGES {
            return Err(invalid("catalog replacement history exhausted"));
        }
        base.validate(0)?;
        self.validate_members(base, 0)?;
        if self.current.ids.get(slot) != Some(&old) {
            return Err(invalid("replacement old pin does not match the slot"));
        }
        let slot = u8::try_from(slot).map_err(invalid)?;
        let mut current = self.current.clone();
        current.generation = successor_generation(&current)?;
        current.ids[usize::from(slot)] = new;
        let mut lineage = self.lineage.clone();
        lineage.changes.push(Change {
            generation: current.generation,
            slot,
            old,
            new,
        });
        lineage.rebuilding = true;
        let route = Self {
            current,
            lineage,
            ..self.clone()
        };
        route.validate_members(base, 0)?;
        Ok(route)
    }

    pub(in crate::frontend::cluster::catalog) fn finish_replacement(&self) -> io::Result<Self> {
        if !self.lineage.rebuilding || self.next.is_some() {
            return Err(invalid("no catalog slot is rebuilding"));
        }
        let mut lineage = self.lineage.clone();
        lineage.rebuilding = false;
        let route = Self {
            lineage,
            ..self.clone()
        };
        route.version()?;
        Ok(route)
    }

    pub(in crate::frontend::cluster::catalog) fn rebuilding(&self) -> Option<usize> {
        self.lineage
            .changes
            .last()
            .filter(|_| self.lineage.rebuilding)
            .map(|c| usize::from(c.slot))
    }

    pub(in crate::frontend::cluster::catalog) fn has_replacements(&self) -> bool {
        !self.lineage.changes.is_empty()
    }

    pub(in crate::frontend::cluster::catalog) fn replacement_budget(&self) -> (u64, u64) {
        (self.lineage.changes.len() as u64, MAX_CHANGES as u64)
    }

    // Do not mistake a later pin change for the append that introduced
    // the last group when handling a retry of an earlier growth command.
    pub(in crate::frontend::cluster::catalog) fn last_commit_replaced_owner(&self) -> bool {
        self.lineage
            .changes
            .last()
            .is_some_and(|change| change.generation == self.current.generation)
    }

    /// Compare decoded routes. The caller also checks catalog origin, etcd
    /// revision monotonicity, and row version.
    pub(in crate::frontend::cluster::catalog) fn follows(&self, previous: &Self) -> bool {
        let (Ok(placement), Ok(prior_placement)) =
            (self.placement_version(), previous.placement_version())
        else {
            return false;
        };
        if placement < prior_placement
            || !self
                .turnover
                .follows(&previous.turnover, placement != prior_placement)
            || self.version().is_err()
            || previous.version().is_err()
        {
            return false;
        }
        if placement == prior_placement {
            // A lifecycle-only successor cannot change a pending placement
            // or exhibit a different history at the same placement version.
            return self.serial() > previous.serial()
                && self.is_active()
                && previous.is_active()
                && self.aborts == previous.aborts
                && self.current == previous.current
                && self.lineage.changes == previous.lineage.changes;
        }
        if self.aborts < previous.aborts
            || !self.lineage.changes.starts_with(&previous.lineage.changes)
            || (self.lineage.rebuilding
                && self.lineage.changes.len() == previous.lineage.changes.len())
            || !self.lineage.preserves(&self.current, &previous.current)
        {
            return false;
        }
        // A pending append must have committed in the exact next generation,
        // unless an intervening abort could have discarded it.
        self.aborts > previous.aborts
            || previous
                .next
                .as_ref()
                .is_none_or(|pending| self.lineage.preserves(&self.current, pending))
    }
}

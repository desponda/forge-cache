//! One bounded CAS roster. The parent digest identifies the exact previous
//! active roster. A prepared and an active copy share an operation digest,
//! while their durable checksums and adoption reports are distinct.
use super::super::{
    super::layout::parse_members, APPEND_LIMIT, Fleet, Layout, ROLLING_LIMIT, Result,
    WIDE_HEAD_BYTES, manifest,
};
use crate::frontend::cluster::placement::MAX_GROUPS;
use sha2::{Digest, Sha256, digest::Output};
use std::collections::HashSet;
use std::fmt::Write as _;

pub(super) type Id = [u8; 32];
pub(super) type Member = (u16, Id);
const V1: &str = "forge-disposable-roster-v1";
const V2: &str = "forge-disposable-roster-v2";
const V3: &str = "forge-disposable-roster-v3";
const ZERO: Id = [0; 32];

pub(super) fn hex(id: Id) -> String {
    format!("{:x}", Output::<Sha256>::from(id))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Change {
    Initial,
    Append,
    Replace { slot: usize, old: Member },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in super::super) struct Epoch {
    pub(super) generation: u64,
    pub(super) parent: Id,
    pub(in super::super) prepared: bool,
    pub(super) change: Change,
    pub(super) owners: Vec<Member>,
    // Initial width and the result of each append, including a prepared append.
    pub(super) widths: Vec<usize>,
}

fn single(entry: &str) -> Result<Member> {
    if entry.len() > 70 || entry.contains(',') {
        return Err("expected one CAS port and pin".into());
    }
    Ok(parse_members(entry)?[0])
}

fn conflicts(a: Member, b: Member) -> bool {
    a.0 == b.0 || a.1 == b.1
}

impl Epoch {
    pub(in super::super) fn initial(map: &Layout) -> Self {
        Self {
            generation: 0,
            parent: ZERO,
            prepared: false,
            change: Change::Initial,
            owners: map.blobs.clone(),
            widths: vec![map.blobs.len()],
        }
    }

    pub(super) fn append(&self, map: &Layout, fleet: &Fleet, entries: &str) -> Result<Self> {
        if entries.len() > manifest::MAX_BYTES
            || entries.split(',').count() > APPEND_LIMIT
            || self.owners.len() + entries.split(',').count() > ROLLING_LIMIT
        {
            return Err("invalid rolling CAS size or oversized CAS additions".into());
        }
        let added = parse_members(entries)?;
        let mut owners = self.owners.clone();
        owners.extend(added);
        self.successor(map, fleet, Change::Append, owners)
    }

    pub(super) fn replace(
        &self,
        map: &Layout,
        fleet: &Fleet,
        slot: &str,
        old: &str,
        entry: &str,
    ) -> Result<Self> {
        let index: usize = slot.parse()?;
        let mut owners = self.owners.clone();
        let owner = owners.get_mut(index).ok_or("unknown CAS slot")?;
        if index.to_string() != slot || hex(owner.1) != old {
            return Err("expected a canonical slot and its current pin".into());
        }
        let change = Change::Replace {
            slot: index,
            old: *owner,
        };
        *owner = single(entry)?;
        self.successor(map, fleet, change, owners)
    }

    fn successor(
        &self,
        map: &Layout,
        fleet: &Fleet,
        change: Change,
        owners: Vec<Member>,
    ) -> Result<Self> {
        if self.prepared {
            return Err("finish the pending roster first".into());
        }
        let mut widths = self.widths.clone();
        if change == Change::Append {
            widths.push(owners.len());
        }
        let next = Self {
            generation: self
                .generation
                .checked_add(1)
                .ok_or("CAS generation limit reached")?,
            parent: self.id(map, fleet),
            prepared: true,
            change,
            owners,
            widths,
        };
        next.validate(map, fleet)?;
        Ok(next)
    }

    pub(in super::super) fn follows(&self, former: &Self, map: &Layout, fleet: &Fleet) -> bool {
        if former.prepared {
            let mut active = former.clone();
            active.prepared = false;
            return self == &active;
        }
        if !self.prepared
            || Some(self.generation) != former.generation.checked_add(1)
            || self.parent != former.id(map, fleet)
        {
            return false;
        }
        match self.change {
            Change::Initial => false,
            Change::Append => {
                self.widths.split_last().is_some_and(|(&width, history)| {
                    width == self.owners.len() && history == former.widths.as_slice()
                }) && self.owners.len() > former.owners.len()
                    && self.owners.starts_with(&former.owners)
            }
            Change::Replace { slot, old } => {
                self.widths == former.widths
                    && self.owners.len() == former.owners.len()
                    && former.owners.get(slot) == Some(&old)
                    && self
                        .owners
                        .get(slot)
                        .is_some_and(|&new| !conflicts(new, old))
                    && self
                        .owners
                        .iter()
                        .zip(&former.owners)
                        .enumerate()
                        .all(|(index, (new, prior))| index == slot || new == prior)
            }
        }
    }

    pub(super) fn before_append(&self) -> usize {
        assert_eq!(self.change, Change::Append);
        self.widths[self.widths.len() - 2]
    }

    fn validate(&self, map: &Layout, fleet: &Fleet) -> Result<()> {
        let n = map.blobs.len();
        if !(n..=ROLLING_LIMIT).contains(&self.owners.len()) {
            return Err("invalid rolling CAS size".into());
        }
        if self.widths.first() != Some(&n)
            || self.widths.last() != Some(&self.owners.len())
            || self
                .widths
                .windows(2)
                .any(|pair| pair[0] >= pair[1] || pair[1] - pair[0] > APPEND_LIMIT)
        {
            return Err("invalid rolling CAS append widths".into());
        }
        let mut ports = HashSet::new();
        let mut pins = HashSet::new();
        for (i, &member) in self.owners.iter().enumerate() {
            if !ports.insert(member.0)
                || !pins.insert(member.1)
                || map.actions.iter().any(|&other| conflicts(member, other))
                || (map.blobs.get(i) != Some(&member)
                    && map.blobs.iter().any(|&other| conflicts(member, other)))
            {
                return Err(
                    "CAS ports and pins must be distinct from current and original members".into(),
                );
            }
        }
        let replacement = match self.change {
            Change::Initial if *self == Self::initial(map) => return Ok(()),
            Change::Replace { slot, old }
                if slot < self.owners.len()
                    && !self
                        .owners
                        .iter()
                        .chain(&map.actions)
                        .any(|&m| conflicts(m, old))
                    && (map.blobs.get(slot) == Some(&old)
                        || !map.blobs.iter().any(|&m| conflicts(m, old))) =>
            {
                Some((slot, old))
            }
            Change::Append if self.widths.len() > 1 => None,
            _ => return Err("invalid rolling CAS change".into()),
        };
        // Every append and every differing original slot implies at least
        // one change. For a replacement, count the old roster first so a
        // second replacement of the same original slot still costs a step.
        let prior_replacements = map
            .blobs
            .iter()
            .enumerate()
            .filter(|&(slot, original)| {
                let prior = match replacement {
                    Some((replaced_slot, old)) if replaced_slot == slot => old,
                    _ => self.owners[slot],
                };
                prior != *original
            })
            .count();
        let changes =
            self.widths.len() - 1 + prior_replacements + usize::from(replacement.is_some());
        if self.generation < changes as u64 {
            return Err("impossible rolling CAS generation".into());
        }
        if self.parent == ZERO
            || (self.generation == 1 && self.parent != Self::initial(map).id(map, fleet))
        {
            return Err("invalid CAS predecessor".into());
        }
        Ok(())
    }

    fn body(&self, map: &Layout, fleet: &Fleet) -> String {
        // The old record already implies its sole append (if any).
        let magic = if self.owners.len() > MAX_GROUPS {
            V3
        } else if self.widths.len() > 2 {
            V2
        } else {
            V1
        };
        let mut text = format!(
            "{magic}\n{} {} {} {}\n",
            hex(map.digest),
            hex(fleet.digest),
            self.generation,
            hex(self.parent)
        );
        match self.change {
            Change::Initial => text.push_str("initial\n"),
            Change::Append => text.push_str("append\n"),
            Change::Replace {
                slot,
                old: (port, pin),
            } => writeln!(text, "replace {slot} {port}={}", hex(pin)).unwrap(),
        }
        if magic != V1 {
            text.push_str("widths");
            for width in &self.widths {
                write!(text, " {width}").unwrap();
            }
            text.push('\n');
        }
        for (i, &(port, pin)) in self.owners.iter().enumerate() {
            if i > 0 {
                text.push(',');
            }
            write!(text, "{port}={}", hex(pin)).unwrap();
        }
        text.push('\n');
        text
    }

    pub(super) fn id(&self, map: &Layout, fleet: &Fleet) -> Id {
        Sha256::digest(self.body(map, fleet)).into()
    }

    pub(super) fn phase(&self) -> &'static str {
        if self.prepared { "prepared" } else { "active" }
    }

    pub(in super::super) fn encode(&self, map: &Layout, fleet: &Fleet) -> Vec<u8> {
        let mut text = self.body(map, fleet);
        writeln!(text, "{}", self.phase()).unwrap();
        manifest::finish(text)
    }

    pub(in super::super) fn decode(map: &Layout, fleet: &Fleet, bytes: &[u8]) -> Result<Self> {
        if bytes.len() > WIDE_HEAD_BYTES {
            return Err("CAS roster too large".into());
        }
        let mut lines = std::str::from_utf8(bytes)?.lines();
        let mut line = || lines.next().ok_or("truncated CAS roster");
        let magic = line()?;
        if !matches!(magic, V1 | V2 | V3) || (magic != V3 && bytes.len() > manifest::MAX_BYTES) {
            return Err("unsupported rolling CAS roster format".into());
        }
        let limit = if magic == V3 {
            ROLLING_LIMIT
        } else {
            MAX_GROUPS
        };
        let header: Vec<_> = line()?.splitn(5, ' ').collect();
        let [_, _, generation, parent] = header.as_slice() else {
            return Err("invalid CAS roster header".into());
        };
        let operation: Vec<_> = line()?.splitn(4, ' ').collect();
        let change = match operation.as_slice() {
            ["initial"] => Change::Initial,
            ["append"] => Change::Append,
            ["replace", slot, old] => Change::Replace {
                slot: slot.parse()?,
                old: single(old)?,
            },
            _ => return Err("invalid CAS operation".into()),
        };
        let mut widths = Vec::new();
        if magic != V1 {
            let row = line()?
                .strip_prefix("widths ")
                .ok_or("missing CAS append widths")?;
            if !(2..=limit).contains(&row.split(' ').count()) {
                return Err("invalid number of CAS append widths".into());
            }
            for entry in row.split(' ') {
                widths.push(entry.parse()?);
            }
        }
        let row = line()?;
        if row.split(',').count() > limit {
            return Err("too many CAS slots".into());
        }
        let owners = parse_members(row)?;
        if magic == V1 {
            widths.push(map.blobs.len());
            if map.blobs.len() != owners.len() {
                widths.push(owners.len());
            }
        }
        let result = Self {
            generation: generation.parse()?,
            parent: crate::parse_hash(parent)?,
            change,
            owners,
            prepared: line()? == "prepared",
            widths,
        };
        result.validate(map, fleet)?;
        // Equality covers the domain, identity, canonical numbers, exact
        // member order, final phase, checksum and absence of trailing data.
        if result.encode(map, fleet) != bytes {
            return Err("invalid or foreign rolling CAS roster".into());
        }
        Ok(result)
    }
}

#[cfg(test)]
#[path = "epoch/tests.rs"]
mod tests;

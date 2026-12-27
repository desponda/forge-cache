//! One bounded CAS roster. The parent digest identifies the exact previous
//! active roster. A prepared and an active copy share an operation digest,
//! while their durable checksums and adoption reports are distinct.
use super::super::{super::layout::parse_members, Fleet, Layout, Result, manifest};
use sha2::{Digest, Sha256, digest::Output};
use std::fmt::Write as _;

pub(super) type Id = [u8; 32];
pub(super) type Member = (u16, Id);
const MAGIC: &str = "forge-disposable-roster-v1";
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
        }
    }

    pub(super) fn append(&self, map: &Layout, fleet: &Fleet, entries: &str) -> Result<Self> {
        if self.owners.len() != map.blobs.len() || entries.len() > manifest::MAX_BYTES {
            return Err("one CAS capacity addition is allowed per layout".into());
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
        let next = Self {
            generation: self
                .generation
                .checked_add(1)
                .ok_or("CAS generation limit reached")?,
            parent: self.id(map, fleet),
            prepared: true,
            change,
            owners,
        };
        next.validate(map)?;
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
                former.owners.len() == map.blobs.len() && self.owners.starts_with(&former.owners)
            }
            Change::Replace { slot, old } => {
                let mut previous = self.owners.clone();
                previous[slot] = old;
                previous == former.owners
            }
        }
    }

    fn validate(&self, map: &Layout) -> Result<()> {
        let n = map.blobs.len();
        if !(n..=8).contains(&self.owners.len()) {
            return Err("invalid rolling CAS size".into());
        }
        for (i, &member) in self.owners.iter().enumerate() {
            if self.owners[..i]
                .iter()
                .chain(&map.actions)
                .any(|&other| conflicts(member, other))
                || (map.blobs.get(i) != Some(&member)
                    && map.blobs.iter().any(|&other| conflicts(member, other)))
            {
                return Err(
                    "CAS ports and pins must be distinct from current and original members".into(),
                );
            }
        }
        match self.change {
            Change::Initial if *self == Self::initial(map) => return Ok(()),
            Change::Replace { slot, old }
                if slot < self.owners.len()
                    && !self
                        .owners
                        .iter()
                        .chain(&map.actions)
                        .any(|&m| conflicts(m, old)) => {}
            Change::Append if self.owners.len() > n => {}
            _ => return Err("invalid rolling CAS change".into()),
        }
        if self.generation == 0 || self.parent == ZERO {
            return Err("missing CAS predecessor".into());
        }
        Ok(())
    }

    fn body(&self, map: &Layout, fleet: &Fleet) -> String {
        let mut text = format!(
            "{MAGIC}\n{} {} {} {}\n",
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
        if bytes.len() > manifest::MAX_BYTES {
            return Err("CAS roster too large".into());
        }
        let mut lines = std::str::from_utf8(bytes)?.lines();
        let mut line = || lines.next().ok_or("truncated CAS roster");
        let _magic = line()?;
        let header: Vec<_> = line()?.split(' ').collect();
        let [_, _, generation, parent] = header.as_slice() else {
            return Err("invalid CAS roster header".into());
        };
        let operation: Vec<_> = line()?.split(' ').collect();
        let change = match operation.as_slice() {
            ["initial"] => Change::Initial,
            ["append"] => Change::Append,
            ["replace", slot, old] => Change::Replace {
                slot: slot.parse()?,
                old: single(old)?,
            },
            _ => return Err("invalid CAS operation".into()),
        };
        let row = line()?;
        if row.split(',').count() > 8 {
            return Err("too many CAS slots".into());
        }
        let result = Self {
            generation: generation.parse()?,
            parent: crate::parse_hash(parent)?,
            change,
            owners: parse_members(row)?,
            prepared: line()? == "prepared",
        };
        result.validate(map)?;
        // Equality covers the domain, identity, canonical numbers, exact
        // member order, final phase, checksum and absence of trailing data.
        if result.encode(map, fleet) != bytes {
            return Err("invalid or foreign rolling CAS roster".into());
        }
        Ok(result)
    }
}

//! Canonical CONFIG value for an active placement and its transition.
//!
//! Generation one without a prepare uses the unchanged base config bytes.
//! Other records contain the magic, SHA-256 of the canonical base config,
//! two little-endian u16 lengths, a little-endian u64 aborted append count,
//! the current and optional prepared member records, and SHA-256 of that
//! complete body. A zero next length means absent. V2 inserts a one-byte
//! replacement count and one-byte rebuild flag before the nested records,
//! followed by that many (u64 LE generation, u8 slot, old pin, new pin) entries.
//! V3 wraps the unchanged canonical placement record with the turnover state.
//! V4 identifies protected withdrawal for standard catalogs. V5 identifies
//! protected withdrawal for large catalogs and preserves the large member seals.

mod replacement;
mod turnover;

pub(in crate::frontend::cluster::catalog) use turnover::Candidate;

use super::super::{Ports, members::Members, placement::MAX_GROUPS};
use super::config::Config;
use replacement::Lineage;
use sha2::{Digest, Sha256};
use std::{collections::HashSet, io};
use turnover::Turnover;

const MAGIC: &[u8] = b"forge-catalog-routes-v1\0";
const REPLACED: &[u8] = b"forge-catalog-routes-v2\0";
const DIGEST_BYTES: usize = 32;
// Match the size limit of the nested membership codec.
const MAX_MEMBERS_BYTES: usize = 1024;
const HEADER_BYTES: usize = MAGIC.len() + DIGEST_BYTES + 4 + 8;
const MAX_BYTES: usize = HEADER_BYTES + 2 * MAX_MEMBERS_BYTES + DIGEST_BYTES + Lineage::MAX_BYTES;

#[derive(Clone)]
pub(super) struct Routes {
    pub(super) aborts: u64,
    pub(super) current: Members,
    pub(super) next: Option<Members>,
    lineage: Lineage,
    two_copy: bool,
    turnover: Turnover,
}

impl Routes {
    pub(super) fn state(&self) -> &'static str {
        if self.rebuilding().is_some() {
            "rebuilding"
        } else if self.next.is_some() {
            "copying"
        } else {
            "active"
        }
    }

    fn initial(base: &Config) -> Self {
        Self {
            aborts: 0,
            current: base.members.clone(),
            next: None,
            lineage: Lineage::default(),
            two_copy: base.two_copy,
            turnover: Turnover::default(),
        }
    }

    pub(super) fn decode(base: &Config, bytes: &[u8], listener: u16) -> io::Result<Self> {
        if bytes.starts_with(turnover::MAGIC)
            || bytes.starts_with(turnover::PROTECTED_MAGIC)
            || bytes.starts_with(turnover::LARGE_PROTECTED_MAGIC)
        {
            return Self::decode_turnover(base, bytes, listener);
        }
        Self::decode_legacy(base, bytes, listener)
    }

    fn decode_legacy(base: &Config, bytes: &[u8], listener: u16) -> io::Result<Self> {
        if bytes.len() > MAX_BYTES {
            return Err(invalid("catalog route record exceeds its byte limit"));
        }
        base.validate(listener)?;
        let original = base.encode()?;
        if bytes == original.as_slice() {
            return Ok(Self::initial(base));
        }

        let body_len = bytes
            .len()
            .checked_sub(DIGEST_BYTES)
            .filter(|&len| len >= HEADER_BYTES)
            .ok_or_else(|| invalid("invalid catalog route record length"))?;
        let (body, checksum) = bytes.split_at(body_len);
        let (replaced, content) = if let Some(v1) = body.strip_prefix(MAGIC) {
            (false, v1)
        } else if let Some(v2) = body.strip_prefix(REPLACED) {
            (true, v2)
        } else {
            return Err(invalid("unknown catalog route record format"));
        };
        if &Sha256::digest(body)[..] != checksum {
            return Err(invalid("invalid catalog route checksum"));
        }
        let (fingerprint, payloads) = content.split_at(DIGEST_BYTES);
        if fingerprint != &Sha256::digest(&original)[..] {
            return Err(invalid(
                "catalog routes belong to a different base configuration",
            ));
        }
        let (lengths, payloads) = payloads.split_at(4);
        let (count, payloads) = payloads.split_at(8);
        let (lineage, members) = if replaced {
            Lineage::decode(payloads)?
        } else {
            (Lineage::default(), payloads)
        };
        let aborts = u64::from_le_bytes(count.try_into().map_err(invalid)?);
        let current_len = usize::from(u16::from_le_bytes([lengths[0], lengths[1]]));
        let next_len = usize::from(u16::from_le_bytes([lengths[2], lengths[3]]));
        if !(1..=MAX_MEMBERS_BYTES).contains(&current_len)
            || next_len > MAX_MEMBERS_BYTES
            || members.len() != current_len + next_len
        {
            return Err(invalid("invalid catalog member record lengths"));
        }
        let (current, next) = members.split_at(current_len);
        let decode = |bytes| {
            Members::decode_with_replacements(
                bytes,
                &base.groups,
                base.members.large,
                lineage.changes.len(),
            )
            .map_err(invalid)
        };
        let current = decode(current)?;
        let next = (next_len != 0).then(|| decode(next)).transpose()?;
        if aborts == 0 && current.generation == 1 && next.is_none() {
            return Err(invalid("initial catalog routes must use the base encoding"));
        }
        let routes = Self {
            current,
            next,
            aborts,
            lineage,
            two_copy: base.two_copy,
            turnover: Turnover::default(),
        };
        routes.validate_members(base, listener)?;
        Ok(routes)
    }

    pub(super) fn encode(&self, base: &Config) -> io::Result<Vec<u8>> {
        let nested = self.encode_legacy(base)?;
        if self.serial() == 0 {
            return Ok(nested);
        }
        self.turnover.wrap(&nested, self.current.large)
    }

    fn encode_legacy(&self, base: &Config) -> io::Result<Vec<u8>> {
        let original = base.encode()?;
        self.validate_members(base, 0)?;
        if self.aborts == 0 && self.current.generation == 1 && self.next.is_none() {
            return Ok(original);
        }

        let encode = |members: &Members| {
            members
                .encode_with_replacements(&base.groups, self.lineage.changes.len())
                .map_err(invalid)
        };
        let current = encode(&self.current)?;
        let next = self
            .next
            .as_ref()
            .map(encode)
            .transpose()?
            .unwrap_or_default();
        if current.len() > MAX_MEMBERS_BYTES || next.len() > MAX_MEMBERS_BYTES {
            return Err(invalid("catalog member record exceeds its byte limit"));
        }
        let magic = if self.has_replacements() {
            REPLACED
        } else {
            MAGIC
        };
        let mut bytes = Vec::with_capacity(
            HEADER_BYTES + self.lineage.encoded_len() + current.len() + next.len() + DIGEST_BYTES,
        );
        bytes.extend_from_slice(magic);
        bytes.extend(Sha256::digest(&original));
        bytes.extend((current.len() as u16).to_le_bytes());
        bytes.extend((next.len() as u16).to_le_bytes());
        bytes.extend(self.aborts.to_le_bytes());
        self.lineage.encode(&mut bytes);
        bytes.extend(current);
        bytes.extend(next);
        let checksum = Sha256::digest(&bytes);
        bytes.extend(checksum);
        Ok(bytes)
    }

    pub(super) fn begin(
        &self,
        base: &Config,
        ports: Ports,
        ids: [[u8; 32]; 3],
        weight: u16,
    ) -> io::Result<Self> {
        if self.next.is_some() {
            return Err(invalid("catalog append is already prepared"));
        }
        if self.rebuilding().is_some() {
            return Err(invalid("catalog slot is already rebuilding"));
        }
        if !self.marked().is_empty() {
            return Err(invalid("catalog turnover mark fences append"));
        }
        base.validate(0)?;
        self.validate_members(base, 0)?;
        let mut next = self.current.clone();
        next.generation = successor_generation(&self.current)?;
        next.added.push((ports, weight));
        next.ids.extend(ids);
        let routes = Self {
            next: Some(next),
            ..self.clone()
        };
        routes.validate_members(base, 0)?;
        Ok(routes)
    }

    /// Build the committed form of a validated prepare. The caller still
    /// has to compare and publish the corresponding durable CONFIG value.
    pub(super) fn finish(&self) -> io::Result<Self> {
        let next = self
            .next
            .as_ref()
            .ok_or_else(|| invalid("no prepared catalog append"))?;
        require_successor(&self.current, next)?;
        let committed = Self {
            current: next.clone(),
            next: None,
            ..self.clone()
        };
        committed.version()?;
        Ok(committed)
    }

    /// A prepared append always writes the current triple as well. Dropping
    /// only the uncommitted target never changes the committed placement.
    /// Keep an abort count so a re-prepare cannot recreate earlier bytes.
    pub(super) fn abort(&self) -> io::Result<Self> {
        let next = self
            .next
            .as_ref()
            .ok_or_else(|| invalid("no prepared catalog append"))?;
        require_successor(&self.current, next)?;
        let aborted = Self {
            aborts: self
                .aborts
                .checked_add(1)
                .ok_or_else(|| invalid("catalog abort counter exhausted"))?,
            next: None,
            ..self.clone()
        };
        aborted.version()?;
        Ok(aborted)
    }

    pub(super) fn version(&self) -> io::Result<i64> {
        self.turnover
            .validate(self.two_copy, self.is_active(), self.current.large)?;
        self.placement_version()?
            .checked_add(i64::try_from(self.serial()).map_err(invalid)?)
            .ok_or_else(|| invalid("catalog transition counter exhausted"))
    }

    fn placement_version(&self) -> io::Result<i64> {
        let commits = (self.current.added.len() + self.lineage.changes.len()) as u64;
        self.aborts
            .checked_add(commits)
            .and_then(|v| v.checked_mul(2))
            .and_then(|v| v.checked_add(1 + u64::from(self.next.is_some())))
            .and_then(|v| v.checked_sub(u64::from(self.rebuilding().is_some())))
            .and_then(|v| i64::try_from(v).ok())
            .ok_or_else(|| invalid("catalog transition counter exhausted"))
    }

    fn is_active(&self) -> bool {
        self.next.is_none() && self.rebuilding().is_none()
    }

    fn validate_members(&self, base: &Config, listener: u16) -> io::Result<()> {
        if self.two_copy != base.two_copy {
            return Err(invalid("catalog route acknowledgement policy changed"));
        }
        self.version()?;
        let validate = |members: &Members| -> io::Result<()> {
            let ports = members.ports(&base.groups).map_err(invalid)?;
            let mut pins = HashSet::with_capacity(ports.len() * 3);
            if members.large != base.members.large
                || members.ids.len() != ports.len() * 3
                || members
                    .ids
                    .iter()
                    .any(|&pin| pin == [0; 32] || !pins.insert(pin))
                || ports
                    .iter()
                    .flatten()
                    .any(|port| *port == listener || base.endpoints.contains(port))
            {
                return Err(invalid("invalid catalog route generation, pins or ports"));
            }
            Ok(())
        };
        validate(&self.current)?;
        if self.current.generation
            != 1 + (self.current.added.len() + self.lineage.changes.len()) as u64
        {
            return Err(invalid("invalid committed catalog route generation"));
        }
        if let Some(next) = &self.next {
            validate(next)?;
            require_successor(&self.current, next)?;
        }
        self.lineage
            .validate(base, &self.current, self.next.as_ref())
    }
}

fn successor_generation(current: &Members) -> io::Result<u64> {
    current
        .generation
        .checked_add(1)
        .ok_or_else(|| invalid("catalog generation exhausted"))
}

fn require_successor(current: &Members, next: &Members) -> io::Result<()> {
    if next.large != current.large
        || next.generation != successor_generation(current)?
        || next.added.len() >= MAX_GROUPS
        || next.ids.len() > MAX_GROUPS * 3
        || !next
            .added
            .strip_prefix(current.added.as_slice())
            .is_some_and(|tail| tail.len() == 1)
        || !next
            .ids
            .strip_prefix(current.ids.as_slice())
            .is_some_and(|tail| tail.len() == 3)
    {
        return Err(invalid(
            "prepared catalog routes must preserve the current route and append one group",
        ));
    }
    Ok(())
}

fn invalid(message: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

#[cfg(test)]
mod large_protected_tests;
#[cfg(test)]
mod large_tests;
#[cfg(test)]
mod tests;

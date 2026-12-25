//! The authority-only predecessor stored in members.v1 excludes cached
//! direct readers before a replacement can be recorded in the action index.

use super::{
    super::{Ports, live, members, read_layout},
    Members, Result,
};
use forge_service::store::{ReplacementIntent, ReplacementPhase};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

const MAGIC: &[u8] = b"forge-members-replacement-v1\0";
const FIELDS: usize = 8 + 8 + 32 + 32 + 2 + 32;
const MAX_BYTES: usize = members::MAX_BYTES + MAGIC.len() + FIELDS + 32;

#[derive(Debug, PartialEq, Eq)]
pub(in crate::frontend::cluster) struct AuthorityMembership {
    members: Members,
    intent: Option<ReplacementIntent>,
}

impl From<Members> for AuthorityMembership {
    fn from(members: Members) -> Self {
        Self {
            members,
            intent: None,
        }
    }
}

impl AuthorityMembership {
    // The caller holds a placement lease. Edges use Members::snapshot, whose
    // decoder must continue to reject this format even in the current build.
    pub(in crate::frontend::cluster) fn load(dir: &Path, base: &[Ports]) -> Result<Self> {
        let (snapshot, file) = Self::read(dir, base)?;
        file.sync_all()?;
        File::open(dir)?.sync_all()?;
        Ok(snapshot)
    }

    pub(in crate::frontend::cluster) fn members(&self) -> &Members {
        &self.members
    }

    pub(in crate::frontend::cluster) fn intent(&self) -> Option<ReplacementIntent> {
        self.intent
    }

    fn read(dir: &Path, base: &[Ports]) -> Result<(Self, File)> {
        let (bytes, file) = members::read_bytes(dir, MAX_BYTES)?;
        let snapshot = if bytes.starts_with(MAGIC) {
            decode(&bytes, base)?
        } else {
            Members::decode(&bytes, base)?.into()
        };
        Ok((snapshot, file))
    }
}

/// Keep this lease through the redb transaction and for the entire masked
/// route. The base layout's inode stays fixed, including across publication.
pub(in crate::frontend::cluster) struct PlacementLease {
    root: PathBuf,
    file: File,
}

impl PlacementLease {
    pub(in crate::frontend::cluster) fn acquire(root: &Path) -> Result<Self> {
        let root = std::path::absolute(root)?;
        let file = live::exclusive(&root)?;
        Ok(Self { root, file })
    }

    pub(in crate::frontend::cluster) fn load(&self, base: &[Ports]) -> Result<AuthorityMembership> {
        self.check_layout(base)?;
        AuthorityMembership::load(&self.root, base)
    }

    /// The coordinator must hold the action-store transition exclusion and
    /// validate the predecessor and absence of a growth prepare first. Begin
    /// the exact redb intent only after this call returns successfully.
    #[allow(
        dead_code,
        reason = "running replacement start will call this after transport drain gates land"
    )]
    pub(in crate::frontend::cluster) fn publish(
        &self,
        base: &[Ports],
        intent: ReplacementIntent,
    ) -> Result<()> {
        self.publish_with(base, intent, File::sync_all)
    }

    fn publish_with(
        &self,
        base: &[Ports],
        intent: ReplacementIntent,
        sync: impl Fn(&File) -> io::Result<()>,
    ) -> Result<()> {
        self.check_layout(base)?;
        let (current, file) = AuthorityMembership::read(&self.root, base)?;
        if let Some(existing) = current.intent {
            if existing != intent {
                return Err("membership envelope belongs to a different replacement intent".into());
            }
            // Rename may have succeeded before a lost directory sync. A
            // retry must establish both barriers before returning success.
            sync(&file)?;
            sync(&File::open(&self.root)?)?;
        } else {
            let bytes = encode(&current.members, base, intent)?;
            members::publish_bytes(&self.root, &bytes, sync)?;
        }
        Ok(())
    }

    /// Publish the canonical predecessor after the durable restore handoff.
    /// The caller keeps both the lease and its exclusive Store borrow through
    /// strict reload and finalization. Retrying a lost sync is safe.
    #[allow(
        dead_code,
        reason = "the live abort coordinator calls this after draining"
    )]
    pub(in crate::frontend::cluster) fn restore_predecessor(
        &self,
        base: &[Ports],
        store: &mut crate::Store,
        intent: ReplacementIntent,
    ) -> Result<()> {
        self.restore_with(base, store, intent, File::sync_all)
    }

    fn restore_with(
        &self,
        base: &[Ports],
        store: &mut crate::Store,
        intent: ReplacementIntent,
        sync: impl Fn(&File) -> io::Result<()>,
    ) -> Result<()> {
        self.check_layout(base)?;
        let active = store.replacement_state()?.active;
        if !active
            .is_some_and(|row| row.intent == intent && row.phase == ReplacementPhase::Restoring)
        {
            return Err("predecessor restore requires the exact durable handoff".into());
        }
        let (current, file) = AuthorityMembership::read(&self.root, base)?;
        if current.members.replacement_receipt(base, intent.plan)? != intent.plan.current {
            return Err("restore cannot overwrite the replacement successor".into());
        }
        match current.intent {
            Some(existing) if existing == intent => {
                let bytes = current.members.encode(base)?;
                members::publish_bytes(&self.root, &bytes, sync)?;
            }
            Some(_) => return Err("restore envelope differs from the durable handoff".into()),
            None => {
                sync(&file)?;
                sync(&File::open(&self.root)?)?;
            }
        }
        Ok(())
    }

    fn check_layout(&self, base: &[Ports]) -> Result<()> {
        let pinned = self.file.metadata()?;
        let current = fs::symlink_metadata(self.root.join("placement.v1"))?;
        if !current.is_file()
            || (pinned.dev(), pinned.ino()) != (current.dev(), current.ino())
            || read_layout(self.root.to_str().ok_or("invalid action directory path")?)? != base
        {
            return Err("replacement placement changed under lease".into());
        }
        Ok(())
    }
}

fn encode(members: &Members, base: &[Ports], intent: ReplacementIntent) -> Result<Vec<u8>> {
    let plan = intent.plan;
    if intent.id == 0
        || members.replacement_plan(base, plan.group, plan.slot, plan.candidate)? != plan
    {
        return Err("invalid predecessor replacement envelope".into());
    }
    let predecessor = members.encode(base)?;
    let mut bytes = Vec::with_capacity(MAGIC.len() + FIELDS + predecessor.len() + 32);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&intent.id.to_le_bytes());
    bytes.extend_from_slice(&plan.current.0.to_le_bytes());
    bytes.extend_from_slice(&plan.current.1);
    bytes.extend_from_slice(&plan.next.1);
    bytes.extend([plan.group, plan.slot]);
    bytes.extend_from_slice(&plan.candidate);
    bytes.extend_from_slice(&predecessor);
    bytes.extend_from_slice(&seal(&bytes));
    Ok(bytes)
}

fn seal(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    let (part, rest) = bytes
        .split_first_chunk()
        .ok_or("short replacement envelope")?;
    *bytes = rest;
    Ok(*part)
}

fn decode(bytes: &[u8], base: &[Ports]) -> Result<AuthorityMembership> {
    let (body, checksum) = bytes
        .split_last_chunk::<32>()
        .ok_or("short replacement envelope")?;
    if bytes.len() > MAX_BYTES || seal(body) != *checksum {
        return Err("invalid replacement envelope length or checksum".into());
    }
    let mut fields = body
        .strip_prefix(MAGIC)
        .ok_or("unsupported replacement envelope")?;
    let id = u64::from_le_bytes(take(&mut fields)?);
    let current = (u64::from_le_bytes(take(&mut fields)?), take(&mut fields)?);
    let successor = take(&mut fields)?;
    let [group, slot] = take(&mut fields)?;
    let candidate = take(&mut fields)?;
    let members = Members::decode(fields, base)?;
    let plan = members.replacement_plan(base, group, slot, candidate)?;
    if id == 0 || current != plan.current || successor != plan.next.1 {
        return Err("replacement envelope differs from predecessor or successor pins".into());
    }
    Ok(AuthorityMembership {
        members,
        intent: Some(ReplacementIntent { id, plan }),
    })
}

#[cfg(test)]
mod tests;

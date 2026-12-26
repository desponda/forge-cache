//! Pin the supervisor's scratch parent and two slots through the whole pool
//! lifecycle. Each worker alone owns its slot's spool lease and reservations.
use super::{Result, SPOOL_SETTING};
use crate::frontend::spool_lease::SpoolLease;
use forge_service::store::LARGE_OBJECT_LIMIT;
use rustix::{
    fs::{CWD, Dir, Mode, OFlags, ResolveFlags, openat2},
    process::geteuid,
};
use std::{
    fs::{self, File},
    os::unix::fs::MetadataExt,
    path::{Component, Path, PathBuf},
};

const NAMES: [&str; 2] = ["worker-0", "worker-1"];
const FILES: usize = 2;
const BYTES: u64 = FILES as u64 * LARGE_OBJECT_LIMIT as u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Identity {
    device: u64,
    inode: u64,
}

fn identity(directory: &File, private: bool) -> Result<Identity> {
    let meta = directory.metadata()?;
    let forbidden = if private { 0o077 } else { 0o022 };
    if !meta.is_dir() || meta.uid() != geteuid().as_raw() || meta.mode() & forbidden != 0 {
        return Err(
            "quorum-pool scratch requires private directories owned by its effective UID".into(),
        );
    }
    Ok(Identity {
        device: meta.dev(),
        inode: meta.ino(),
    })
}

fn open_parent(path: &Path) -> Result<File> {
    if !path.is_absolute() || path.components().any(|c| c == Component::ParentDir) {
        return Err(
            "quorum-pool scratch requires an absolute path without parent traversal".into(),
        );
    }
    Ok(File::from(
        openat2(
            CWD,
            path,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
            ResolveFlags::NO_SYMLINKS,
        )
        .map_err(|error| {
            format!(
                "open quorum-pool scratch parent {}: {error}",
                path.display()
            )
        })?,
    ))
}

fn open_slot(parent: &File, slot: usize) -> Result<File> {
    let name = *NAMES.get(slot).ok_or("invalid quorum-pool scratch slot")?;
    Ok(File::from(
        openat2(
            parent,
            name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
            // Reject symlink escapes and even bind mounts on the same filesystem.
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_XDEV,
        )
        .map_err(|error| format!("open quorum-pool scratch slot {name}: {error}"))?,
    ))
}

fn require_empty(directory: &File) -> Result<()> {
    for entry in Dir::read_from(directory)? {
        if !matches!(entry?.file_name().to_bytes(), b"." | b"..") {
            return Err("quorum-pool scratch slot contains a named entry".into());
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Pin {
    slot: usize,
    parent: Identity,
    directory: Identity,
}

impl Pin {
    fn encode(self) -> String {
        format!(
            "{}:{}:{}:{}:{}",
            self.slot,
            self.parent.device,
            self.parent.inode,
            self.directory.device,
            self.directory.inode,
        )
    }

    fn parse(text: &str) -> Result<Self> {
        // All fields are unsigned decimal and there are exactly five.
        let mut fields = text.split(':');
        let mut integer = || -> Result<u64> {
            Ok(fields
                .next()
                .ok_or("missing quorum-pool scratch identity field")?
                .parse()?)
        };
        let pin = Self {
            slot: usize::try_from(integer()?)?,
            parent: Identity {
                device: integer()?,
                inode: integer()?,
            },
            directory: Identity {
                device: integer()?,
                inode: integer()?,
            },
        };
        if pin.slot >= NAMES.len() || pin.encode() != text {
            return Err("malformed quorum-pool scratch identity".into());
        }
        Ok(pin)
    }

    fn check(self, parent: &File, directory: &File) -> Result<()> {
        if identity(parent, true)? != self.parent || identity(directory, false)? != self.directory {
            return Err("quorum-pool scratch directory changed".into());
        }
        Ok(())
    }
}

pub(super) struct Scratch {
    path: PathBuf,
    parent: File,
    slots: [File; 2],
}

impl Scratch {
    pub(super) fn open(path: &Path, config: &Path) -> Result<Self> {
        let parent = open_parent(path)?;
        let parent_id = identity(&parent, true)?;
        // Compare directory identities so a bind alias of a bootstrap
        // ancestor cannot masquerade as a separate scratch parent.
        let config = config.canonicalize()?;
        for ancestor in config.ancestors().skip(1) {
            let meta = fs::metadata(ancestor)?;
            if (meta.dev(), meta.ino()) == (parent_id.device, parent_id.inode) {
                return Err("quorum-pool scratch must be separate from the bootstrap file".into());
            }
        }
        parent.try_lock().map_err(|error| {
            format!(
                "lock quorum-pool scratch parent {}: {error}",
                path.display()
            )
        })?;
        let slots = [open_slot(&parent, 0)?, open_slot(&parent, 1)?];
        let left = identity(&slots[0], false)?;
        let right = identity(&slots[1], false)?;
        if left == right || left == parent_id || right == parent_id {
            return Err("quorum-pool scratch slots must be distinct directories".into());
        }
        let scratch = Self {
            path: path.to_path_buf(),
            parent,
            slots,
        };
        // Probe each slot before binding the listener. The worker acquires
        // the real lease after launch. An intervening holder causes refusal.
        for slot in 0..NAMES.len() {
            let (path, pin) = scratch.handoff(slot)?;
            drop(
                worker_lease(&path, &pin)
                    .map_err(|error| format!("quorum-pool scratch slot {slot}: {error}"))?,
            );
        }
        Ok(scratch)
    }

    pub(super) fn handoff(&self, slot: usize) -> Result<(PathBuf, String)> {
        let name = NAMES.get(slot).ok_or("invalid quorum-pool scratch slot")?;
        let pin = Pin {
            slot,
            parent: identity(&self.parent, true)?,
            directory: identity(&self.slots[slot], false)?,
        };
        // Keep the original descriptors open to rule out inode reuse. Check
        // the visible names as well before starting or accepting a worker.
        let parent = open_parent(&self.path)?;
        let directory = open_slot(&parent, slot)?;
        pin.check(&parent, &directory)?;
        Ok((self.path.join(name), pin.encode()))
    }
}

pub(super) fn worker_lease(path: &Path, ticket: &str) -> Result<SpoolLease> {
    let pin = Pin::parse(ticket)?;
    let parent_path = path.parent().ok_or("missing quorum-pool scratch parent")?;
    if path.file_name().and_then(|name| name.to_str()) != Some(NAMES[pin.slot]) {
        return Err(
            format!("{SPOOL_SETTING} does not name the assigned quorum-pool worker slot").into(),
        );
    }
    let parent = open_parent(parent_path)?;
    let directory = open_slot(&parent, pin.slot)?;
    pin.check(&parent, &directory)?;
    require_empty(&directory)?;
    // inherit() verifies the visible worker pathname and exclusively locks
    // this exact descriptor before its probe or any reservations.
    let lease = SpoolLease::inherit(path, directory, FILES, BYTES)?;
    // A path change during the probe cannot be allowed to announce readiness.
    let parent = open_parent(parent_path)?;
    pin.check(&parent, &open_slot(&parent, pin.slot)?)?;
    Ok(lease)
}

#[cfg(test)]
mod tests;

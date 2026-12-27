//! Hold one directory lock across the operation. A pin to the open
//! directory keeps the index, manifest, staging file and rename together
//! even if a mount or directory moves during the remote owner probes.
use super::{Result, Roster};
use crate::Store;
use rustix::fs::{Mode, OFlags, open};
use std::{
    fs::File,
    os::{fd::AsRawFd, unix::fs::MetadataExt},
    path::Path,
};

pub(super) struct Authority<'a> {
    named: &'a Path,
    directory: File,
    pinned: String,
}

impl<'a> Authority<'a> {
    pub(super) fn lock(path: &'a Path) -> Result<Self> {
        let directory = File::from(open(
            path,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        directory.try_lock()?;
        let pinned = format!("/proc/self/fd/{}", directory.as_raw_fd());
        let locked = Self {
            named: path,
            directory,
            pinned,
        };
        locked.check_name()?;
        Ok(locked)
    }

    pub(super) fn root(&self) -> &Path {
        Path::new(&self.pinned)
    }

    pub(super) fn check_name(&self) -> Result<()> {
        let current = self.named.symlink_metadata()?;
        let locked = self.directory.metadata()?;
        if !current.is_dir() || current.ino() != locked.ino() || current.dev() != locked.dev() {
            return Err("disposable action directory changed".into());
        }
        Ok(())
    }

    pub(super) fn check_authority(&self) -> Result<()> {
        use forge_service::store::{STANDARD_INDEX_FILE, STORE_SEGMENT_FILE};
        self.check_name()?;
        // An offline hard-linked copy has its own directory lock. A
        // manifest rename there must never advance the original's receipt.
        for name in ["placement.v1", STANDARD_INDEX_FILE, STORE_SEGMENT_FILE] {
            let item = self.root().join(name).symlink_metadata()?;
            if !item.is_file() || item.nlink() != 1 {
                return Err("disposable authority requires private regular files".into());
            }
        }
        Ok(())
    }

    pub(super) fn store(&self, existing: bool) -> Result<Store> {
        crate::open_local_store_mode(&self.pinned, existing)
    }

    pub(super) fn sync(&self) -> Result<()> {
        self.directory.sync_all()?;
        self.check_name()
    }

    pub(super) fn open(dir: &'a str) -> Result<(Roster, Store, Self)> {
        let locked = Self::lock(Path::new(dir))?;
        locked.check_authority()?;
        let manifest = super::super::members::lock(locked.root(), true)?;
        let roster = Roster::read(&manifest)?;
        let mut store = locked.store(true)?;
        if store.member_id()?.is_some() || !store.pending_repairs(None)?.is_empty() {
            return Err("invalid disposable action authority".into());
        }
        let current = (roster.generation(), roster.fingerprint()?);
        let accepted = store
            .placement_receipt()?
            .ok_or("missing disposable placement receipt")?;
        if current != accepted {
            let prior = roster
                .predecessor()?
                .ok_or("disposable placement rollback")?;
            if (prior.generation(), prior.fingerprint()?) != accepted {
                return Err("unexpected disposable placement predecessor".into());
            }
            // A process can die after rename but before the directory sync.
            // Sync the observed name before committing a successor receipt.
            manifest.sync_all()?;
            locked.sync()?;
        }
        // This cannot initialize a missing receipt or adopt an unprepared
        // successor. If the old name survived, retire its pending change.
        store.resume_placement(current.0, current.1)?;
        locked.check_authority()?;
        Ok((roster, store, locked))
    }
}

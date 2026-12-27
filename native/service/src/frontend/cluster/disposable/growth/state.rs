//! Durable, append-only control state for one disposable CAS expansion.

mod enrollment;
mod rotations;

use super::manifest::parse_seal;
use super::{Fleet, Layout, Phase, Result, decode, receipts, seal};
use rustix::{
    fs::{AtFlags, Dir, FileType, Mode, OFlags, fstat, mkdirat, open, openat, statat},
    io::Errno,
};
use std::{
    ffi::OsStr,
    fs::File,
    io::{Read, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

const IDENTITY: &str = "identity";
const MEMBERS: &str = "members";
const STAGE: &str = "stage";
const ACTIVE: &str = "active";
const MAX_RECORD: usize = 2048;
const DIR: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

pub(super) struct State {
    path: PathBuf,
    directory: File,
    base: [u8; 32],
    fleet: Option<Fleet>,
    rolling: bool,
}

impl State {
    pub(super) fn create(map: &Layout, root: &Path) -> Result<()> {
        Self::create_record(map, root, &seal(map.digest, None))
    }

    fn create_record(map: &Layout, root: &Path, identity: &[u8]) -> Result<()> {
        let (parent, name) = parent(root)?;
        mkdirat(&parent, name, Mode::from_raw_mode(0o700))?;
        let directory = File::from(openat(&parent, name, DIR, Mode::empty())?);
        let state = Self {
            path: std::path::absolute(root)?,
            directory,
            base: map.digest,
            fleet: None,
            rolling: false,
        };
        state.check()?;
        state.publish(IDENTITY, ".identity.pending", identity)?;
        parent.sync_all()?;
        state.check()
    }

    pub(super) fn open(map: &Layout, root: &Path) -> Result<Self> {
        let mut state = Self::directory(map, root)?;
        state.fleet = state.membership()?;
        state.directory.sync_all()?;
        state.check()?;
        Ok(state)
    }

    // Only enrollment may use a root without a complete membership.
    fn directory(map: &Layout, root: &Path) -> Result<Self> {
        let (parent, name) = parent(root)?;
        let mut state = Self {
            path: std::path::absolute(root)?,
            directory: File::from(openat(&parent, name, DIR, Mode::empty())?),
            base: map.digest,
            fleet: None,
            rolling: false,
        };
        state.check()?;
        state.recognize_mode(map)?;
        state.check_entries()?;
        parent.sync_all()?;
        state.check()?;
        Ok(state)
    }

    pub(super) fn check(&self) -> Result<()> {
        let named = self.path.symlink_metadata()?;
        let opened = self.directory.metadata()?;
        if !named.is_dir() || (named.dev(), named.ino()) != (opened.dev(), opened.ino()) {
            return Err("disposable growth root changed".into());
        }
        Ok(())
    }

    // Check once per control tick without opening, reading or syncing
    // existing records. The subsequent phase read verifies all bytes.
    pub(super) fn advanced(&self, prepared: bool) -> Result<bool> {
        let next = if prepared { ACTIVE } else { STAGE };
        match statat(&self.directory, next, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) => Ok(true),
            Err(Errno::NOENT) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    pub(super) fn phase(&self, map: &Layout) -> Result<Phase> {
        self.check()?;
        if map.digest != self.base {
            return Err("growth root is bound to a different layout".into());
        }
        if self.fleet.is_some() && self.membership()? != self.fleet {
            return Err("live fleet membership changed".into());
        }
        // Read activation first. If it exists, the immutable stage must
        // already exist. Otherwise a concurrent activation may be observed
        // on the next sample, but can never appear without a complete stage.
        let active = self.read(ACTIVE)?;
        let phase = match (self.read(STAGE)?, active) {
            (None, None) => Phase::Base,
            (None, Some(_)) => return Err("growth activation without a stage".into()),
            (Some((bytes, file)), active) => {
                let stage = self.decode_stage(map, &bytes)?;
                file.sync_all()?;
                let phase = if let Some((bytes, activation)) = active {
                    if self.activation(stage.id) != bytes {
                        return Err("growth activation identifies a different stage".into());
                    }
                    activation.sync_all()?;
                    Phase::Active(stage)
                } else {
                    Phase::Prepared(stage)
                };
                self.directory.sync_all()?;
                phase
            }
        };
        self.check()?;
        Ok(phase)
    }

    pub(super) fn prepare(&self, map: &Layout, stage_bytes: &[u8]) -> Result<()> {
        if !matches!(self.phase(map)?, Phase::Base) {
            return Err("growth is already prepared or active".into());
        }
        if stage_bytes.len() > MAX_RECORD {
            return Err("growth stage exceeds the record limit".into());
        }
        self.decode_stage(map, stage_bytes)?;
        self.publish(STAGE, ".stage.pending", stage_bytes)
    }

    pub(super) fn activate(
        &self,
        map: &Layout,
        expected: [u8; 32],
        reports: &[String],
    ) -> Result<()> {
        let guard = self.lock_file()?;
        guard.try_lock()?;
        let Phase::Prepared(stage) = self.phase(map)? else {
            return Err("growth activation requires a prepared stage".into());
        };
        if stage.id != expected {
            return Err("growth activation requires the exact stage ID".into());
        }
        if let Some(fleet) = &self.fleet {
            receipts::require(map, &stage, fleet, reports, false)?;
        } else if !reports.is_empty() {
            return Err("unexpected fleet receipts on a local root".into());
        }
        self.publish(ACTIVE, ".active.pending", &self.activation(expected))
    }

    pub(super) fn share(&self) -> Result<File> {
        let guard = self.lock_file()?;
        guard.try_lock_shared()?;
        self.check()?;
        Ok(guard)
    }

    pub(super) fn adoption(&self) -> Result<File> {
        self.check()?;
        let (stage, _) = self.open_record(STAGE)?.ok_or("missing growth stage")?;
        self.check()?;
        Ok(stage)
    }

    pub(super) fn lock_file(&self) -> Result<File> {
        self.check()?;
        // A dup would share the existing open file description and could
        // convert another caller's lock instead of contending with it.
        Ok(File::from(openat(
            &self.directory,
            ".",
            DIR,
            Mode::empty(),
        )?))
    }

    fn check_entries(&self) -> Result<()> {
        for entry in Dir::read_from(&self.directory)? {
            match entry?.file_name().to_bytes() {
                b"." | b".." | b"identity" | b".identity.pending" | b"members"
                | b".members.pending" => {}
                b"stage" | b"active" | b".stage.pending" | b".active.pending" if !self.rolling => {}
                b"head" | b".head.pending" if self.rolling => {}
                _ => return Err("unexpected entry in disposable growth root".into()),
            }
        }
        Ok(())
    }

    fn record_limit(&self, name: &str) -> usize {
        if self.rolling && name == rotations::HEAD {
            super::WIDE_HEAD_BYTES
        } else {
            MAX_RECORD
        }
    }

    fn publish(&self, name: &str, pending: &str, bytes: &[u8]) -> Result<()> {
        self.check()?;
        if bytes.is_empty() || bytes.len() > self.record_limit(name) {
            return Err("invalid disposable growth record length".into());
        }
        // Only the exclusive creator can publish this temporary name. A
        // failed attempt leaves evidence for the operator and never takes over
        // another attempt's pending file.
        let mut file = File::from(openat(
            &self.directory,
            pending,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::RUSR | Mode::WUSR,
        )?);
        file.write_all(bytes)?;
        file.sync_all()?;
        self.check()?;
        if name == rotations::HEAD && self.rolling {
            rustix::fs::renameat(&self.directory, pending, &self.directory, name)?;
        } else {
            commit_name(&self.directory, pending, name)?;
        }
        self.directory.sync_all()?;
        self.check()
    }

    fn read(&self, name: &str) -> Result<Option<(Vec<u8>, File)>> {
        let Some((file, length)) = self.open_record(name)? else {
            return Ok(None);
        };
        let mut bytes = Vec::new();
        (&file).take(length as u64 + 1).read_to_end(&mut bytes)?;
        if bytes.len() != length {
            return Err("growth record changed during read".into());
        }
        Ok(Some((bytes, file)))
    }

    fn open_record(&self, name: &str) -> Result<Option<(File, usize)>> {
        let before = match statat(&self.directory, name, AtFlags::SYMLINK_NOFOLLOW) {
            Err(Errno::NOENT) => return Ok(None),
            result => result?,
        };
        let length = usize::try_from(before.st_size)
            .ok()
            .filter(|size| (1..=self.record_limit(name)).contains(size))
            .ok_or("invalid disposable growth record length")?;
        if !FileType::from_raw_mode(before.st_mode).is_file() || before.st_nlink != 1 {
            return Err("expected a private regular growth record".into());
        }
        let file = File::from(openat(
            &self.directory,
            name,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
            Mode::empty(),
        )?);
        let opened = fstat(&file)?;
        if (
            before.st_dev,
            before.st_ino,
            before.st_size,
            before.st_nlink,
        ) != (
            opened.st_dev,
            opened.st_ino,
            opened.st_size,
            opened.st_nlink,
        ) {
            return Err("growth record changed during open".into());
        }
        Ok(Some((file, length)))
    }
}

#[cfg(target_os = "linux")]
fn commit_name(directory: &File, pending: &str, name: &str) -> Result<()> {
    use rustix::fs::{RenameFlags, renameat_with};
    renameat_with(directory, pending, directory, name, RenameFlags::NOREPLACE)?;
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn commit_name(_: &File, _: &str, _: &str) -> Result<()> {
    Err("disposable live growth requires Linux".into())
}

fn parent(path: &Path) -> Result<(File, &OsStr)> {
    let name = path
        .file_name()
        .filter(|name| {
            path.as_os_str()
                .as_encoded_bytes()
                .rsplit(|&c| c == b'/')
                .next()
                == Some(name.as_encoded_bytes())
        })
        .ok_or("expected a named disposable growth directory")?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok((File::from(open(parent, DIR, Mode::empty())?), name))
}

#[cfg(all(test, target_os = "linux"))]
mod tests;

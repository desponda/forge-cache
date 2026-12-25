//! Request-scoped placement locks for edges on the same Linux filesystem.
use rustix::fs::{AtFlags, Mode, OFlags, Stat, fstat, open, openat, stat, statat};
use std::{
    fs::{File, TryLockError},
    io,
    path::{Path, PathBuf},
};

const LAYOUT: &str = "placement.v1";
const MEMBERS: &str = "members.v1";
const PIN: OFlags = OFlags::PATH.union(OFlags::CLOEXEC);
const DIRECTORY_LOCK: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::CLOEXEC);

pub(in crate::frontend::cluster) enum Read {
    Current(File),
    /// Revalidate and capture the new membership while holding this guard.
    Changed(File),
    Busy,
}

pub(in crate::frontend::cluster) struct LeaseIndex {
    path: PathBuf,
    directory: File,
    root: Stat,
    layout: Pin,
    members: Pin,
}

struct Pin {
    _file: File,
    stat: Stat,
}

impl Pin {
    fn capture(directory: &File, name: &str) -> io::Result<Self> {
        let file = File::from(openat(
            directory,
            name,
            PIN | OFlags::NOFOLLOW,
            Mode::empty(),
        )?);
        let stat = regular(fstat(&file)?)?;
        Ok(Self { _file: file, stat })
    }
}

/// Announce publication before seeking the exclusive placement lock.
/// Retain the returned guard while existing placement leases drain.
pub(in crate::frontend::cluster) fn try_intent(root: &Path) -> io::Result<File> {
    let directory = File::from(open(root, DIRECTORY_LOCK, Mode::empty())?);
    directory.try_lock().map_err(io::Error::from)?;
    check_directory(root, &fstat(&directory)?)?;
    Ok(directory)
}

impl LeaseIndex {
    pub(super) fn root(&self) -> &Path {
        &self.path
    }

    /// Callers must validate the snapshot or delegate if publication is busy.
    /// Keep the directory and both files open so their identities cannot be
    /// recycled while this route is live.
    pub(in crate::frontend::cluster) fn capture(root: &Path) -> io::Result<Self> {
        let path = std::path::absolute(root)?;
        let directory = File::from(open(&path, PIN | OFlags::DIRECTORY, Mode::empty())?);
        let index = Self {
            path,
            root: fstat(&directory)?,
            layout: Pin::capture(&directory, LAYOUT)?,
            members: Pin::capture(&directory, MEMBERS)?,
            directory,
        };
        index.check_namespace()?;
        Ok(index)
    }

    pub(in crate::frontend::cluster) fn try_read(&self) -> io::Result<Read> {
        // flock alone admits fresh readers past a queued placement writer.
        // Take a brief directory lease so intent can stop new handoffs while
        // established placement leases drain. Open independent descriptions
        // because duplicated descriptors would share their flock.
        let admission = File::from(openat(&self.directory, ".", DIRECTORY_LOCK, Mode::empty())?);
        match admission.try_lock_shared() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                self.check_namespace()?;
                return Ok(Read::Busy);
            }
            Err(TryLockError::Error(error)) => return Err(error),
        }

        let guard = File::from(openat(
            &self.directory,
            LAYOUT,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOFOLLOW,
            Mode::empty(),
        )?);
        check_layout(&self.layout.stat, &regular(fstat(&guard)?)?)?;
        let locked = guard.try_lock_shared();
        drop(admission);
        self.check_namespace()?;
        match locked {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(Read::Busy),
            Err(TryLockError::Error(error)) => return Err(error),
        }

        let members = entry(&self.directory, MEMBERS)?;
        // The publisher renames a fresh member file under the exclusive
        // lock. Its new identity signals that the caller must parse and
        // validate it before routing.
        if !same_file(&members, &self.members.stat) {
            return Ok(Read::Changed(guard));
        }
        if !same_contents_stamp(&members, &self.members.stat) {
            return Err(invalid("membership file modified in place"));
        }
        Ok(Read::Current(guard))
    }

    fn check_namespace(&self) -> io::Result<()> {
        check_directory(&self.path, &self.root)?;
        check_layout(&self.layout.stat, &entry(&self.directory, LAYOUT)?)
    }
}

fn entry(directory: &File, name: &str) -> io::Result<Stat> {
    regular(statat(directory, name, AtFlags::SYMLINK_NOFOLLOW)?)
}

fn regular(stat: Stat) -> io::Result<Stat> {
    if !rustix::fs::FileType::from_raw_mode(stat.st_mode).is_file() {
        return Err(invalid("placement and membership must be regular files"));
    }
    Ok(stat)
}

fn same_file(left: &Stat, right: &Stat) -> bool {
    left.st_dev == right.st_dev && left.st_ino == right.st_ino
}

fn same_contents_stamp(left: &Stat, right: &Stat) -> bool {
    (left.st_size, left.st_mtime, left.st_mtime_nsec)
        == (right.st_size, right.st_mtime, right.st_mtime_nsec)
}

fn check_directory(path: &Path, expected: &Stat) -> io::Result<()> {
    if !same_file(&stat(path)?, expected) {
        return Err(invalid("action directory replaced"));
    }
    Ok(())
}

fn check_layout(expected: &Stat, observed: &Stat) -> io::Result<()> {
    if !same_file(expected, observed) || !same_contents_stamp(expected, observed) {
        return Err(invalid("base placement file replaced or modified"));
    }
    Ok(())
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests;

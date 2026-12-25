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

impl LeaseIndex {
    /// The caller already holds the shared lock while validating its route.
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
        // Open a separate description for each guard. Duplicating a retained
        // descriptor would share its flock and couple unrelated requests.
        let guard = File::from(openat(
            &self.directory,
            LAYOUT,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOFOLLOW,
            Mode::empty(),
        )?);
        check_layout(&self.layout.stat, &regular(fstat(&guard)?)?)?;
        let locked = guard.try_lock_shared();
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
        if !same_file(&stat(&self.path)?, &self.root) {
            return Err(invalid("action directory replaced"));
        }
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
mod tests {
    use super::*;
    use crate::{cas_dir::Dir, frontend::cluster::members};
    use std::{fs, os::unix::fs::symlink};

    fn initialize(root: &Path) {
        fs::write(root.join(LAYOUT), b"base layout").unwrap();
        fs::write(root.join(MEMBERS), b"first members").unwrap();
    }

    fn capture(root: &Path) -> LeaseIndex {
        let _guard = members::lock(root, true).unwrap();
        LeaseIndex::capture(root).unwrap()
    }

    #[test]
    fn leases_are_independent_and_conflict_with_exclusive_publication() {
        let dir = Dir::new();
        initialize(&dir.0);
        let index = capture(&dir.0);
        let Read::Current(first) = index.try_read().unwrap() else {
            panic!("expected the first shared guard");
        };
        let Read::Current(second) = index.try_read().unwrap() else {
            panic!("expected an independent shared guard");
        };
        drop(first);
        assert!(members::lock(&dir.0, false).is_err());
        drop(second);

        let writer = members::lock(&dir.0, false).unwrap();
        assert!(matches!(index.try_read().unwrap(), Read::Busy));
        fs::write(dir.0.join("members.pending"), b"second members").unwrap();
        fs::rename(dir.0.join("members.pending"), dir.0.join(MEMBERS)).unwrap();
        assert!(matches!(index.try_read().unwrap(), Read::Busy));
        drop(writer);

        let Read::Changed(guard) = index.try_read().unwrap() else {
            panic!("membership rename must require refresh");
        };
        assert!(members::lock(&dir.0, false).is_err());
        let refreshed = LeaseIndex::capture(&dir.0).unwrap();
        drop(guard);
        assert!(matches!(refreshed.try_read().unwrap(), Read::Current(_)));
        assert!(members::lock(&dir.0, false).is_ok());
    }

    #[test]
    fn replaced_root_and_layout_are_errors_even_with_identical_files() {
        let dir = Dir::new();
        let root = dir.0.join("authority");
        fs::create_dir(&root).unwrap();
        initialize(&root);
        let index = capture(&root);

        let previous_root = dir.0.join("previous");
        fs::rename(&root, &previous_root).unwrap();
        fs::create_dir(&root).unwrap();
        // Even with the exact inodes linked into the replacement directory,
        // the old route cannot serve under a different authority path.
        for name in [LAYOUT, MEMBERS] {
            fs::hard_link(previous_root.join(name), root.join(name)).unwrap();
        }
        assert!(matches!(index.try_read(), Err(e) if e.kind() == io::ErrorKind::InvalidData));
        fs::remove_dir_all(&root).unwrap();
        fs::rename(&previous_root, &root).unwrap();
        assert!(matches!(index.try_read().unwrap(), Read::Current(_)));

        let replacement = root.join("layout.pending");
        fs::write(&replacement, b"base layout").unwrap();
        fs::rename(replacement, root.join(LAYOUT)).unwrap();
        let writer = members::lock(&root, false).unwrap();
        assert!(matches!(index.try_read(), Err(e) if e.kind() == io::ErrorKind::InvalidData));
        drop(writer);
    }

    #[test]
    fn invalid_member_paths_and_in_place_writes_fail_closed() {
        let dir = Dir::new();
        initialize(&dir.0);
        let index = capture(&dir.0);
        let path = dir.0.join(MEMBERS);
        fs::write(&path, b"truncated").unwrap();
        assert!(matches!(index.try_read(), Err(e) if e.kind() == io::ErrorKind::InvalidData));
        fs::remove_file(&path).unwrap();
        assert!(matches!(index.try_read(), Err(e) if e.kind() == io::ErrorKind::NotFound));
        symlink(LAYOUT, path).unwrap();
        assert!(matches!(index.try_read(), Err(e) if e.kind() == io::ErrorKind::InvalidData));
        assert!(LeaseIndex::capture(&dir.0).is_err());
    }
}

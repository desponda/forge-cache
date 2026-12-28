use super::{Result, sha};
use rustix::fs::{AtFlags, CWD, Mode, OFlags, RenameFlags, linkat, open, openat, renameat_with};
use std::{
    fs::{self, DirBuilder, File},
    io::{ErrorKind, Read, Write},
    os::fd::AsRawFd,
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
};

const INTENT_LIMIT: usize = 128 * 1024;
pub(super) const RECEIPT_LIMIT: usize = 2048;

pub(super) fn read(path: &Path, limit: usize) -> Result<Option<Vec<u8>>> {
    let file = match open(
        path,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => File::from(fd),
        Err(rustix::io::Errno::NOENT) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if !file.metadata()?.is_file() {
        return Err("expected a regular file".into());
    }
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err("operation input exceeds its byte limit".into());
    }
    Ok(Some(bytes))
}

pub(super) struct Journal {
    pub(super) path: PathBuf,
    lock: File,
}

impl Drop for Journal {
    fn drop(&mut self) {
        // A concurrently forked child can still hold this open file
        // description until exec, despite CLOEXEC. Release the lock when
        // the journal ends instead of waiting for the last descriptor.
        let _ = self.lock.unlock();
    }
}

impl Journal {
    pub(super) fn open(path: PathBuf) -> Result<Self> {
        let lock = File::from(open(
            &path,
            OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::RDONLY | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        let meta = lock.metadata()?;
        if meta.uid() != rustix::process::geteuid().as_raw() || meta.mode() & 0o777 != 0o700 {
            return Err("operation directory must be owned by the caller with mode 0700".into());
        }
        lock.try_lock()
            .map_err(|error| format!("operation directory unavailable: {error}"))?;
        Ok(Self { path, lock })
    }

    pub(super) fn create(path: PathBuf, intent: &[u8]) -> Result<Self> {
        let parent = path.parent().ok_or("missing operation directory parent")?;
        let mut nonce = [0; 8];
        File::open("/dev/urandom")?.read_exact(&mut nonce)?;
        let stage = parent.join(format!(
            ".rolling-expand-{:016x}",
            u64::from_le_bytes(nonce)
        ));
        DirBuilder::new().mode(0o700).create(&stage)?;
        let mut journal = Self::open(stage.clone())?;
        let sealed = format!("{}\n", sha(intent));
        let bytes = [sealed.as_bytes(), intent].concat();
        journal.keep("intent", &bytes, INTENT_LIMIT)?;
        // No serving command runs until the complete intent is visible at
        // the requested directory and the parent rename is durable.
        renameat_with(CWD, &stage, CWD, &path, RenameFlags::NOREPLACE)?;
        File::open(parent)?.sync_all()?;
        journal.path = path;
        Ok(journal)
    }

    pub(super) fn check(&self) -> Result<()> {
        let current = fs::symlink_metadata(&self.path)?;
        let original = self.lock.metadata()?;
        if !current.is_dir() || (current.dev(), current.ino()) != (original.dev(), original.ino()) {
            return Err("operation directory changed".into());
        }
        Ok(())
    }

    pub(super) fn intent(&self) -> Result<Vec<u8>> {
        self.check()?;
        let raw = read(&self.path.join("intent"), INTENT_LIMIT)?
            .ok_or("no published intent; preserve this directory and inspect live status")?;
        let (seal, body) = raw.split_at(
            raw.iter()
                .position(|&b| b == b'\n')
                .ok_or("invalid intent seal")?,
        );
        let body = &body[1..];
        if seal != sha(body).as_bytes() {
            return Err("intent checksum mismatch".into());
        }
        self.lock.sync_all()?;
        File::open(
            self.path
                .parent()
                .ok_or("missing operation directory parent")?,
        )?
        .sync_all()?;
        Ok(body.to_vec())
    }

    pub(super) fn saved(&self, name: &str) -> Result<Option<Vec<u8>>> {
        self.check()?;
        read(&self.path.join(name), RECEIPT_LIMIT)
    }

    pub(super) fn keep(&self, name: &str, bytes: &[u8], limit: usize) -> Result<PathBuf> {
        self.check()?;
        let path = self.path.join(name);
        if let Some(prior) = read(&path, limit)? {
            if prior != bytes {
                return Err(format!("saved evidence differs: {name}").into());
            }
        } else {
            if bytes.len() > limit {
                return Err("evidence exceeds its byte limit".into());
            }
            let mut file = File::from(openat(
                &self.lock,
                ".",
                OFlags::TMPFILE | OFlags::RDWR | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR,
            )?);
            file.write_all(bytes)?;
            file.sync_all()?;
            let source = format!("/proc/self/fd/{}", file.as_raw_fd());
            linkat(
                CWD,
                source.as_str(),
                &self.lock,
                name,
                AtFlags::SYMLINK_FOLLOW,
            )?;
        }
        self.lock.sync_all()?;
        Ok(path)
    }
}

pub(super) fn require_absent(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
        Ok(_) => {
            Err("operation directory already exists; use resume for its approved intent".into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TemporaryDirectory(PathBuf);

    impl Drop for TemporaryDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir(&self.0);
        }
    }

    #[test]
    fn rolling_expand_cli_releases_journal_with_a_live_descriptor_copy() {
        let path =
            std::env::temp_dir().join(format!("rolling-journal-lock-{}", std::process::id()));
        DirBuilder::new().mode(0o700).create(&path).unwrap();
        let dir = TemporaryDirectory(path);
        let journal = Journal::open(dir.0.clone()).unwrap();
        // A descriptor copied at fork shares the same lock, even when the
        // descriptor will close at exec. Keep a duplicate alive to hold
        // that interval open without relying on process scheduling.
        let inherited = journal.lock.try_clone().unwrap();
        assert!(
            Journal::open(dir.0.clone())
                .err()
                .unwrap()
                .to_string()
                .contains("operation directory unavailable")
        );

        drop(journal);
        let resumed = Journal::open(dir.0.clone()).expect("resume must acquire the released lock");
        drop(inherited);
        assert!(
            Journal::open(dir.0.clone())
                .err()
                .unwrap()
                .to_string()
                .contains("operation directory unavailable")
        );
        drop(resumed);
        assert!(Journal::open(dir.0.clone()).is_ok());
    }
}

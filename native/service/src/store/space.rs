//! Optional preflight for new foreground writes. The writer still owns every
//! payload and index error after this advisory filesystem check.

use super::Store;
use std::io::{self, Error, ErrorKind};
use std::path::Path;

impl Store {
    /// Gate new owner writes on sampled filesystem availability. Zero disables
    /// the check. Store opening and explicitly requested maintenance are separate.
    pub fn set_min_free_bytes(&mut self, bytes: u64) {
        self.min_free_bytes = bytes;
    }

    pub(super) fn check_space(&self, requested: impl FnOnce() -> (u64, u64)) -> io::Result<()> {
        if self.min_free_bytes == 0 {
            return Ok(());
        }
        // Check recovery fences before making any low-space decision.
        self.payload.ensure_writable()?;
        self.index()?;

        let (payload_bytes, action_bytes) = requested();
        for (path, bytes) in [
            (&self.inventory_files.segment, payload_bytes),
            (&self.inventory_files.index, action_bytes),
        ] {
            ensure_headroom(filesystem_available(path)?, self.min_free_bytes, bytes)?;
        }
        Ok(())
    }
}

fn ensure_headroom(available: u64, minimum: u64, requested: u64) -> io::Result<()> {
    if available
        .checked_sub(minimum)
        .is_none_or(|headroom| headroom < requested)
    {
        return Err(Error::new(
            ErrorKind::StorageFull,
            "filesystem space reserve",
        ));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn filesystem_available(path: &Path) -> io::Result<u64> {
    let fs = rustix::fs::statvfs(path).map_err(|err| Error::other(io::Error::from(err)))?;
    super::inventory::available_bytes(fs.f_bavail, fs.f_blocks, fs.f_frsize)
        .ok_or_else(|| Error::other("filesystem space unavailable"))
}

#[cfg(not(target_os = "linux"))]
pub(super) fn filesystem_available(_path: &Path) -> io::Result<u64> {
    Err(Error::new(
        ErrorKind::Unsupported,
        "filesystem space unavailable",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{cas_dir::Dir, digest};

    #[test]
    fn check_preserves_the_floor_even_for_zero_byte_inputs() {
        assert!(ensure_headroom(1500, 1000, 500).is_ok());
        assert!(ensure_headroom(1000, 1000, 0).is_ok());
        for (free, floor, requested) in [(1499, 1000, 500), (999, 1000, 0), (u64::MAX, 1, u64::MAX)]
        {
            assert_eq!(
                ensure_headroom(free, floor, requested).unwrap_err().kind(),
                ErrorKind::StorageFull
            );
        }
    }

    #[test]
    fn unknown_space_refuses_writes_and_disabling_leaves_reads_and_writes_available() {
        let dir = Dir::new();
        let mut store = Store::open(&dir.0, 4096, 16, 16).unwrap();
        let old = digest(b"old");
        store.put(old, b"old").unwrap();
        let new = digest(b"new");
        // Leave the live files in place. Force only the sampler's path lookup
        // to fail and verify that disabling the option skips that lookup.
        store.inventory_files.segment = dir.0.join("missing-segment");
        assert!(
            store
                .check_space(|| panic!("computed a disabled reserve charge"))
                .is_ok()
        );
        store.set_min_free_bytes(1);
        let refusal = store.put_batch(&[(new, b"new")]).unwrap_err();
        assert_ne!(refusal.kind(), ErrorKind::StorageFull);
        assert!(store.put_action(old, 3, b"result").is_err());
        assert_eq!(store.get(old, 3).unwrap().as_deref(), Some(&b"old"[..]));
        assert!(store.get(new, 3).unwrap().is_none());
        assert!(store.get_action(old, 3).unwrap().is_none());

        store.set_min_free_bytes(0);
        store.put(new, b"new").unwrap();
        store.put_action(old, 3, b"result").unwrap();
        assert_eq!(store.get(new, 3).unwrap().as_deref(), Some(&b"new"[..]));
        assert_eq!(
            store.get_action(old, 3).unwrap().as_deref(),
            Some(&b"result"[..])
        );
    }
}

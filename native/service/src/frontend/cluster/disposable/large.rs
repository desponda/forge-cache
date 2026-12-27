//! Private scratch for large disposable edges.
use super::Result;
use crate::frontend::spool_lease::SpoolLease;
use std::path::Path;

pub(super) fn scratch(large: bool, path: Option<&Path>) -> Result<Option<SpoolLease>> {
    let path = match (large, path) {
        (false, None) => return Ok(None),
        (false, Some(_)) => return Err("standard edges do not use --spool".into()),
        (true, None) => return Err("large edges require --spool DIR".into()),
        (true, Some(path)) => path,
    };
    Ok(Some(open_scratch(path)?))
}

#[cfg(not(target_os = "linux"))]
fn open_scratch(_: &Path) -> Result<SpoolLease> {
    Err("large disposable edges require Linux".into())
}

#[cfg(target_os = "linux")]
fn open_scratch(path: &Path) -> Result<SpoolLease> {
    use forge_service::store::LARGE_OBJECT_LIMIT;
    use rustix::{
        fs::{CWD, Dir, Mode, OFlags, ResolveFlags, openat2},
        process::geteuid,
    };
    use std::{fs::File, os::unix::fs::MetadataExt};

    const FILES: usize = 2;
    if !path.is_absolute() || path.canonicalize()?.as_os_str() != path.as_os_str() {
        return Err("expected a canonical absolute disposable scratch directory".into());
    }
    let root = File::from(openat2(
        CWD,
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
        ResolveFlags::NO_SYMLINKS,
    )?);
    let meta = root.metadata()?;
    if meta.uid() != geteuid().as_raw() || meta.mode() & 0o077 != 0 {
        return Err("expected private scratch owned by the disposable edge user".into());
    }
    // Lock and inspect the same directory. A retained transfer keeps the
    // lease alive even after the edge has dropped its own handle.
    let lease = SpoolLease::inherit(path, root, FILES, (FILES * LARGE_OBJECT_LIMIT) as u64)?;
    for entry in Dir::read_from(&lease.clone_directory()?)? {
        if !matches!(entry?.file_name().to_bytes(), b"." | b"..") {
            return Err("expected an empty disposable scratch directory".into());
        }
    }
    Ok(lease)
}

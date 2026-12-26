//! Keep the original local owner volumes identifiable across a child exit.
use super::{LARGE_OWNER_FILES, ROLES, Result, STORE_FILES};
use rustix::fs::{Mode, OFlags, open};
use std::{
    fs::File,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::Instant;

pub(super) const RESTART_INTERVAL: Duration = Duration::from_secs(60);

#[cfg(test)]
mod identity;

pub(super) struct Owner {
    port: u16,
    dir: PathBuf,
    pub(super) id: [u8; 32],
    large: bool,
    // Keep the inodes allocated. Remembering dev + ino alone permits a
    // freshly created empty store to reuse the old directory's numbers.
    volume: [File; 3],
    last_restart: Option<Instant>,
}

fn volume(dir: &Path, large: bool) -> Result<[File; 3]> {
    let pin = |path: &Path| -> Result<File> {
        let file = File::from(open(
            path,
            OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        Ok(file)
    };
    let [segment, index] = if large {
        LARGE_OWNER_FILES
    } else {
        STORE_FILES
    };
    let files = [pin(dir)?, pin(&dir.join(segment))?, pin(&dir.join(index))?];
    if !files[0].metadata()?.is_dir() {
        return Err("expected an owner directory".into());
    }
    for file in &files[1..] {
        let meta = file.metadata()?;
        if !meta.is_file() || meta.nlink() != 1 {
            return Err("expected a private owner store file".into());
        }
    }
    Ok(files)
}

fn identity(files: &[File; 3]) -> Result<String> {
    let mut parts = Vec::with_capacity(files.len());
    for file in files {
        let meta = file.metadata()?;
        parts.push(format!("{}:{}", meta.dev(), meta.ino()));
    }
    Ok(parts.join(","))
}

pub(super) fn original(owners: &[Owner], port: u16) -> Result<&Owner> {
    owners
        .iter()
        .find(|owner| owner.port == port)
        .ok_or_else(|| "unknown supervised owner port".into())
}

pub(super) fn expected(owners: &[Owner], port: u16) -> Result<String> {
    identity(&original(owners, port)?.volume)
}

// Parent-side checks alone cannot bind path lookups performed after exec.
// Hold the checked files until the storage engine has acquired both locks.
pub(super) fn pin(dir: &Path, expected: &str, large: bool) -> Result<[File; 2]> {
    let files = volume(dir, large)?;
    if identity(&files)? != expected {
        return Err("owner volume identity changed".into());
    }
    let [_, segment, index] = files;
    Ok([segment, index])
}

pub(super) fn capture(root: &Path, ports: [u16; 3], large: bool) -> Result<Vec<Owner>> {
    let ids = crate::frontend::cluster::supervised_ids(&root.join(ROLES[0]), ports, large)?;
    ports
        .into_iter()
        .zip(ids)
        .zip(&ROLES[1..])
        .map(|((port, id), role)| {
            let dir = root.join(role);
            Ok(Owner {
                port,
                id,
                large,
                volume: volume(&dir, large)?,
                dir,
                last_restart: None,
            })
        })
        .collect()
}

pub(super) fn restart(
    owners: &mut [Owner],
    port: u16,
    now: Instant,
) -> Result<(PathBuf, [u8; 32])> {
    let owner = owners
        .iter_mut()
        .find(|owner| owner.port == port)
        .ok_or("unknown supervised owner port")?;
    if owner
        .last_restart
        .is_some_and(|last| now.duration_since(last) < RESTART_INTERVAL)
    {
        return Err("owner restart budget exhausted within 60 seconds".into());
    }
    pin(&owner.dir, &identity(&owner.volume)?, owner.large)
        .map_err(|error| format!("owner volume unavailable: {error}"))?;
    owner.last_restart = Some(now);
    Ok((owner.dir.clone(), owner.id))
}

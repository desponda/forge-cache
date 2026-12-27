//! A large layout is an explicit storage contract. Bind the profile as
//! well as the volume identity on every RPC, even after a cold restart.
use super::{Frontend, Result, Roster, incoming, layout, members};
use crate::frontend::spool_lease::SpoolLease;
use std::path::Path;
use tokio::task::JoinSet;

pub(super) fn connect(roster: &Roster, large: bool) -> Result<Vec<Frontend>> {
    let mut owners = roster.connect()?;
    if large {
        for peer in &mut owners {
            let identity = peer
                .replica
                .as_ref()
                .ok_or("missing disposable owner identity")?;
            peer.replica = Some(incoming::large_member_pin(identity));
        }
    }
    Ok(owners)
}

pub(super) async fn create(file: &Path, blobs: &str, actions: &str) -> Result<()> {
    let (entries, _) = layout::members(blobs, actions)?;
    let roster = Roster::checked(entries)?;
    // At most eight independently timed probes. Do this before publishing
    // a new layout. Restarting an existing edge needs no live owner quorum.
    check_peers(&connect(&roster, true)?).await?;
    layout::Layout::create_large(file, blobs, actions)
}

pub(super) async fn check_peers(peers: &[Frontend]) -> Result<()> {
    let mut checks = JoinSet::new();
    for peer in peers {
        let peer = peer.clone();
        checks.spawn(async move { members::check_large_pin(&peer).await });
    }
    while let Some(result) = checks.join_next().await {
        result??;
    }
    Ok(())
}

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

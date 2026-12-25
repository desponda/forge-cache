//! A distinct fixed placement keeps stores with a 128 MiB object limit
//! out of legacy routing, maintenance, growth and repair operations.
use super::{Ports, bind_manifest, members, profile_manifest};
use crate::frontend::spool_lease::SpoolLease;
use forge_service::store::LARGE_OBJECT_LIMIT;
use std::{error::Error, fs::File, path::Path};

const SLOTS: usize = 2;
type Result<T> = std::result::Result<T, Box<dyn Error>>;

pub(super) fn configure(
    root: &Path,
    tolerate_one: bool,
    local_verify: bool,
    early_fallback: bool,
) -> Result<Option<SpoolLease>> {
    let Some(path) = std::env::var_os("FORGE_CLUSTER_SPOOL_DIR") else {
        return Ok(None);
    };
    if early_fallback {
        return Err("large cluster does not support FORGE_CLUSTER_READ_FALLBACK".into());
    }
    if tolerate_one || local_verify {
        return Err("large cluster requires strict three-copy streaming verification".into());
    }
    let path = Path::new(&path);
    if !path.is_absolute() || path.canonicalize()? == root.canonicalize()? {
        return Err("large cluster requires a separate absolute scratch directory".into());
    }
    let spool = SpoolLease::open(path, SLOTS, (SLOTS * LARGE_OBJECT_LIMIT) as u64)?;
    Ok(Some(spool))
}

pub(super) async fn enroll(
    root: &Path,
    ports: &[Ports],
    require_existing: bool,
) -> Result<(members::Members, File)> {
    let expected = profile_manifest(ports, "forge-large-static-v1")?;
    // Strict reopen must never create a replacement layout or discover
    // replacement identities. Lock the pre-existing file first.
    let result = if require_existing {
        let guard = members::lock(root, true)?;
        bind_manifest(root, expected, File::sync_all)?;
        (members::Members::load(root, ports)?, guard)
    } else {
        bind_manifest(root, expected, File::sync_all)?;
        members::open_authority(root, ports, ports, true).await?
    };
    if result.0.generation != 1 || !result.0.added.is_empty() {
        return Err("large cluster requires the original fixed membership".into());
    }
    Ok(result)
}

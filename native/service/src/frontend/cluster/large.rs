//! The immutable base identifies the large profile even after a live append.
//! Standard authorities and offline maintenance reject this placement.
use super::{Placement, Ports, bind_manifest, members, profile_manifest, read_base};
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

pub(super) fn manifest(ports: &[Ports]) -> std::io::Result<String> {
    profile_manifest(ports, "forge-large-static-v1")
}

pub(super) async fn enroll(
    root: &Path,
    requested: &[Ports],
    require_existing: bool,
) -> Result<(Vec<Ports>, members::Members, File)> {
    let (base, membership, guard) = if require_existing {
        // Never create a layout or rediscover members on strict reopen.
        let guard = members::lock(root, true)?;
        let base = read_base(root, manifest)?;
        guard.sync_all()?;
        let membership = members::Members::load_profile(root, &base, true)?;
        (base, membership, guard)
    } else {
        let base = if root.join("placement.v1").try_exists()? {
            read_base(root, manifest)?
        } else {
            Placement::initial(requested.len())?;
            requested.to_vec()
        };
        bind_manifest(root, manifest(&base)?, File::sync_all)?;
        let (membership, guard) = members::open_authority(root, &base, requested, true).await?;
        (base, membership, guard)
    };
    if membership.ports(&base)? != requested {
        return Err("large cluster groups differ from committed membership".into());
    }
    Ok((base, membership, guard))
}

//! Dedicated large owners use a different bootstrap and request pin.
//! Bound scratch to each router, including each supervised worker.
use super::{
    super::{Ports, connect, members, union},
    Cluster, Config,
};
use crate::{
    frontend::{disconnected, spool_lease::SpoolLease},
    migration::Profile,
};
use forge_service::store::LARGE_OBJECT_LIMIT;
use std::{error::Error, path::Path};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

/// Do not create CONFIG until every owner has proved its profile and
/// answered a pinned inventory request. No silent mixed enrollment.
pub(super) async fn enroll(config: &Config) -> Result<()> {
    probe_inventory(&config.groups, &config.members.ids).await
}

pub(super) async fn probe_inventory(ports: &[Ports], ids: &[[u8; 32]]) -> Result<()> {
    if ids.len() != 3 * ports.len() {
        return Err("missing owner identities for large inventory".into());
    }
    let mut groups = connect(ports.to_vec())?;
    for (peer, id) in groups.iter_mut().flatten().zip(ids) {
        let raw = crate::incoming::member_header(id);
        peer.replica = Some(crate::incoming::large_member_pin(&raw));
    }
    for peers in groups {
        union::live_profile_page(&peers, None, 1, Profile::Large).await?;
    }
    Ok(())
}

pub(super) fn router_spool(config: &Config) -> Result<Option<SpoolLease>> {
    scratch(config, 2)
}

pub(super) fn copy_spool(config: &Config) -> Result<Option<SpoolLease>> {
    // Copy commands have one serial worker and no foreground RPCs.
    scratch(config, 1)
}

fn scratch(config: &Config, files: usize) -> Result<Option<SpoolLease>> {
    let setting = std::env::var_os("FORGE_CLUSTER_SPOOL_DIR");
    match (config.members.large, setting.as_deref()) {
        (false, None) => Ok(None),
        (false, Some(_)) => {
            Err("standard quorum commands do not use FORGE_CLUSTER_SPOOL_DIR".into())
        }
        (true, None) => {
            Err("large quorum routers and copy workers require FORGE_CLUSTER_SPOOL_DIR".into())
        }
        (true, Some(path)) => {
            let path = Path::new(path);
            if !path.is_absolute()
                || path.canonicalize()? != path
                || path.read_dir()?.next().transpose()?.is_some()
            {
                return Err(
                    "large quorum scratch requires an empty absolute scratch directory".into(),
                );
            }
            Ok(Some(SpoolLease::open(
                path,
                files,
                (files * LARGE_OBJECT_LIMIT) as u64,
            )?))
        }
    }
}

/// The immutable catalog already contains every owner identity. Permit
/// an absent endpoint on restart, never a different owner on a live port.
pub(super) async fn check_owners(router: &Cluster) -> Result<()> {
    let mut absent = false;
    for (index, peer) in router.shards.iter().flatten().enumerate() {
        match members::check_large_pin(peer).await {
            Ok(()) => {}
            Err(error) if !absent && disconnected(&error) => absent = true,
            Err(error) => return Err(format!("large catalog owner {}: {error}", index + 1).into()),
        }
    }
    Ok(())
}

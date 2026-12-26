//! Dedicated large owners use a different bootstrap and request pin.
//! Bound scratch to each router, including each supervised worker.
use super::{
    super::{members, union},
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
    for peers in config.connect_members()? {
        union::live_profile_page(&peers, None, 1, Profile::Large).await?;
    }
    Ok(())
}

pub(super) fn router_spool(config: &Config) -> Result<Option<SpoolLease>> {
    let setting = std::env::var_os("FORGE_CLUSTER_SPOOL_DIR");
    match (config.members.large, setting.as_deref()) {
        (false, None) => Ok(None),
        (false, Some(_)) => {
            Err("standard quorum routers do not use FORGE_CLUSTER_SPOOL_DIR".into())
        }
        (true, None) => Err("large quorum routers require FORGE_CLUSTER_SPOOL_DIR".into()),
        (true, Some(path)) => {
            let path = Path::new(path);
            if !path.is_absolute()
                || path.canonicalize()? != path
                || path.read_dir()?.next().transpose()?.is_some()
            {
                return Err(
                    "large quorum router requires an empty absolute scratch directory".into(),
                );
            }
            Ok(Some(SpoolLease::open(
                path,
                2,
                2 * LARGE_OBJECT_LIMIT as u64,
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

//! Dedicated large owners use a different bootstrap and request pin.
//! Bound scratch to each router, including each supervised worker.
use super::{
    super::{Ports, connect, members, stream, union},
    Cluster, Config,
};
use crate::{
    frontend::{disconnected, spool_lease::SpoolLease},
    migration::Profile,
};
use forge_service::store::LARGE_OBJECT_LIMIT;
use sha2::{Digest, Sha256};
use std::{error::Error, future::Future, path::Path};
use tonic::Status;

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
    let verifier_probe: Option<[u8; 32]> = router
        .catalog()
        .is_some_and(|catalog| catalog.large_action_proofs())
        .then(|| Sha256::digest([]).into());
    check_probes(router.shards.iter().flatten().map(|peer| {
        (
            members::check_large_pin(peer),
            verifier_probe.map(|empty| stream::check_peer(peer, empty, 0, true)),
        )
    }))
    .await
}

async fn check_probes<P, V>(probes: impl Iterator<Item = (P, Option<V>)>) -> Result<()>
where
    P: Future<Output = std::result::Result<(), Status>>,
    V: Future<Output = std::result::Result<(), Status>>,
{
    let mut absent = false;
    for (index, (pin, verifier)) in probes.enumerate() {
        let owner = index + 1;
        match pin.await {
            Ok(()) => {}
            Err(error) if !absent && disconnected(&error) => {
                absent = true;
                continue;
            }
            Err(error) => return Err(format!("large catalog owner {owner}: {error}").into()),
        }
        // The outage allowance applies only to the capabilities call.
        // A responding pin must also prove that it serves the verifier.
        if let Some(verifier) = verifier {
            verifier.await.map_err(|error| {
                format!(
                    "large catalog owner {owner} cannot verify content ({:?}). Check FORGE_LOCAL_VERIFY=1 on this owner",
                    error.code()
                )
            })?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frontend::owner_unavailable;
    use std::{cell::RefCell, io, sync::Arc};

    type Outcome = std::result::Result<(), Status>;

    fn offline() -> Status {
        let mut status = Status::unavailable("fixture connection");
        status.set_source(Arc::new(io::Error::from(io::ErrorKind::ConnectionRefused)));
        owner_unavailable(&status)
    }

    async fn exercise(
        outcomes: impl IntoIterator<Item = (Outcome, Outcome)>,
        verify: bool,
    ) -> (Result<()>, Vec<(usize, &'static str)>) {
        let trace = RefCell::new(Vec::new());
        let trace_ref = &trace;
        let probes = outcomes
            .into_iter()
            .enumerate()
            .map(|(index, (pin, proof))| {
                let pin = async move {
                    trace_ref.borrow_mut().push((index, "pin"));
                    pin
                };
                let verifier = verify.then_some(async move {
                    trace_ref.borrow_mut().push((index, "verification"));
                    proof
                });
                (pin, verifier)
            });
        let result = check_probes(probes).await;
        (result, trace.into_inner())
    }

    #[tokio::test]
    async fn large_startup_probes_only_reachable_owners_when_enabled() {
        let healthy = [(Ok(()), Ok(())), (Ok(()), Ok(())), (Ok(()), Ok(()))];
        let (result, trace) = exercise(healthy, true).await;
        result.unwrap();
        assert_eq!(
            trace,
            [
                (0, "pin"),
                (0, "verification"),
                (1, "pin"),
                (1, "verification"),
                (2, "pin"),
                (2, "verification"),
            ]
        );

        for enabled in [false, true] {
            let owners = [(Err(offline()), Ok(())), (Ok(()), Ok(())), (Ok(()), Ok(()))];
            let (result, trace) = exercise(owners, enabled).await;
            result.unwrap();
            let expected = if enabled {
                vec![
                    (0, "pin"),
                    (1, "pin"),
                    (1, "verification"),
                    (2, "pin"),
                    (2, "verification"),
                ]
            } else {
                vec![(0, "pin"), (1, "pin"), (2, "pin")]
            };
            assert_eq!(trace, expected);
        }
    }

    #[tokio::test]
    async fn large_startup_refuses_verifier_errors_even_before_using_the_outage_allowance() {
        for error in [
            Status::unimplemented("no verifier service"),
            Status::data_loss("invalid owner verification receipt"),
            offline(),
        ] {
            let code = error.code();
            let (result, trace) = exercise(
                [(Ok(()), Err(error)), (Ok(()), Ok(())), (Ok(()), Ok(()))],
                true,
            )
            .await;
            let error = result.unwrap_err().to_string();
            assert!(
                error.starts_with(&format!(
                    "large catalog owner 1 cannot verify content ({code:?})"
                )),
                "{error}"
            );
            assert_eq!(trace, [(0, "pin"), (0, "verification")]);
        }
    }

    #[tokio::test]
    async fn large_startup_rejects_a_second_disconnect_and_unproven_disconnects() {
        let (result, trace) = exercise(
            [
                (Err(offline()), Ok(())),
                (Err(offline()), Ok(())),
                (Ok(()), Ok(())),
            ],
            true,
        )
        .await;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .starts_with("large catalog owner 2:")
        );
        assert_eq!(trace, [(0, "pin"), (1, "pin")]);

        for error in [
            Status::unavailable("peer reported unavailable"),
            Status::data_loss("large owner identity mismatch"),
        ] {
            let (result, trace) = exercise([(Err(error), Ok(())), (Ok(()), Ok(()))], true).await;
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .starts_with("large catalog owner 1:")
            );
            assert_eq!(trace, [(0, "pin")]);
        }
    }
}

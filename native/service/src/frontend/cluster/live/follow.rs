//! Only immutable reads may bypass the authority. Forward writes before
//! assigning a placement so the authority owns the entire publication drain,
//! even if an edge is killed after dispatch.
use super::super::{Authority, check_ports};
use super::{
    Frontend, Members, Ports, Result, Route, Router, action_pin, connect_owner, incoming,
    lease::{self, LeaseIndex, Read},
    members, repair_status, rotation,
};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, TryLockError},
    io,
    os::unix::fs::MetadataExt,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, Semaphore};
use tonic::Status;

// The authority owns placement selection on every forwarded RPC. Bind that
// endpoint across appends, but never across a new namespace or ACK policy.
pub(in crate::frontend::cluster) fn follower_pin(
    root: &Path,
    port: u16,
    tolerate_one: bool,
    members: &Members,
) -> Result<String> {
    let dir = fs::metadata(root)?;
    let layout = root.join("placement.v1").symlink_metadata()?;
    // A rebuild advances the generation without appending a group. A
    // delegate that outlives the old owner must not follow the new epoch.
    let epoch = members
        .generation
        .checked_sub(members.added.len() as u64)
        .ok_or("invalid placement epoch")?;
    let hash = Sha256::new()
        .chain_update(epoch.to_le_bytes())
        .chain_update(dir.dev().to_le_bytes())
        .chain_update(dir.ino().to_le_bytes())
        .chain_update(layout.dev().to_le_bytes())
        .chain_update(layout.ino().to_le_bytes())
        .chain_update(port.to_le_bytes())
        .chain_update([u8::from(tolerate_one)])
        .finalize();
    Ok(format!("live-v1-{hash:x}"))
}

// Announce intent before draining existing direct readers. An older static
// edge may hold its placement lock indefinitely, so always bound the wait.
pub(in crate::frontend::cluster) fn exclusive(root: &Path) -> Result<File> {
    let until = Instant::now() + Duration::from_secs(1);
    let _intent = loop {
        match lease::try_intent(root) {
            Ok(file) => break file,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < until => (),
            Err(e) => return Err(e.into()),
        }
        std::thread::sleep(Duration::from_millis(2));
    };
    loop {
        match members::lock(root, false) {
            Err(e)
                if matches!(
                    e.downcast_ref::<TryLockError>(),
                    Some(TryLockError::WouldBlock)
                ) && Instant::now() < until =>
            {
                std::thread::sleep(Duration::from_millis(2))
            }
            other => return other,
        }
    }
}

pub(in crate::frontend::cluster) struct Follower {
    index: LeaseIndex,
    members: Members,
    config: Arc<Config>,
}

struct Config {
    base: Vec<Ports>,
    authority: u16,
    listener: u16,
    metrics: Option<u16>,
    lookups: Arc<Semaphore>,
    refresh: Arc<Mutex<()>>,
}

impl Follower {
    pub(in crate::frontend::cluster) fn open(root: &Path) -> Result<(LeaseIndex, Option<File>)> {
        let index = LeaseIndex::capture(root)?;
        let guard = match index.try_read()? {
            Read::Current(file) => Some(file),
            // The initial map is checked with the authority and cannot be
            // used directly until a fresh lease confirms its identity.
            Read::Busy => None,
            Read::Changed(_) => return Err("membership changed during edge startup".into()),
        };
        Ok((index, guard))
    }

    pub(in crate::frontend::cluster) fn new(
        index: LeaseIndex,
        base: Vec<Ports>,
        members: Members,
        authority: u16,
        listener: u16,
        metrics: Option<u16>,
    ) -> Self {
        Self {
            index,
            members,
            config: Arc::new(Config {
                base,
                authority,
                listener,
                metrics,
                lookups: Arc::new(Semaphore::new(24)),
                refresh: Arc::default(),
            }),
        }
    }

    // The caller holds a shared placement lock. Reuse both old connections
    // and the global transfer pools across any number of skipped appends.
    fn reload(&self, current: &Route) -> Result<Route> {
        let root = self.index.root();
        let config = &self.config;
        let base = &config.base;
        let index = LeaseIndex::capture(root)?;
        let members = Members::snapshot(root, base)?;
        let groups = members.ports(base)?;
        check_ports(&groups, config.authority, config.listener, config.metrics)?;
        #[cfg(feature = "guest-lab")]
        crate::guest::validate(&groups)?;
        if !members.added.starts_with(&self.members.added)
            || !members.ids.starts_with(&self.members.ids)
            || members.generation.checked_sub(self.members.generation)
                != Some((members.added.len() - self.members.added.len()) as u64)
        {
            return Err(
                "live edge requires append-only membership, restart after offline replacement"
                    .into(),
            );
        }
        let mut next = current.clone();
        next.fingerprint = repair_status::fingerprint(&members, base)?;
        next.generation = members.generation;
        next.action_pin = action_pin(root, base, &members, config.authority)?;
        let mut shards = current.cluster.shards.as_ref().clone();
        for (i, group) in groups.iter().enumerate().skip(shards.len()) {
            let mut triple = Vec::with_capacity(3);
            for (port, id) in group.iter().zip(&members.ids[i * 3..]) {
                triple.push(Frontend {
                    owner: connect_owner(*port)?,
                    replica: Some(incoming::member_header(id)),
                    ..current.cluster.transport().clone()
                });
            }
            shards.push(triple.try_into().map_err(|_| "incomplete new group")?);
            if let Some(metrics) = &mut next.cluster.metrics {
                *metrics = Arc::new(metrics.expanded());
            }
        }
        next.cluster.shards = Arc::new(shards);
        next.cluster.rotation = Arc::new(rotation::Rotation::new(groups.len()));
        next.cluster.placement =
            Arc::new(members.placements(base)?.pop().ok_or("missing placement")?);
        next.follower = Some(Arc::new(Self {
            index,
            members,
            config: config.clone(),
        }));
        Ok(next)
    }
}

pub(super) enum Access {
    Direct(Arc<Route>, Option<File>),
    Delegate(Arc<Frontend>),
}

impl Router {
    pub(super) async fn access(&self, direct_read: bool) -> std::result::Result<Access, Status> {
        // A competing request may install a newer map while we wait.
        // Bound retries by the maximum number of appendable groups.
        for _ in 0..8 {
            let current = self.snapshot();
            let Some(follower) = &current.follower else {
                return Ok(Access::Direct(current, None));
            };
            let Authority::Remote(authority) = &current.cluster.actions else {
                return Err(Status::internal("live edge missing authority"));
            };
            let delegate = || Ok(Access::Delegate(authority.clone()));
            let permit = follower
                .config
                .lookups
                .clone()
                .try_acquire_owned()
                .map_err(|_| Status::resource_exhausted("placement lookup busy"))?;
            let lookup = follower.clone();
            let (lease, _slot) = tokio::task::spawn_blocking(move || {
                // Keep the permit through cancellation of the waiting client.
                lookup.index.try_read().map(|lease| (lease, permit))
            })
            .await
            .map_err(|_| Status::unavailable("placement lookup failed"))?
            .map_err(|_| Status::unavailable("edge namespace unavailable"))?;
            return match lease {
                Read::Busy => delegate(),
                Read::Current(_) if !direct_read => delegate(),
                Read::Current(file) => Ok(Access::Direct(current, Some(file))),
                Read::Changed(file) => {
                    // Joining the refresher keeps an idle edge readable even
                    // when its authority has just stopped. Lookup slots also
                    // cap callers parked here before an upload starts.
                    let exclusive = tokio::time::timeout(
                        Duration::from_secs(2),
                        follower.config.refresh.clone().lock_owned(),
                    )
                    .await
                    .map_err(|_| Status::unavailable("edge refresh busy"))?;
                    if !Arc::ptr_eq(&current, &self.snapshot()) {
                        continue;
                    }
                    let refresh = follower.clone();
                    let old = current.clone();
                    let next = tokio::task::spawn_blocking(move || {
                        let next = refresh
                            .reload(&old)
                            .map_err(|e| io::Error::other(e.to_string()))?;
                        let confirmed = next.follower_pin.as_deref().is_some_and(|pin| {
                            super::confirmation::matches(
                                refresh.index.root(),
                                &next.action_pin,
                                pin,
                            )
                        });
                        Ok::<_, io::Error>((next, file, exclusive, confirmed))
                    })
                    .await
                    .map_err(|_| Status::unavailable("edge reload failed"))?
                    .map_err(|_| Status::unavailable("edge membership changed unexpectedly"))?;
                    let (next, file, _refresh, confirmed) = next;
                    if !confirmed {
                        repair_status::confirm_route(
                            follower.index.root(),
                            &next.action_pin,
                            next.follower_pin.as_deref(),
                        )
                        .await
                        .map_err(|_| {
                            Status::unavailable("authority has not confirmed membership")
                        })?;
                    }
                    let next = Arc::new(next);
                    self.swap(next.clone());
                    if direct_read {
                        Ok(Access::Direct(next, Some(file)))
                    } else {
                        delegate()
                    }
                }
            };
        }
        Err(Status::unavailable("placement changed repeatedly"))
    }
}

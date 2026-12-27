//! The etcd CONFIG modification revision fences placement. Its creation
//! revision binds the accounting namespace for the life of the catalog.
//! A router caches a validated append history, never catalog visibility.
use super::{
    super::{Frontend, connect, connect_owner, live::Bridge},
    Catalog, Cluster, Placement,
    config::Config,
    rotation,
    routes::Routes,
    wire::Entry,
};
use crate::incoming;
use std::{
    borrow::Cow,
    sync::{Arc, OnceLock},
};
use tonic::Status;

impl Config {
    /// Build the bootstrapped connections without issuing a raw standard pin
    /// for a large owner. No owner identity is rediscovered on reopen.
    pub(super) fn connect_members(&self) -> Result<Vec<[Frontend; 3]>, Box<dyn std::error::Error>> {
        if !self.members.large {
            return self.members.connect(&self.groups);
        }
        self.validate(0)?;
        let mut peers = connect(self.groups.clone())?;
        for (peer, id) in peers.iter_mut().flatten().zip(&self.members.ids) {
            peer.replica = Some(profile_pin(id, true));
        }
        Ok(peers)
    }
}

fn profile_pin(id: &[u8; 32], large: bool) -> hyper::header::HeaderValue {
    let pin = incoming::member_header(id);
    if large {
        incoming::large_member_pin(&pin)
    } else {
        pin
    }
}

pub(super) struct Epoch {
    pub(super) origin: i64,
    pub(super) revision: i64,
    pub(super) bytes: Vec<u8>,
    pub(super) routes: Routes,
    // Only the prepare this router saw immediately before an exact abort.
    // Never retain its channels or allow an older write to follow a chain.
    pub(super) aborted_from: Option<i64>,
    views: OnceLock<Result<Views, Status>>,
}

fn invalid() -> Status {
    Status::failed_precondition("catalog placement does not match the pinned history")
}

impl Epoch {
    fn includes(&self, earlier: &Self) -> bool {
        let before = &earlier.routes;
        let after = &self.routes;
        let (Ok(v), Ok(prior)) = (after.version(), before.version()) else {
            return false;
        };
        self.origin == earlier.origin
            && self.revision - earlier.revision >= v - prior
            && after.follows(before)
    }
}

impl Catalog {
    pub(super) fn installed(&self) -> Result<Option<Arc<Epoch>>, Status> {
        Ok(self.installed.read().map_err(|_| invalid())?.clone())
    }

    pub(super) fn install(&self, row: Entry, origin: i64) -> Result<Arc<Epoch>, Status> {
        let routes =
            Routes::decode(&self.base, &row.value, self.listener).map_err(|_| invalid())?;
        // Each append or rebuild accounts for its transitions. Rewriting CONFIG to identical
        // bytes must also be refused on a cold start.
        let expected = routes.version().map_err(|_| invalid())?;
        if row.created != origin {
            return Err(Status::data_loss(
                "catalog usage and configuration have different origins",
            ));
        }
        if row.version != expected
            || (row.revision == origin) != (expected == 1)
            || row.revision - origin < expected - 1
        {
            return Err(invalid());
        }
        #[cfg(feature = "guest-lab")]
        {
            let latest = routes.next.as_ref().unwrap_or(&routes.current);
            let ports = latest.ports(&self.base.groups).map_err(|_| invalid())?;
            crate::guest::validate(&ports).map_err(|_| invalid())?;
        }
        if let Some((port, _)) = &self.observer {
            // Bootstrap validation covers original peers and voters. A future
            // append must not point at this router's local HTTP endpoint.
            let latest = routes.next.as_ref().unwrap_or(&routes.current);
            if latest.added.iter().any(|(ports, _)| ports.contains(port)) {
                return Err(invalid());
            }
        }
        let mut observed = Epoch {
            origin,
            revision: row.revision,
            bytes: row.value,
            routes,
            views: OnceLock::new(),
            aborted_from: None,
        };
        let mut cursor = self.installed.write().map_err(|_| invalid())?;
        if let Some(known) = &*cursor {
            match known.revision.cmp(&observed.revision) {
                std::cmp::Ordering::Equal
                    if known.origin == origin && known.bytes == observed.bytes =>
                {
                    return Ok(known.clone());
                }
                // A slow read may finish after another request installed the
                // successor. Keep the reply's own fence for its transaction.
                std::cmp::Ordering::Greater if known.includes(&observed) => {
                    return Ok(Arc::new(observed));
                }
                std::cmp::Ordering::Less if observed.includes(known) => {
                    if self.base.two_copy
                        && known.routes.next.is_some()
                        && observed.routes.next.is_none()
                        && known
                            .routes
                            .abort()
                            .and_then(|routes| routes.encode(&self.base))
                            .is_ok_and(|bytes| bytes == observed.bytes)
                    {
                        observed.aborted_from = Some(known.revision);
                    }
                }
                _ => return Err(invalid()),
            }
        }
        if let Some((_, bank)) = &self.observer {
            bank.show_committed(self.base.groups.len() + observed.routes.current.added.len())
                .map_err(|_| invalid())?;
        }
        let observed = Arc::new(observed);
        *cursor = Some(observed.clone());
        Ok(observed)
    }
}

// Only placement data is cached. Retaining an entire Cluster here would
// keep the catalog alive through a reference cycle. Every owner keeps
// sharing the original request, transfer and response-body permits.
struct Views {
    current: View,
    next: Option<View>,
}
struct View {
    shards: Arc<Vec<[Frontend; 3]>>,
    placement: Arc<Placement>,
    rotation: Arc<rotation::Rotation>,
}

impl View {
    fn attach(&self, base: &Cluster) -> Cluster {
        Cluster {
            shards: self.shards.clone(),
            placement: self.placement.clone(),
            rotation: self.rotation.clone(),
            staging: None,
            ledger_generation: None,
            ..base.clone()
        }
    }
}

impl Views {
    fn build(base: &Cluster, routes: &Routes) -> Result<Self, Status> {
        let latest = routes.next.as_ref().unwrap_or(&routes.current);
        if latest.large
            && !base.catalog().is_some_and(|catalog| {
                catalog.large() && catalog.base.groups.len() == base.shards.len()
            })
        {
            return Err(invalid());
        }
        // The bootstrap binds ports and the original identities. A v2
        // route can substitute a new member on an unchanged base port.
        // Keep the connection and shared permits, replace the required
        // identity header. The old view still owns its original pins.
        let mut peers = base.shards.as_ref().clone();
        if latest.large || routes.has_replacements() {
            for (peer, id) in peers.iter_mut().flatten().zip(&latest.ids) {
                peer.replica = Some(profile_pin(id, latest.large));
            }
        }
        let mut placement = base.placement.clone();
        // Hints belong to verified identities. A different volume at the
        // same endpoint must not inherit the previous owner's preference.
        let nearby = base.catalog().map(|catalog| &catalog.nearby);
        let rotation_for = |groups: usize| match nearby {
            Some(owners) => owners.rotation(&latest.ids[..3 * groups]),
            None => Arc::new(rotation::Rotation::new(groups)),
        };
        let mut rotation = if routes.has_replacements()
            && base.catalog().is_some_and(|catalog| {
                catalog
                    .nearby
                    .changed(&catalog.base.members.ids, &latest.ids)
            }) {
            rotation_for(peers.len())
        } else {
            base.rotation.clone()
        };
        let mut current = None;
        for index in 0..=latest.added.len() {
            if index == routes.current.added.len() {
                current = Some(View {
                    shards: Arc::new(peers.clone()),
                    placement: placement.clone(),
                    rotation: rotation.clone(),
                });
            }
            if index == latest.added.len() {
                break;
            }
            let (ports, weight) = latest.added[index];
            let mut members = Vec::with_capacity(3);
            for (slot, port) in ports.into_iter().enumerate() {
                let id = latest.ids[3 * peers.len() + slot];
                members.push(Frontend {
                    owner: connect_owner(port).map_err(|_| invalid())?,
                    replica: Some(profile_pin(&id, latest.large)),
                    ..base.shards[0][0].clone()
                });
            }
            peers.push(members.try_into().map_err(|_| invalid())?);
            rotation = rotation_for(peers.len());
            placement = Arc::new(placement.append(weight).map_err(|_| invalid())?);
        }
        let next = routes.next.as_ref().map(|_| View {
            shards: Arc::new(peers),
            placement,
            rotation,
        });
        Ok(Self {
            current: current.ok_or_else(invalid)?,
            next,
        })
    }
}

use super::super::live::restage_output as restage;

impl Cluster {
    /// A ByteStream body has released its transfer permit by publication.
    /// On an actual route change, recover the verified object from the
    /// successful source triple. Do not retain an upload while etcd waits.
    pub(in super::super) async fn publish_routed(
        &self,
        catalog: &Catalog,
        source: &Cluster,
        mut revision: i64,
        ready: super::Publication<'_>,
    ) -> Result<(), Status> {
        let items: &[_] = match ready {
            super::Publication::Batch(items) => items,
            super::Publication::Stream(item) => item,
        };
        for attempt in 0..3 {
            let current = match ready {
                super::Publication::Batch(_) => catalog.publish_batch_at(items, revision).await?,
                super::Publication::Stream(_) => catalog.publish_at(items, Some(revision)).await?,
            };
            if current {
                return Ok(());
            }
            if attempt == 2 {
                break;
            }
            let (latest, observed) = self.routed()?;
            if latest.receipt_serial() != source.receipt_serial() {
                return Err(Status::aborted(
                    "receipt lifecycle changed during owner writes",
                ));
            }
            let mut done = std::collections::HashSet::with_capacity(items.len());
            for &(key, size) in items {
                if size == 0 || !done.insert((key, size)) {
                    continue;
                }
                // A group index can survive a pin change. Staging an
                // unchanged index is otherwise a no-op, which would grant
                // the new owner credit for the old owner's response.
                let origin = source.shard(&key);
                if origin == latest.shard(&key)
                    && !source.shards[origin]
                        .iter()
                        .zip(&latest.shards[origin])
                        .all(|(old, new)| old.replica == new.replica)
                {
                    return Err(Status::aborted("owner changed during publication"));
                }
                if let Some(destination) = latest.destination() {
                    restage(source, destination, key, size).await?;
                }
                restage(source, &latest, key, size).await?;
            }
            revision = observed;
        }
        Err(Status::aborted(
            "placement changed repeatedly during publication",
        ))
    }

    /// Resume on the original placement only after observing its exact
    /// abort revision. A concurrent activation or new prepare needs a fresh
    /// request. Local live authorities already resolved their own decision.
    pub(in super::super) async fn after_destination<'a, T>(
        &'a self,
        source: &'a Self,
        revision: i64,
        result: Result<T, Status>,
    ) -> Result<(Cow<'a, Self>, i64), Status> {
        let Err(error) = result else {
            return Ok((Cow::Borrowed(source), revision));
        };
        let Some(catalog) = self.catalog() else {
            return Err(error);
        };
        if !crate::frontend::disconnected(&error) || source.destination().is_none() {
            return Err(error);
        }
        let Some(aborted) = catalog.abandon_pending(revision).await? else {
            return Err(error);
        };
        let (active, observed) = self.routed()?;
        if observed != aborted
            || active.receipt_serial() != source.receipt_serial()
            || !active.tolerate_one
            || active.destination().is_some()
            || active.shards.len() != source.shards.len()
        {
            return Err(Status::aborted("placement changed after abort"));
        }
        Ok((active, observed))
    }

    /// Attach the installed placement after catalog admission. Callers that
    /// combine receipts and owner evidence must preserve the receipt serial.
    pub(in super::super) fn routed(&self) -> Result<(Cow<'_, Self>, i64), Status> {
        let (view, revision, _) = self.routed_state()?;
        Ok((view, revision))
    }

    /// Catalog rebuilds change the pinned view without a local staging bridge.
    /// Read their state from the same epoch as the owner pins and revision.
    pub(in super::super) fn routed_state(&self) -> Result<(Cow<'_, Self>, i64, bool), Status> {
        let Some(catalog) = self.catalog() else {
            return Ok((Cow::Borrowed(self), 0, false));
        };
        let epoch = catalog.installed()?.ok_or_else(invalid)?;
        self.route_epoch(&epoch)
    }

    pub(in super::super) fn admitted_route(
        &self,
        admission: Option<&super::operations::Admission>,
    ) -> Result<(Cow<'_, Self>, i64, bool), Status> {
        match (self.catalog(), admission) {
            (Some(_), Some(check)) => self.route_epoch(&check.epoch),
            (None, None) => Ok((Cow::Borrowed(self), 0, false)),
            _ => Err(invalid()),
        }
    }

    fn route_epoch(&self, epoch: &Epoch) -> Result<(Cow<'_, Self>, i64, bool), Status> {
        if epoch.routes.current.added.is_empty()
            && epoch.routes.next.is_none()
            && !epoch.routes.has_replacements()
            && epoch.routes.serial() == 0
        {
            return Ok((Cow::Borrowed(self), epoch.revision, false));
        }
        let views = epoch
            .views
            .get_or_init(|| Views::build(self, &epoch.routes))
            .as_ref()
            .map_err(Clone::clone)?;
        let mut current = views.current.attach(self);
        if let super::super::Authority::Quorum(_, serial) = &mut current.actions {
            *serial = epoch.routes.serial();
        }
        if let Some(next) = &views.next {
            // Drain previous obligations before prepare and require strict
            // writes throughout the transition. Abort restores normal policy.
            current.tolerate_one = false;
            let mut target = next.attach(&current);
            target.tolerate_one = false;
            // An abort can reuse this group number for different owners.
            // Never publish candidate I/O under committed group labels.
            target.metrics = None;
            current.staging = Some(Bridge::new(target));
        }
        // A quorum append has no process-local rollback. Restoring the
        // two-copy policy requires a confirmed catalog transition.
        debug_assert!(current.staging.is_none() || !current.tolerate_one);
        let rebuilding = epoch.routes.rebuilding().is_some();
        Ok((Cow::Owned(current), epoch.revision, rebuilding))
    }
}

#[cfg(test)]
mod large_tests;

#[cfg(test)]
mod tests {
    use super::super::{CONFIG, Config, Members, base_router};
    use super::*;

    #[tokio::test]
    async fn a_replacement_rebinds_only_its_slot_and_survives_a_skipped_cutover() {
        let base = Config {
            two_copy: true,
            striped: false,
            cluster_id: 11,
            member_ids: [12, 13, 14],
            endpoints: [19201, 19202, 19203],
            groups: vec![[19101, 19102, 19103]],
            members: Members {
                large: false,
                ids: vec![[1; 32], [2; 32], [3; 32]],
                generation: 1,
                added: Vec::new(),
            },
        };
        let active = Routes::decode(&base, &base.encode().unwrap(), 0).unwrap();
        let replace = active
            .begin_replacement(&base, 1, [2; 32], [9; 32])
            .unwrap();
        let finished = replace.finish_replacement().unwrap();
        let pending_append = finished
            .begin(&base, [19104, 19105, 19106], [[4; 32], [5; 32], [6; 32]], 1)
            .unwrap();
        let expanded = pending_append.finish().unwrap();
        let next = expanded
            .begin_replacement(&base, 3, [4; 32], [10; 32])
            .unwrap();
        let install = |catalog: &Catalog, routes: &Routes| {
            let version = routes.version().unwrap();
            catalog
                .install(
                    Entry {
                        key: CONFIG.to_vec(),
                        created: 1,
                        revision: version,
                        version,
                        value: routes.encode(&base).unwrap(),
                        lease: 0,
                    },
                    1,
                )
                .unwrap();
        };
        for previous in [None, Some(&active), Some(&replace)] {
            let mut catalog = Catalog::new(&base).unwrap();
            // The replacement switches two non-preferred identities.
            let id = "01".repeat(32);
            catalog.nearby = super::super::nearby::Owners::parse(Some(id.as_ref())).unwrap();
            let catalog = Arc::new(catalog);
            let router = base_router(catalog.clone()).unwrap();
            router.rotation.cool_down(0, 2);
            if let Some(initial) = previous {
                install(&catalog, initial);
            }
            install(&catalog, &replace);
            let (current, revision) = router.routed().unwrap();
            assert_eq!(revision, 2);
            assert!(Arc::ptr_eq(&router.rotation, &current.rotation));
            assert!(current.tolerate_one);
            assert!(current.destination().is_none());
            assert_eq!(current.placement.buckets(), router.placement.buckets());
            for (index, byte) in [1, 9, 3].into_iter().enumerate() {
                assert_eq!(
                    current.shards[0][index].replica,
                    Some(incoming::member_header(&[byte; 32]))
                );
            }
            // A router may have been offline for the entire append.
            install(&catalog, &next);
            let (current, revision) = router.routed().unwrap();
            assert_eq!(revision, 6);
            assert_eq!(
                current.shards[0][1].replica,
                Some(incoming::member_header(&[9; 32]))
            );
            assert_eq!(
                current.shards[1][0].replica,
                Some(incoming::member_header(&[10; 32]))
            );
            assert!(current.tolerate_one);
            // A slow historical read must not roll the serving view back.
            install(&catalog, &finished);
            assert_eq!(router.routed().unwrap().1, 6);
        }
    }

    #[tokio::test]
    async fn prepared_route_inherits_worker_verification_in_both_views() {
        for two_copy in [false, true] {
            let base = Config {
                two_copy,
                striped: false,
                cluster_id: 11,
                member_ids: [12, 13, 14],
                endpoints: [19201, 19202, 19203],
                groups: vec![[19101, 19102, 19103]],
                members: Members {
                    large: false,
                    ids: vec![[1; 32], [2; 32], [3; 32]],
                    generation: 1,
                    added: Vec::new(),
                },
            };
            let active = Routes::decode(&base, &base.encode().unwrap(), 0).unwrap();
            let prepared = active
                .begin(&base, [19104, 19105, 19106], [[4; 32], [5; 32], [6; 32]], 1)
                .unwrap();
            for enabled in [false, true] {
                let mut catalog = Catalog::new(&base).unwrap();
                catalog.local_verify = enabled;
                catalog
                    .install(
                        Entry {
                            key: CONFIG.to_vec(),
                            created: 1,
                            revision: 2,
                            version: 2,
                            value: prepared.encode(&base).unwrap(),
                            lease: 0,
                        },
                        1,
                    )
                    .unwrap();
                let router = base_router(Arc::new(catalog)).unwrap();
                let (current, revision) = router.routed().unwrap();
                let next = current.destination().unwrap();
                assert_eq!(revision, 2);
                assert_eq!(current.shards.len(), 1);
                assert_eq!(next.shards.len(), 2);
                assert_eq!(current.local_verify, enabled);
                assert_eq!(next.local_verify, enabled);
                assert!(!current.tolerate_one && !next.tolerate_one);
            }
        }
    }
}

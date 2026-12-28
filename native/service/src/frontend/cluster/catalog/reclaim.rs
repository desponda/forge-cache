//! Drop copies that a committed append moved off one stopped, locked owner.
//! Never expire a receipt or remove from the current group. Weighted append
//! only moves a bucket to a new group. A later transition cannot route it back
//! to a former group, even if it commits between the last read and the unlink.
use super::{
    super::{
        Cluster, Frontend, Ports, connect_owner, health, members::check_large_pin, prefill::Pacer,
        stream,
    },
    Catalog, Role, base_router, growth,
    record::Key,
    routing::Epoch,
};
use crate::{Store, existing_store, migration::Profile};
use forge_service::store::inventory::Entry;
use serde_json::{Value, json};
use sha2::{Sha256, digest::Output};
use std::{
    error::Error,
    io::{self, Write},
    time::Duration,
};
use tokio::time::{Instant, sleep_until, timeout, timeout_at};

mod request;
mod selection;
use request::Request;
use selection::Selection;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn hex(key: Key) -> String {
    format!("{:x}", Output::<Sha256>::from(key))
}

pub(super) struct Source<'a> {
    slot: usize,
    ports: Ports,
    epoch: &'a Epoch,
}

impl<'a> Source<'a> {
    fn locate(catalog: &Catalog, epoch: &'a Epoch, request: &Request<'_>) -> Result<Self> {
        let routes = &epoch.routes;
        let placement = &routes.current;
        if !catalog.base.two_copy || routes.next.is_some() || routes.rebuilding().is_some() {
            return Err("reclaim requires an active two-ack placement".into());
        }
        if request.generation != placement.generation || placement.added.is_empty() {
            return Err("reclaim requires the active generation after a committed append".into());
        }
        let source = Self::member(catalog, epoch, request.port)?;
        if source.pin() != request.pin {
            return Err("reclaim source pin differs from the current member".into());
        }
        Ok(source)
    }

    pub(super) fn member(catalog: &Catalog, epoch: &'a Epoch, port: u16) -> Result<Self> {
        let placement = &epoch.routes.current;
        let groups = placement.ports(&catalog.base.groups)?;
        let slot = groups
            .iter()
            .flatten()
            .position(|&p| p == port)
            .ok_or("source port is not in this placement")?;
        Ok(Self {
            slot,
            ports: groups[slot / 3],
            epoch,
        })
    }

    pub(super) fn pin(&self) -> Key {
        self.epoch.routes.current.ids[self.slot]
    }

    // Keep the port and pin paired in the selected epoch, including after
    // a same-port replacement. Never look up a survivor in a newer epoch.
    fn survivor_pins(&self) -> impl Iterator<Item = (u16, Key)> + '_ {
        let first = self.slot / 3 * 3;
        self.ports
            .into_iter()
            .zip(
                self.epoch.routes.current.ids[first..first + 3]
                    .iter()
                    .copied(),
            )
            .enumerate()
            .filter(move |(offset, _)| *offset != self.slot % 3)
            .map(|(_, peer)| peer)
    }

    // Under the two-ack policy the other two members must still be
    // available while this volume is offline. Observations expire.
    pub(super) async fn survivors(&self) -> Result<()> {
        let deadline = Instant::now() + health::PROBE_LIMIT;
        for (port, id) in self.survivor_pins() {
            let endpoint = health::owner_endpoint(port)?;
            let state = health::probe(endpoint, id, deadline).await;
            if state != "ok" {
                return Err(
                    format!("surviving owner {port} failed the identity probe ({state})").into(),
                );
            }
        }
        Ok(())
    }

    /// A stopped copy on a different group is not authority to sweep that
    /// group. Use the same weighted history as the active routing table.
    pub(super) fn check_large_items(&self, catalog: &Catalog, items: &[(Key, u64)]) -> Result<()> {
        let history = self.epoch.routes.current.placements(&catalog.base.groups)?;
        let current = history
            .last()
            .ok_or("large sweep requires a current placement")?;
        if items
            .iter()
            .any(|(key, _)| current.route(key) != self.slot / 3)
        {
            return Err("every sweep digest must route to the stopped owner's group".into());
        }
        Ok(())
    }

    /// Require both surviving peers of the stopped large owner to prove
    /// their exact profile-bound identities within one probe budget.
    pub(super) async fn large_survivors(&self) -> Result<()> {
        let current = &self.epoch.routes.current;
        if !current.large {
            return Err("large sweep survivors require a large owner placement".into());
        }
        let deadline = Instant::now() + health::PROBE_LIMIT;
        for (port, id) in self.survivor_pins() {
            let mut peer = Frontend::new(connect_owner(port)?, false);
            peer.replica = Some(health::owner_pin(&id, Profile::Large));
            timeout_at(deadline, check_large_pin(&peer))
                .await
                .map_err(|_| format!("surviving large owner {port} identity probe timed out"))?
                .map_err(|error| {
                    format!("surviving large owner {port} failed the identity probe: {error}")
                })?;
        }
        Ok(())
    }
}

async fn verify_destinations(
    catalog: &Catalog,
    source: &Source<'_>,
    current: &Cluster,
    scan: &Selection,
    mut pace: Pacer,
) -> Result<()> {
    for (entry, group) in &scan.entries {
        if *group <= source.slot / 3 || current.shard(&entry.digest) != *group {
            return Err("selected object did not move to an appended group".into());
        }
        catalog
            .check_moved(entry.digest, entry.size, source.epoch.revision)
            .await?;
        // No repair writes and no RAM hits. Check all three pinned owners,
        // streaming at most one response at a time. Charge all three reads.
        for peer in &current.shards[*group] {
            sleep_until(pace.schedule(Instant::now(), entry.size)).await;
            let _permit = current.stream_permit().await?;
            timeout(
                Duration::from_secs(30),
                stream::check_peer(peer, entry.digest, entry.size, current.local_verify),
            )
            .await
            .map_err(|_| "current owner verification timed out")?
            .map_err(|status| {
                format!(
                    "current replica verification failed for {} ({status})",
                    hex(entry.digest)
                )
            })?;
        }
    }
    Ok(())
}

fn audit(owner: &mut Store, entries: &[(Entry, usize)]) -> Result<()> {
    if !entries.is_empty() {
        // One complete reference map, kept current by each manifest commit.
        // A shared chunk is released only on the last local reference.
        owner.enable_ownership_with_actions(|_| {
            Err(io::Error::other("unexpected action on CAS source"))
        })?;
        for (entry, _) in entries {
            if owner.ownership(entry.digest)?.is_none() {
                return Err("reclaim source lost a selected object".into());
            }
        }
    }
    Ok(())
}

fn apply(owner: &mut Store, scan: &Selection) -> Result<u64> {
    for (entry, _) in &scan.entries {
        if !owner.remove_dedicated_cas(entry.digest)? {
            return Err("reclaim source object changed after verification".into());
        }
    }
    if owner.inventory_summary()?.tail_bytes == 0 {
        return Ok(0);
    }
    // A lost report can leave only the final truncation to retry. Without
    // victims this invocation lacks a reference map, so require a fresh audit.
    if scan.entries.is_empty() {
        return Ok(owner.trim()?);
    }
    // The exclusive store retained its map across the committed removals.
    // Recheck extents against it without rereading every survivor.
    Ok(owner.trim_tracked_dedicated_cas()?)
}

pub(crate) async fn reclaim(args: &[String]) -> Result<()> {
    let request = Request::parse(args)?;
    let pace = Pacer::configured()?;
    let catalog = growth::open(request.config, Role::CopyWorker).await?;
    let (initial, _) = catalog.repair_snapshot().await?;
    let source = Source::locate(&catalog, &initial.epoch, &request)?;
    let scope = request.scope(&catalog.fingerprint, source.epoch);
    let after = request.start(&scope)?;
    let mut owner = existing_store(request.directory)?;
    if owner.member_id()? != Some(request.pin) || owner.inventory_summary()?.actions != 0 {
        return Err("reclaim needs the matching dedicated source owner".into());
    }

    source.survivors().await?;
    let history = source
        .epoch
        .routes
        .current
        .placements(&catalog.base.groups)?;
    let scan = selection::select(
        &owner,
        &history,
        source.slot / 3,
        after,
        request.victims,
        request.pages,
    )?;
    audit(&mut owner, &scan.entries)?;
    let router = base_router(catalog.clone())?;
    let (current, revision) = router.routed()?;
    if revision != source.epoch.revision {
        return Err("placement changed while opening reclaim targets".into());
    }
    verify_destinations(&catalog, &source, &current, &scan, pace).await?;
    source.survivors().await?;
    if catalog.repair_snapshot().await?.0.epoch.revision != revision {
        return Err("placement changed during historical copy verification".into());
    }
    // A failed probe cannot leave a partially processed batch. Only
    // interrupted local I/O can leave durable progress before the report.
    let trimmed = if request.apply {
        apply(&mut owner, &scan).map_err(|e| {
            format!("reclaim may have committed removals, retry from the input cursor: {e}")
        })?
    } else {
        0
    };
    // The command can block indefinitely on an unread report pipe. The
    // operator must be able to restart the source as soon as local I/O ends.
    drop(owner);
    let entries: Vec<Value> = scan
        .entries
        .iter()
        .map(|(entry, group)| {
            json!({
                "sha256": hex(entry.digest), "size": entry.size.to_string(), "current_group": group
            })
        })
        .collect();
    let bytes: u64 = scan.entries.iter().map(|(entry, _)| entry.size).sum();
    let report = json!({
        "schema": "forge-quorum-reclaim-v1", "mode": if request.apply { "apply" } else { "preview" },
        "generation": request.generation, "source_port": request.port,
        "pages": scan.pages, "scanned": scan.scanned, "victims": entries.len(),
        "logical_bytes": bytes.to_string(), "trimmed_bytes": trimmed.to_string(),
        "next_cursor": scan.next.map(|key| format!("{scope}:{}",hex(key))), "entries": entries,
    });
    writeln!(io::stdout().lock(), "{report}").map_err(|e| {
        format!("reclaim completed but report failed, retry from the input cursor: {e}")
    })?;
    Ok(())
}

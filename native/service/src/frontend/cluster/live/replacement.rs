//! Phase one of same-port mirror replacement. The control loop owns the
//! returned placement lease and must finish activation across client EOF.
//!
//! Bind the coordinator for strict reopen of a masked authority as well as
//! for first start. Retain startup's exclusive lease on the recovered path.
//! Keep a live Started handle in the coordinator until restore or cutover.
//! Apply its drain result before granting candidate bind or starting a copy.
//! Pause the recovery watcher on the masked route and resume it only after
//! switching to the finalized route. Exact old pending retirements remain
//! fenced in redb.

use super::{
    super::{
        Frontend, action_pin, connect_owner_masked, repair_status,
        replacement::{AuthorityMembership, PlacementLease},
        union,
    },
    Result, Route, State,
};
use crate::{Backend, Cache, frontend::owner::Owner, incoming::member_header};
use forge_service::store::{ReplacementIntent, ReplacementPhase, ReplacementRecord};
use std::{io, net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::{
    net::TcpStream,
    task::spawn_blocking,
    time::{Instant, sleep, timeout, timeout_at},
};

const OWNER_PROBE: Duration = Duration::from_secs(2);
const DRAIN: Duration = crate::RPC_TIMEOUT.saturating_add(Duration::from_secs(5));
// Cache::new initializes eight local jobs. Waiting for an idle pool after
// old handlers leave covers their blocking jobs without taking a foreground slot.
const ACTION_JOBS: usize = 8;

pub(super) enum Begin {
    Started(Started),
    Existing(ReplacementRecord),
}

struct BeginPlan {
    lease: PlacementLease,
    previous: Arc<Route>,
    intent: ReplacementIntent,
}

pub(super) struct Started {
    pub(super) lease: PlacementLease,
    record: ReplacementRecord,
    drain: Option<Drain>,
}

struct Drain {
    route: Arc<Route>,
    retired: Arc<Owner>,
    cache: Cache,
}

impl Drain {
    fn foreground_drained(&self) -> bool {
        Arc::strong_count(&self.route) == 1 && self.cache.slots.available_permits() == ACTION_JOBS
    }
}

impl State {
    /// Preflight, persist, and install the masked route. The controller binds
    /// this to a strict local authority and serializes it with append, abort
    /// and publication. While masked, its route watcher stops normal repair.
    /// Keep Started through client disconnects and use Started::drain before
    /// acknowledging a new attempt. Propagate a fatal outer error out of the
    /// control loop to stop the authority.
    pub(super) async fn begin_replacement(
        &mut self,
        intent: ReplacementIntent,
    ) -> Result<Result<Begin>> {
        let current = self.router.snapshot();
        let cache = match profile(&current) {
            Ok(cache) => cache,
            Err(error) => return Ok(Err(error)),
        };
        let known = match cache
            .run(move |store| {
                let store = store
                    .try_read()
                    .map_err(|_| tonic::Status::unavailable("action store busy"))?;
                let Backend::Standard(db) = &*store else {
                    return Err(tonic::Status::failed_precondition(
                        "replacement requires standard storage",
                    ));
                };
                Ok((
                    db.placement_receipt().map_err(crate::storage_error)?,
                    db.check_replacement_start(intent)
                        .map_err(crate::storage_error)?,
                ))
            })
            .await
        {
            Ok(reply) => reply.into_inner(),
            Err(error) => return Ok(Err(error.into())),
        };
        let (receipt, replay) = known;
        let Some((generation, fingerprint)) = receipt else {
            return Err("replacement authority has no committed receipt".into());
        };
        if current.generation != generation || current.fingerprint != hex(&fingerprint) {
            return Err("replacement authority receipt differs from the serving route".into());
        }
        if let Some(active) = replay {
            if matches!(
                active.phase,
                ReplacementPhase::Aborted | ReplacementPhase::Committed
            ) {
                return Ok(Ok(Begin::Existing(active)));
            }
            let group = usize::from(active.intent.plan.group);
            let slot = usize::from(active.intent.plan.slot);
            if receipt != Some(active.intent.plan.current)
                || current.cluster.shards.get(group).is_none()
                || current.cluster.masked_member(group) != Some(slot)
                || current.follower_pin.is_some()
            {
                return Err("active replacement requires recovery of the masked authority".into());
            }
            // A local attempt has a retired-route marker even after its last
            // RPC reference disappears. Only its retained handle can prove
            // transport drain. Reopened authorities have no old transports.
            if !self.retired.ptr_eq(&std::sync::Weak::new()) {
                return Ok(Err(
                    "active replacement requires its retained start handle or strict restart"
                        .into(),
                ));
            }
            let root = self.root.clone();
            let base = self.base.clone();
            let disk =
                spawn_blocking(move || AuthorityMembership::load(&root, &base).map_err(as_io))
                    .await??;
            if disk.intent() != Some(active.intent) {
                return Err("active replacement does not match the durable envelope".into());
            }
            return Ok(Ok(Begin::Existing(active)));
        }
        if receipt != Some(intent.plan.current) || self.retired.strong_count() != 0 {
            return Ok(Err(
                "stale replacement request or preceding route is still draining".into(),
            ));
        }

        let root = self.root.clone();
        let base = self.base.clone();
        let (lease, disk) = match spawn_blocking(move || {
            // Bound acquisition and drain existing leases off the runtime.
            let lease = match PlacementLease::acquire(&root) {
                Ok(lease) => lease,
                Err(error) => return Ok(Err(as_io(error))),
            };
            let disk = lease.load(&base).map_err(as_io)?;
            Ok::<_, io::Error>(Ok((lease, disk)))
        })
        .await??
        {
            Ok(loaded) => loaded,
            Err(error) => return Ok(Err(error.into())),
        };
        if disk.intent().is_some() {
            return Err("replacement envelope requires strict authority recovery".into());
        }
        let members = disk.members();
        if members.generation != generation
            || repair_status::fingerprint(members, &self.base)? != current.fingerprint
            || action_pin(&self.root, &self.base, members, self.port)? != current.action_pin
        {
            return Err("replacement membership differs from the serving authority".into());
        }
        let plan = intent.plan;
        match members.replacement_plan(&self.base, plan.group, plan.slot, plan.candidate) {
            Ok(expected) if expected == plan => (),
            _ => {
                return Ok(Err(
                    "replacement request differs from the exact pinned triple".into(),
                ));
            }
        }
        let Some(peers) = current.cluster.shards.get(usize::from(plan.group)) else {
            return Err("replacement route is missing its committed shard".into());
        };
        if peers.iter().zip(plan.members).any(|(peer, pin)| {
            peer.owner.is_masked()
                || peer.owner.is_retiring()
                || peer.replica.as_ref() != Some(&member_header(&pin))
        }) {
            return Err("replacement shard has stale or masked owner pins".into());
        }
        if let Err(error) = probe(peers, plan.slot, plan.port).await {
            return Ok(Err(error));
        }
        let plan = BeginPlan {
            lease,
            previous: current,
            intent,
        };
        Ok(plan.activate(self).await?.map(Begin::Started))
    }
}

impl BeginPlan {
    async fn activate(self, state: &mut State) -> Result<Result<Started>> {
        let Self {
            lease,
            previous,
            intent,
        } = self;
        let plan = intent.plan;
        let group = usize::from(plan.group);
        let slot = usize::from(plan.slot);
        let mut shards = previous.cluster.shards.as_ref().clone();
        let retired = Arc::clone(&shards[group][slot].owner);
        shards[group][slot].owner = connect_owner_masked(plan.port, true)?;
        let mut masked = previous.as_ref().clone();
        masked.cluster.shards = Arc::new(shards);
        masked.follower_pin = None;
        let masked = Arc::new(masked);
        let cache = previous.cluster.local_actions()?.clone();
        let store = Arc::clone(&cache.store);
        let base = state.base.clone();
        match timeout(OWNER_PROBE, require_absent(plan.port)).await {
            Ok(Ok(())) => (),
            Ok(Err(error)) => return Ok(Err(error)),
            Err(_) => return Ok(Err("replacement port recheck timed out".into())),
        }

        // The blocking job owns the lease even if shutdown drops the caller.
        // Once publication starts, any failure requires strict recovery.
        let result = spawn_blocking(move || {
            let eligibility = (|| -> io::Result<()> {
                let db = store
                    .try_read()
                    .map_err(|_| io::Error::other("action store busy"))?;
                let Backend::Standard(db) = &*db else {
                    return Err(io::Error::other("replacement requires standard storage"));
                };
                if db.check_replacement_start(intent)?.is_some() {
                    return Err(io::Error::other(
                        "replacement state changed after preflight",
                    ));
                }
                Ok(())
            })();
            if let Err(refused) = eligibility {
                return Ok(Err(refused));
            }
            lease.publish(&base, intent).map_err(as_io)?;
            let mut db = store
                .write()
                .map_err(|_| io::Error::other("action store unavailable"))?;
            let Backend::Standard(db) = &mut *db else {
                return Err(io::Error::other("replacement requires standard storage"));
            };
            let record = db.begin_replacement(intent)?;
            if record.phase != ReplacementPhase::Copying || record.intent != intent {
                return Err(io::Error::other(
                    "durable replacement differs from the published envelope",
                ));
            }
            Ok(Ok((record, lease)))
        })
        .await;
        let (record, lease) = match result {
            Ok(Ok(Ok(committed))) => committed,
            Ok(Ok(Err(refused))) => return Ok(Err(refused.into())),
            Ok(Err(error)) => {
                retired.begin_retirement();
                return Err(format!(
                    "replacement publication uncertain, strict restart required: {error}"
                )
                .into());
            }
            Err(error) => {
                retired.begin_retirement();
                return Err(format!(
                    "replacement publication worker failed, strict restart required: {error}"
                )
                .into());
            }
        };

        // New requests use the same survivor channels, budgets and action
        // pin. Every older route shares the retired transport gate.
        state.admission.replace_follower_pin(None);
        let old = state.router.swap(masked);
        retired.begin_retirement();
        if !Arc::ptr_eq(&old, &previous) {
            return Err("replacement lost coordinator exclusion; strict restart required".into());
        }
        drop(previous);
        state.retired = Arc::downgrade(&old);
        Ok(Ok(Started {
            record,
            lease,
            drain: Some(Drain {
                route: old,
                retired,
                cache,
            }),
        }))
    }
}

impl Started {
    /// A timeout is retryable with this same retained lease and intent.
    /// Foreground RPCs continue to use the masked route while draining.
    pub(super) async fn drain(&mut self, intent: ReplacementIntent) -> Result<ReplacementRecord> {
        if intent != self.record.intent {
            return Err("another replacement intent is active".into());
        }
        if let Some(old) = &self.drain {
            let end = Instant::now() + DRAIN;
            old.retired.drain_retirement(end).await?;
            timeout_at(end, async {
                // A canceled RPC may have queued Store work after it released
                // its Route. Observe all job permits returned before replying.
                while !old.foreground_drained() {
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .map_err(|_| "replacement predecessor did not drain; retry the same intent")?;
            self.drain = None;
        }
        Ok(self.record)
    }
}

fn profile(route: &Route) -> Result<&Cache> {
    let cluster = &route.cluster;
    if !cluster.tolerate_one
        || cluster.ram.is_some()
        || cluster.debt.is_some()
        || route.follower.is_some()
        || cluster.staging.is_some()
    {
        return Err(
            "replacement requires a two-ack local forwarding authority without RAM or edge repair"
                .into(),
        );
    }
    let cache = cluster.local_actions()?;
    if !cache.standard_store {
        return Err("replacement requires standard action storage".into());
    }
    Ok(cache)
}

async fn probe(peers: &[Frontend; 3], slot: u8, port: u16) -> Result<()> {
    #[cfg(feature = "guest-lab")]
    if !crate::guest::destination(port)?.is_loopback() {
        return Err("replacement supports only loopback owner endpoints".into());
    }
    let [a, b] = match slot {
        0 => [&peers[1], &peers[2]],
        1 => [&peers[0], &peers[2]],
        2 => [&peers[0], &peers[1]],
        _ => return Err("replacement slot is outside the original triple".into()),
    };
    timeout(OWNER_PROBE, async {
        require_absent(port).await?;
        union::survivors([a, b], None, 1).await?;
        require_absent(port).await
    })
    .await
    .map_err(|_| "replacement preflight timed out")?
}

async fn require_absent(port: u16) -> Result<()> {
    match TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await {
        Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => Ok(()),
        Err(error) => Err(error.into()),
        Ok(_) => Err("retiring owner still has a listening endpoint".into()),
    }
}

fn hex(key: &[u8; 32]) -> String {
    format!("{:x}", sha2::digest::Output::<sha2::Sha256>::from(*key))
}

fn as_io(error: Box<dyn std::error::Error>) -> io::Error {
    io::Error::other(error.to_string())
}

#[cfg(all(test, not(feature = "guest-lab")))]
mod tests;

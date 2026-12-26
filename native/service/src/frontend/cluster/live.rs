//! Append a pinned triple while staying on the same RPC listener. The old
//! route remains authoritative until destination-first writes and a complete
//! inventory walk cover every key that will move.
pub(super) mod audit;
mod bridge;
pub(super) use bridge::{Bridge, ReplacementWrite};
mod candidate;
mod change;
mod confirmation;
mod control;
mod copy;
mod follow;
#[cfg(test)]
mod growth_fence_tests;
mod lease;
pub(super) use follow::{Follower, exclusive, follower_pin};
#[cfg(test)]
mod planning_tests;
mod replacement;
mod restore;
mod route;
pub(super) use control::serve;
pub(crate) use control::{grow_live, replace_live};
pub(super) use copy::{restage_output, stage_output};
pub(super) use route::{Route, Router};

use super::{
    Cluster, Frontend, Ports, action_pin, connect_owner, layout,
    members::{self, Members},
    repair_status, rotation, union,
};
use crate::{
    Backend,
    incoming::{self, AdmissionLayer},
};
use std::{
    error::Error,
    fs::File,
    future::Future,
    io,
    path::{Path, PathBuf},
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::{
    io::AsyncReadExt,
    net::UnixStream,
    task::JoinHandle,
    time::{sleep, timeout},
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const CONTROL_END: &str = "control connection closed or sent extra input";

pub(super) struct Coordinator {
    socket: control::Socket,
    state: State,
}

struct State {
    root: PathBuf,
    base: Vec<Ports>,
    port: u16,
    metrics_port: Option<u16>,
    router: Router,
    admission: AdmissionLayer,
    // Retain both transport limits across cancelled growth attempts.
    copy_budget: copy::CopyBudget,
    // A still-running dual writer from a previous attempt must not escape
    // the drain of a subsequent attempt with a different destination.
    retired: Weak<Route>,
    // A masked recovery retains its placement lease until strict restoration
    // or a fully verified successor. An incomplete initial drain owns the
    // lease itself until the last predecessor channel has closed.
    replacement_lease: Option<Arc<super::replacement::PlacementLease>>,
    pending_start: Option<replacement::Started>,
    candidate: Option<candidate::Candidate>,
    retired_bridge: Option<(Arc<Bridge>, Weak<Route>)>,
}

impl Coordinator {
    pub(super) fn bind(
        root: &Path,
        base: &[Ports],
        port: u16,
        metrics_port: Option<u16>,
        router: &Router,
        admission: &AdmissionLayer,
        lease: Option<super::replacement::PlacementLease>,
    ) -> Result<Self> {
        Ok(Self {
            socket: control::Socket::bind(root)?,
            state: State {
                root: root.to_owned(),
                base: base.to_vec(),
                port,
                metrics_port,
                router: router.clone(),
                admission: admission.clone(),
                copy_budget: copy::CopyBudget::new(),
                retired: Weak::new(),
                replacement_lease: lease.map(Arc::new),
                pending_start: None,
                candidate: None,
                retired_bridge: None,
            },
        })
    }
}

type Receipt = (u64, [u8; 32]);
struct Plan {
    guard: File,
    expected: Receipt,
    next: Members,
    route: Arc<Route>,
    pin: hyper::header::HeaderValue,
}

impl State {
    async fn plan(&self, request: control::Request, client: &mut UnixStream) -> Result<Plan> {
        if self.replacement_lease.is_some() || self.pending_start.is_some() {
            return Err("finish mirror replacement before growing the placement".into());
        }
        let current = self.router.snapshot();
        if current.generation != request.generation {
            return Err("expected generation differs from serving generation".into());
        }
        if self.retired.strong_count() != 0 {
            return Err("previous transition is still draining, retry shortly".into());
        }
        if request
            .ports
            .iter()
            .any(|port| *port == self.port || Some(*port) == self.metrics_port)
        {
            return Err("new owner overlaps router listener".into());
        }
        check_control(client)?;
        // Edges retain their shared lock until all of their requests drain.
        let root = self.root.clone();
        let base = self.base.clone();
        let large = current.cluster.spool.is_some();
        let store = current.cluster.local_actions()?.store.clone();
        let load = tokio::task::spawn_blocking(move || -> io::Result<_> {
            let load = || -> Result<_> {
                let guard = follow::exclusive(&root)?;
                {
                    let backend = store.try_read().map_err(|_| "action store unavailable")?;
                    let Backend::Standard(db) = &*backend else {
                        return Err("live growth requires standard storage".into());
                    };
                    if db.replacement_state()?.active.is_some() {
                        return Err("an unresolved mirror replacement fences live growth".into());
                    }
                }
                let encode = if large {
                    super::large::manifest
                } else {
                    super::manifest
                };
                if super::read_base(&root, encode)? != base {
                    return Err("base layout changed".into());
                }
                Ok((guard, Members::load_profile(&root, &base, large)?))
            };
            load().map_err(|e| io::Error::other(e.to_string()))
        });
        let (guard, next) = await_placement_load(client, load).await?;
        await_inventory_plan(client, self.inventory_plan(request, current, guard, next)).await
    }

    // Check committed inventory before installing a route that needs all
    // three owners. A failed probe must not interrupt a healthy degraded
    // writer. The ledger can change during these RPCs, so the authoritative
    // empty check remains part of freezing admission in execute_plan.
    async fn check_large_sources(cluster: &Cluster) -> Result<()> {
        cluster
            .local_actions()?
            .run(|store| {
                let db = store
                    .read()
                    .map_err(|_| tonic::Status::internal("action store unavailable"))?;
                if !db
                    .pending_repairs(None)
                    .map_err(crate::storage_error)?
                    .is_empty()
                {
                    return Err(tonic::Status::failed_precondition(
                        "repair backlog is not empty",
                    ));
                }
                Ok(())
            })
            .await?;
        for triple in cluster.shards.iter() {
            union::live_profile_page(triple, None, 1, crate::migration::Profile::Large).await?;
        }
        Ok(())
    }

    async fn inventory_plan(
        &self,
        request: control::Request,
        current: Arc<Route>,
        guard: File,
        mut next: Members,
    ) -> Result<Plan> {
        let large = current.cluster.spool.is_some();
        if next.generation != current.generation
            || repair_status::fingerprint(&next, &self.base)? != current.fingerprint
        {
            return Err("membership differs from active authority".into());
        }
        let expected = (next.generation, next.fingerprint(&self.base)?);
        next.generation = next
            .generation
            .checked_add(1)
            .ok_or("membership generation exhausted")?;
        next.added.push((request.ports, request.weight));
        let groups = next.ports(&self.base)?;
        #[cfg(feature = "guest-lab")]
        crate::guest::validate(&groups)?;
        if current.cluster.ledger_generation.is_some() {
            Self::check_large_sources(&current.cluster).await?;
        }
        let ids = Members::discover_profile(&[request.ports], large)
            .await?
            .ids;
        next.ids.extend_from_slice(&ids);
        let fingerprint = repair_status::fingerprint(&next, &self.base)?;
        let action_pin = action_pin(&self.root, &self.base, &next, self.port)?;
        let mut shards = current.cluster.shards.as_ref().clone();
        let mut triple = Vec::with_capacity(3);
        for (port, id) in request.ports.into_iter().zip(ids) {
            triple.push(Frontend {
                owner: connect_owner(port)?,
                replica: Some(incoming::member_header(&id)),
                ..current.cluster.transport().clone()
            });
        }
        // Also require an inventory-capable destination so a subsequent
        // expansion can enumerate this group without restarting its owners.
        let mut triple: [Frontend; 3] = triple.try_into().map_err(|_| "incomplete new group")?;
        if large {
            // Never extend the startup allowance for one absent owner to a
            // newly discovered triple. Require all typed pins before staging.
            members::require_large_members(
                std::slice::from_mut(&mut triple),
                false,
                current.cluster.local_verify,
            )
            .await?;
            union::live_profile_page(&triple, None, 1, crate::migration::Profile::Large).await?;
        } else {
            union::live_page(&triple, None, 1).await?;
        }
        shards.push(triple);
        let cluster = Cluster {
            ledger_generation: current.cluster.ledger_generation.map(|_| next.generation),
            shards: Arc::new(shards),
            placement: Arc::new(current.cluster.placement.append(request.weight)?),
            rotation: Arc::new(rotation::Rotation::new(groups.len())),
            metrics: current
                .cluster
                .metrics
                .as_ref()
                .map(|m| Arc::new(m.expanded())),
            ..current.cluster.clone()
        };
        let pin = action_pin.parse()?;
        let route = Arc::new(Route {
            cluster,
            generation: next.generation,
            fingerprint,
            action_pin,
            follower_pin: current.follower_pin.clone(),
            follower: None,
        });
        Ok(Plan {
            guard,
            expected,
            next,
            route,
            pin,
        })
    }

    // Inner errors leave the old route live. An outer error means publication
    // may have reached durable storage and the authority must stop serving.
    async fn execute(
        &mut self,
        request: control::Request,
        client: &mut UnixStream,
    ) -> Result<Result<String>> {
        let plan = match self.plan(request, client).await.and_then(|plan| {
            check_control(client)?;
            Ok(plan)
        }) {
            Ok(plan) => plan,
            Err(error) => return Ok(Err(error)),
        };
        self.execute_plan(plan, client).await
    }

    async fn execute_plan(
        &mut self,
        plan: Plan,
        client: &mut UnixStream,
    ) -> Result<Result<String>> {
        let mut transition = self.router.snapshot().as_ref().clone();
        // Serialize the zero-backlog test with repair insertion, including
        // blocking jobs left behind by cancelled handlers. No transaction or
        // store lock is held across a peer RPC. The marker travels with the
        // publication job even if this authority shuts down during commit.
        let freeze = if transition.cluster.ledger_generation.is_some() {
            let Some(cache) = transition.cluster.local_actions().ok() else {
                return Ok(Err("large repair admission requires local storage".into()));
            };
            let fence = cache
                .run(|store| {
                    let db = store
                        .read()
                        .map_err(|_| tonic::Status::internal("action store unavailable"))?;
                    db.freeze_empty_repairs()
                        .map_err(|e| tonic::Status::failed_precondition(e.to_string()))
                })
                .await;
            match fence {
                Ok(fence) => {
                    transition.cluster.tolerate_one = false;
                    Some(fence.into_inner())
                }
                Err(reason) => {
                    return Ok(Err(format!(
                        "large repair freeze refused: {}",
                        reason.message()
                    )
                    .into()));
                }
            }
        } else {
            None
        };
        // The ledger check can wait on a writer even after all owner
        // probes have succeeded. Do not expose a candidate if the caller
        // ended the request during that wait, even for a single RPC.
        if let Err(error) = check_control(client) {
            return Ok(Err(error));
        }
        let bridge = Bridge::new(plan.route.cluster.clone());
        transition.cluster.staging = Some(bridge.clone());
        let previous = self.router.swap(Arc::new(transition));
        let mut byte = [0];
        const RETAIN: &str = "destination unavailable, retaining original placement";
        let copied = tokio::select! {
            biased;
            _=client.read(&mut byte)=>Err(CONTROL_END.into()),
            _=bridge.cancelled()=>Err(RETAIN.into()),
            result=migrate(&previous,&plan.route,&bridge.writers,&self.copy_budget)=>result,
        };
        // The select can finish on a different task from a failed write.
        // Claim publication before any durable change to close that race.
        let (report, actions) = match copied.and_then(|report| {
            if bridge.publish() {
                Ok(report)
            } else {
                Err(RETAIN.into())
            }
        }) {
            Ok(report) => report,
            Err(error) => {
                self.retired = Arc::downgrade(&self.router.swap(previous));
                return Ok(Err(error));
            }
        };
        let Plan {
            guard,
            expected,
            next,
            route,
            pin,
        } = plan;
        let root = self.root.clone();
        let base = self.base.clone();
        let store = previous.cluster.local_actions()?.store.clone();
        let generation = next.generation;
        let successor = (generation, next.fingerprint(&base)?);
        // Move the fence into the blocking job as well. A shutdown cannot
        // release it in the middle of a durable publication.
        let announced = route.clone();
        let (_guard, _freeze) = tokio::task::spawn_blocking(move || -> io::Result<_> {
            let mut backend = store
                .write()
                .map_err(|_| io::Error::other("action store unavailable"))?;
            let Backend::Standard(db) = &mut *backend else {
                return Err(io::Error::other("live growth requires standard storage"));
            };
            db.prepare_placement(expected, successor)?;
            next.publish(&root, &base)
                .map_err(|e| io::Error::other(e.to_string()))?;
            db.resume_placement(successor.0, successor.1)?;
            drop(backend);
            if let Some(follower) = &announced.follower_pin
                && let Err(e) = confirmation::publish(&root, &announced.action_pin, follower)
            {
                eprintln!("idle edges will need a live placement confirmation ({e})");
            }
            Ok((guard, freeze))
        })
        .await??;
        self.admission.replace_action_pin(pin);
        self.retired = Arc::downgrade(&self.router.swap(route));
        Ok(Ok(format!(
            "generation={generation} scanned={} moved={} bytes={} writes={} actions={actions}",
            report.scanned, report.moved, report.bytes, report.writes
        )))
    }
}

fn check_control(client: &UnixStream) -> Result<()> {
    match client.try_read(&mut [0]) {
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(()),
        _ => Err(CONTROL_END.into()),
    }
}

async fn await_placement_load<T>(
    client: &mut UnixStream,
    mut load: JoinHandle<io::Result<T>>,
) -> Result<T> {
    let mut byte = [0];
    tokio::select! {
        biased;
        _ = client.read(&mut byte) => {
            // Abort a queued load. Join even on disconnect if the job has
            // started so no detached load can hold the placement lock.
            load.abort();
            let _ = load.await;
            Err(CONTROL_END.into())
        }
        loaded = &mut load => Ok(loaded??),
    }
}

async fn await_inventory_plan<T>(
    client: &mut UnixStream,
    plan: impl Future<Output = Result<T>>,
) -> Result<T> {
    // This phase owns the placement guard and performs no publication. Drop
    // it on a control read before installing any bridge.
    let mut byte = [0];
    tokio::select! {
        biased;
        _ = client.read(&mut byte) => Err(CONTROL_END.into()),
        result = plan => result,
    }
}

async fn migrate(
    previous: &Arc<Route>,
    next: &Route,
    writers: &bridge::Writers,
    copy_budget: &copy::CopyBudget,
) -> Result<(copy::Report, u64)> {
    // Every RPC admitted after the exchange uses the write bridge, including
    // requests on already established HTTP/2 connections. Only earlier
    // handlers need to drain before the first page.
    timeout(Duration::from_secs(35), async {
        while Arc::strong_count(previous) > 1 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .map_err(|_| "pre-transition RPCs did not drain")?;
    // The live routes keep their steady-state acknowledgement policy.
    // Copy and audit use strict views throughout a debt-fenced transition.
    let mut source = previous.cluster.clone();
    let mut target = next.cluster.clone();
    if source.ledger_generation.is_some() {
        source.tolerate_one = false;
        target.tolerate_one = false;
    }
    let report = copy::migrate(&source, &target, writers, copy_budget).await?;
    let actions = audit::verify(&target).await?;
    Ok((report, actions))
}

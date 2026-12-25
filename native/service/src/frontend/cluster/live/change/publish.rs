//! Build the successor under the same placement lease that excluded the
//! retired volume. Keep the mask on failures and rescan from the beginning
//! on retry. There is no durable copy cursor or cached proof of presence.
use super::super::{
    super::replacement::{
        reopen_authority,
        verification::{self, Verification},
    },
    Bridge, Cluster, Members, Route, action_pin,
    candidate::Candidate,
    confirmation, follower_pin, repair_status,
};
use super::{DRAIN, Intent, Phase, Result, State, restore};
use crate::Backend;
use std::{io, sync::Arc, time::Duration};
use tokio::{io::AsyncReadExt as _, net::UnixStream, time::Instant};

const COPY_LIMIT: Duration = Duration::from_secs(3600);

struct Successor {
    members: Members,
    route: Route,
    predecessor: Members,
}

impl State {
    async fn successor(&mut self, intent: Intent) -> Result<Successor> {
        let current = self.router.snapshot();
        let (group, slot) = restore::validate_mask(&current, intent)?;
        if current.cluster.staging.is_some() || current.follower_pin.is_some() {
            return Err("transition already active on masked route".into());
        }
        let lease = self
            .replacement_lease
            .clone()
            .ok_or("missing placement lease")?;
        let base = self.base.clone();
        let snapshot = tokio::task::spawn_blocking(move || {
            lease
                .load(&base)
                .map_err(|e| io::Error::other(e.to_string()))
        })
        .await??;
        let predecessor = snapshot.members().clone();
        let mut members = predecessor.clone();
        let plan = intent.plan;
        if snapshot.intent() != Some(intent)
            || members.replacement_plan(&self.base, plan.group, plan.slot, plan.candidate)? != plan
        {
            return Err("replacement envelope differs from the active intent".into());
        }
        members.generation = plan.next.0;
        members.ids[group * 3 + slot] = plan.candidate;
        if members.fingerprint(&self.base)? != plan.next.1 {
            return Err("successor differs from the planned replacement".into());
        }
        if self.candidate.is_none() {
            self.candidate = Some(Candidate::new(&current, intent)?);
        }
        let candidate = self.candidate.as_ref().expect("candidate installed");
        candidate.confirm(Instant::now() + DRAIN).await?;
        let cluster = candidate.successor(&current, intent)?;
        let route = Route {
            cluster,
            generation: members.generation,
            fingerprint: repair_status::fingerprint(&members, &self.base)?,
            action_pin: action_pin(&self.root, &self.base, &members, self.port)?,
            follower_pin: Some(follower_pin(&self.root, self.port, true, &members)?),
            follower: None,
        };
        Ok(Successor {
            members,
            route,
            predecessor,
        })
    }

    pub(in super::super) async fn resume(
        &mut self,
        intent: Intent,
        client: &mut UnixStream,
    ) -> Result<Result<String>> {
        let next = match self.successor(intent).await {
            Ok(next) => next,
            Err(error) => return Ok(Err(error)),
        };
        let current = self.router.snapshot();
        let masked = current.as_ref().clone();
        let bridge = Bridge::replacement(&masked.cluster, next.route.cluster.clone(), intent)?;
        let mut copying = masked.clone();
        copying.cluster.staging = Some(bridge.clone());
        let original = self.router.swap(Arc::new(copying));
        if !Arc::ptr_eq(&current, &original) {
            return Err("authority changed during replacement".into());
        }
        self.retired = Arc::downgrade(&original);
        drop(original);
        drop(current);

        let mut extra = [0];
        let copied = tokio::select! {
            biased;
            _ = client.read(&mut extra) => Err("replacement client disconnected or sent extra input".into()),
            result = self.copy_and_check(&masked.cluster, &next, intent) => result,
        };
        let proof = match copied {
            Ok(proof) => proof,
            Err(error) => {
                // Two different snapshots may still have work. Keep both
                // retirements across EOF and refuse a new walk until drained.
                if !bridge.abandon_replacement() {
                    return Err("replacement lost publication exclusion".into());
                }
                let staging = self.router.swap(Arc::new(masked));
                self.retired_bridge = Some((bridge, Arc::downgrade(&staging)));
                return Ok(Err(error));
            }
        };
        if !bridge.publish() {
            return Err("replacement publication lost its bridge".into());
        }
        // Never select against EOF past this point. Acknowledged writes
        // behind a scan cursor have finished on all three successor copies.
        bridge.drain_mutations(Instant::now() + DRAIN).await?;
        self.publish_replacement(next, intent).await?;
        Ok(Ok(format!(
            "operation={} generation={} state=committed scanned={} objects={} writes={} bytes={} survivor_copies={} debt={} debt_copies={} actions={}",
            intent.id,
            intent.plan.next.0,
            proof.scanned,
            proof.objects,
            proof.candidate_copies,
            proof.candidate_bytes,
            proof.survivor_copies,
            proof.debt,
            proof.debt_copies,
            proof.actions
        )))
    }

    async fn copy_and_check(
        &self,
        source: &Cluster,
        next: &Successor,
        intent: Intent,
    ) -> Result<Verification> {
        restore::drain(&self.retired, Instant::now() + DRAIN).await?;
        let history = next.predecessor.placements(&self.base)?;
        let proof = verification::verify(
            source,
            &next.route.cluster,
            &intent.plan,
            &history,
            Instant::now() + COPY_LIMIT,
        )
        .await?;
        self.candidate
            .as_ref()
            .ok_or("candidate disappeared")?
            .confirm(Instant::now() + DRAIN)
            .await?;
        Ok(proof)
    }

    async fn publish_replacement(&mut self, next: Successor, intent: Intent) -> Result<()> {
        let Successor {
            members, mut route, ..
        } = next;
        let action_pin = route.action_pin.parse()?;
        let follower = route
            .follower_pin
            .as_deref()
            .ok_or("missing successor epoch")?;
        let follower_header = follower.parse()?;
        let root = self.root.clone();
        let base = self.base.clone();
        let lease = self
            .replacement_lease
            .clone()
            .ok_or("missing replacement lease")?;
        let store = route.cluster.local_actions()?.store.clone();
        let action = route.action_pin.clone();
        let follower = follower.to_owned();
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            let as_io = |e: Box<dyn std::error::Error>| io::Error::other(e.to_string());
            let mut db = store
                .write()
                .map_err(|_| io::Error::other("action store unavailable"))?;
            let Backend::Standard(db) = &mut *db else {
                return Err(io::Error::other(
                    "replacement requires standard action storage",
                ));
            };
            let snapshot = lease.load(&base).map_err(as_io)?;
            if snapshot.intent() != Some(intent)
                || db.placement_receipt()? != Some(intent.plan.current)
            {
                return Err(io::Error::other(
                    "replacement predecessor changed before publication",
                ));
            }
            if db.prepare_replacement(intent)?.phase != Phase::Prepared {
                return Err(io::Error::other("unexpected replacement prepare phase"));
            }
            members.publish(&root, &base).map_err(as_io)?;
            let snapshot = lease.load(&base).map_err(as_io)?;
            if snapshot.intent().is_some()
                || *snapshot.members() != members
                || reopen_authority(db, &snapshot, &base, true, true)
                    .map_err(as_io)?
                    .is_some()
                || db.placement_receipt()? != Some(intent.plan.next)
            {
                return Err(io::Error::other(
                    "replacement did not finalize on strict reopen",
                ));
            }
            if let Err(error) = confirmation::publish(&root, &action, &follower) {
                eprintln!("idle edges will need a live placement confirmation ({error})");
            }
            Ok(())
        })
        .await??;
        route.cluster.tolerate_one = true;
        self.admission.replace_action_pin(action_pin);
        self.retired = Arc::downgrade(&self.router.swap(Arc::new(route)));
        self.admission.replace_follower_pin(Some(follower_header));
        self.candidate = None;
        self.replacement_lease = None;
        Ok(())
    }
}

//! Serialize a same-slot change with growth on the authority's one control
//! socket. The outer error stops the authority when disk state is ambiguous.
//! The inner result can be reported while serving the current generation.

use super::{
    super::replacement::AuthorityMembership,
    Result, State, audit,
    control::{Change, Operation},
    replacement::Begin,
    restore,
};
use crate::storage_error;
use forge_service::store::{ReplacementIntent as Intent, ReplacementPhase as Phase};
use sha2::{Sha256, digest::Output};
use std::{io, sync::Arc, time::Duration};
use tokio::{net::UnixStream, time::Instant};

mod publish;

const DRAIN: Duration = Duration::from_secs(35);

fn report(intent: Intent, generation: u64, stage: &str) -> String {
    format!(
        "operation={} generation={generation} state={stage}",
        intent.id
    )
}

impl State {
    // Reconstruct the plan locally. Only an exact request can reuse an
    // active attempt or the most recently completed operation's receipt.
    async fn resolve_intent(&self, request: Change) -> Result<(Intent, Option<Phase>)> {
        let route = self.router.snapshot();
        let cache = route.cluster.local_actions()?;
        let (committed, state) = cache
            .run(|store| {
                audit::read(store, |db| {
                    Ok((
                        db.placement_receipt().map_err(storage_error)?,
                        db.replacement_state().map_err(storage_error)?,
                    ))
                })
            })
            .await?
            .into_inner();
        let (generation, fingerprint) = committed.ok_or("no committed placement")?;
        if route.generation != generation
            || route.fingerprint != format!("{:x}", Output::<Sha256>::from(fingerprint))
        {
            return Err("serving generation differs from replacement authority".into());
        }
        if let Some(record) = state
            .active
            .or(state.last.filter(|r| r.intent.id == request.attempt))
        {
            let intent = record.intent;
            let plan = intent.plan;
            let expected = if record.phase == Phase::Committed {
                plan.next
            } else {
                plan.current
            };
            if intent.id != request.attempt
                || plan.port != request.owner
                || plan.current.0 != request.generation
                || plan.candidate != request.candidate
                || committed != Some(expected)
            {
                return Err("stale or conflicting replacement operation".into());
            }
            return Ok((intent, Some(record.phase)));
        }
        if request.operation != Operation::Begin || request.generation != generation {
            return Err("begin a fresh replacement against the current generation".into());
        }
        // This provisional snapshot is rechecked under the exclusive lease
        // before a single change can be made to the mounted placement.
        let base = self.base.clone();
        let root = self.root.clone();
        let plan = tokio::task::spawn_blocking(move || -> io::Result<_> {
            let map_error = |err: Box<dyn std::error::Error>| io::Error::other(err.to_string());
            let snapshot = AuthorityMembership::load(&root, &base).map_err(map_error)?;
            let members = snapshot.members();
            let at = members
                .ports(&base)
                .map_err(map_error)?
                .into_iter()
                .flatten()
                .position(|port| port == request.owner)
                .ok_or_else(|| io::Error::other("unknown replacement owner"))?;
            members
                .replacement_plan(&base, (at / 3) as u8, (at % 3) as u8, request.candidate)
                .map_err(map_error)
        })
        .await??;
        Ok((
            Intent {
                id: request.attempt,
                plan,
            },
            None,
        ))
    }

    async fn drain_attempt(&mut self, intent: Intent) -> Result<()> {
        if let Some(start) = self.pending_start.as_mut() {
            start.drain(intent).await?;
            let start = self
                .pending_start
                .take()
                .expect("start retained during drain");
            self.replacement_lease = Some(Arc::new(start.lease));
        }
        if let Some((bridge, route)) = self.retired_bridge.as_ref() {
            let until = Instant::now() + DRAIN;
            bridge.drain_mutations(until).await?;
            restore::drain(route, until).await?;
            restore::drain(&self.retired, until).await?;
            self.retired_bridge = None;
        }
        Ok(())
    }

    async fn retire_candidate(&mut self) -> Result<()> {
        if let Some(candidate) = self.candidate.as_ref() {
            candidate.retire(Instant::now() + DRAIN).await?;
            self.candidate = None;
        }
        Ok(())
    }

    pub(super) async fn replace(
        &mut self,
        request: Change,
        client: &mut UnixStream,
    ) -> Result<Result<String>> {
        let (intent, phase) = match self.resolve_intent(request).await {
            Ok(plan) => plan,
            Err(error) => return Ok(Err(error)),
        };
        match (phase, request.operation) {
            (Some(Phase::Committed), Operation::Resume) => {
                return Ok(Ok(report(intent, intent.plan.next.0, "committed")));
            }
            (Some(Phase::Aborted), Operation::Restore | Operation::Abort) => {
                return Ok(Ok(report(intent, intent.plan.current.0, "restored")));
            }
            (Some(Phase::Committed | Phase::Aborted), _) => {
                return Ok(Err("replacement operation already resolved".into()));
            }
            (None, Operation::Begin) => match self.begin_replacement(intent).await? {
                Ok(Begin::Started(started)) => self.pending_start = Some(started),
                Ok(Begin::Existing(record)) => {
                    return Err(format!(
                        "replacement changed during admission: {:?}",
                        record.phase
                    )
                    .into());
                }
                Err(error) => return Ok(Err(error)),
            },
            _ => {}
        }
        if let Err(error) = self.drain_attempt(intent).await {
            return Ok(Err(error));
        }
        if self.replacement_lease.is_none() {
            return Err("masked authority lost its placement lease".into());
        }
        match request.operation {
            Operation::Begin if phase.is_none() || phase == Some(Phase::Copying) => {
                Ok(Ok(report(intent, intent.plan.current.0, "masked")))
            }
            Operation::Resume if phase == Some(Phase::Copying) => self.resume(intent, client).await,
            Operation::Abort => {
                let result = self.abort_replacement(intent).await?;
                if result.is_ok()
                    && let Err(error) = self.retire_candidate().await
                {
                    return Ok(Err(error));
                }
                Ok(result)
            }
            Operation::Restore if matches!(phase, Some(Phase::Abandoned | Phase::Restoring)) => {
                if let Err(error) = self.retire_candidate().await {
                    return Ok(Err(error));
                }
                self.restore_replacement(intent).await
            }
            _ => Ok(Err("operation conflicts with replacement phase".into())),
        }
    }
}

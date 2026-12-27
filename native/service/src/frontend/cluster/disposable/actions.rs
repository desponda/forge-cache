//! A disposable action is usable only while its whole closure verifies.
use super::{
    super::{ranges::Plan, stream::check_disposable_sources},
    Disposable, Routes,
    handoff::Stage,
};
use crate::{
    action_record::Edge,
    actions::{Closure, OutputProfile, Stored, action_key, validate_publication},
    api::{
        ActionResult, GetActionResultRequest, UpdateActionResultRequest,
        action_cache_server::ActionCache,
    },
    bytestream::transfer,
    frontend::{Frontend, OWNER_TIMEOUT},
    scope,
};
use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT};
use std::{future::Future, sync::Arc};
use tokio::time::{Instant, timeout_at};
use tonic::{Code, Request, Response, Status};

impl Routes {
    // Slot numbers survive both expansion and replacement. An append keeps
    // existing pins, but a different pin invalidates evidence from that
    // slot. Any earlier home could have supplied the verified bytes.
    fn still_covers(&self, earlier: &Self, closure: &Closure) -> bool {
        if Arc::ptr_eq(&self.owners, &earlier.owners) {
            return true;
        }
        let unchanged = |slot: usize| {
            self.owners
                .get(slot)
                .is_some_and(|peer| peer.replica == earlier.owners[slot].replica)
        };
        closure
            .payloads()
            .chain(closure.descriptors())
            .all(|(key, _)| {
                unchanged(earlier.index(&key)) && earlier.other_slots(&key).all(unchanged)
            })
    }
}

impl Disposable {
    fn action_profile(&self) -> OutputProfile {
        if self.spool.is_some() {
            OutputProfile::Large
        } else {
            OutputProfile::Standard
        }
    }

    async fn prove_action(
        &self,
        closure: Closure,
        recorded: Option<&[Edge]>,
        stage: Option<&mut Stage>,
        local_verify: bool,
    ) -> Result<Option<Closure>, Status> {
        let deadline = Instant::now() + OWNER_TIMEOUT;
        timeout_at(deadline, async {
            let transport = self.transport();
            let _permit = transfer(&transport.transfers, &transport.transfer_waiters).await?;
            let routes = self.routes();
            let verified = verify_closure(
                closure,
                self.action_profile(),
                recorded,
                stage,
                |edge, retain| {
                    read_dependency_with_fallback(
                        routes.primary(&edge.0),
                        routes.alternatives(&edge.0),
                        edge,
                        retain,
                        local_verify,
                        deadline,
                    )
                },
            )
            .await?;
            // Do not return a hit or start a publication using proof
            // retired while another dependency was still in flight.
            Ok(verified.filter(|proof| {
                self.growth.is_none() || self.routes().still_covers(&routes, proof)
            }))
        })
        .await
        .map_err(|_| Status::deadline_exceeded("disposable action proof timed out"))?
    }
}

async fn read_dependency_with_fallback<'a>(
    primary: &'a Frontend,
    alternatives: impl IntoIterator<Item = &'a Frontend>,
    (key, size): Edge,
    retain: bool,
    local_verify: bool,
    deadline: Instant,
) -> Result<Option<Vec<u8>>, Status> {
    let result = if local_verify && !retain {
        check_disposable_sources(primary, alternatives, (key, size), deadline)
            .await
            .map(|()| Vec::new())
    } else {
        let plan = if retain {
            Plan::whole(key, size)
        } else {
            Plan::verify_only(key, size, false)
        };
        super::stream::read_verified_sources(primary, alternatives, &plan, deadline).await
    };
    match result {
        Err(error) if error.code() == Code::NotFound => Ok(None),
        result => result.map(Some),
    }
}

fn owner_size((_, size): Edge, profile: OutputProfile) -> Result<(), Status> {
    let limit = match profile {
        OutputProfile::Standard => OBJECT_LIMIT,
        OutputProfile::Large => LARGE_OBJECT_LIMIT,
    };
    if size > limit as u64 {
        return Err(Status::resource_exhausted(
            "action dependency exceeds disposable owner limit",
        ));
    }
    Ok(())
}

async fn verify_closure<F, Read>(
    mut closure: Closure,
    profile: OutputProfile,
    recorded: Option<&[Edge]>,
    mut stage: Option<&mut Stage>,
    mut read: F,
) -> Result<Option<Closure>, Status>
where
    F: FnMut(Edge, bool) -> Read,
    Read: Future<Output = Result<Option<Vec<u8>>, Status>>,
{
    for edge in closure
        .payloads()
        .chain(recorded.into_iter().flatten().copied())
    {
        owner_size(edge, profile)?;
    }
    let mut missing_tree = false;
    for edge in closure.descriptors() {
        if let Some(bytes) = read(edge, true).await? {
            closure.expand(edge, &bytes)?;
            if let Some(stage) = stage.as_deref_mut()
                && stage.needs(edge)
            {
                stage.accept(edge, bytes);
            }
        } else {
            missing_tree = true;
        }
    }
    if !missing_tree && recorded.is_some() {
        closure.check(recorded)?;
    }
    let mut missing = missing_tree;
    // Recorded edges are authenticated as part of the stored row. If a
    // descriptor is missing, still check the leaves we already know about.
    // The closure remains a miss until it can be expanded and checked.
    let payloads: Vec<_> = if let Some(edges) = recorded.filter(|_| missing_tree) {
        if closure
            .payloads()
            .any(|edge| edges.binary_search(&edge).is_err())
        {
            return Err(Status::data_loss("invalid stored action closure"));
        }
        edges
            .iter()
            .copied()
            .filter(|&edge| !closure.is_descriptor(edge))
            .collect()
    } else {
        closure.payloads().collect()
    };
    for edge in payloads {
        owner_size(edge, profile)?;
        // An existing RAM lease saves a second buffer, never a proof.
        // A failed read still invalidates this action even if RAM has it.
        let pending = stage.as_deref_mut().filter(|s| s.needs(edge));
        match read(edge, pending.is_some()).await? {
            Some(bytes) => {
                if let Some(stage) = pending {
                    stage.accept(edge, bytes);
                }
            }
            None => missing = true,
        }
    }
    Ok((!missing).then_some(closure))
}

#[tonic::async_trait]
impl ActionCache for Disposable {
    async fn get_action_result(
        &self,
        request: Request<GetActionResultRequest>,
    ) -> Result<Response<ActionResult>, Status> {
        let request = request.into_inner();
        scope(&request.instance_name, request.digest_function, 0)?;
        let (key, size) = action_key(request.action_digest.as_ref())?;
        let bytes = self.actions.get((key, size)).await?;
        let stored = Stored::decode(&bytes)?;
        let closure =
            Closure::with_profile(&stored.result, self.action_profile()).map_err(|error| {
                if error.code() == Code::NotFound {
                    Status::data_loss("invalid stored action dependency")
                } else {
                    error
                }
            })?;
        if let Some(edges) = &stored.edges {
            closure.validate_recorded(edges)?;
        }
        drop(bytes);
        let mut stage = self
            .handoff
            .as_ref()
            .and_then(|handoff| match &stored.edges {
                Some(edges) => handoff.begin(edges),
                None => handoff.begin_direct(closure.payloads()),
            });
        // Even if reservation failed, finish the ordinary proof so that
        // pressure cannot turn a corrupt owner response into a cache miss.
        if self
            .prove_action(
                closure,
                stored.edges.as_deref(),
                stage.as_mut(),
                self.local_verify,
            )
            .await?
            .is_none()
        {
            return Err(Status::not_found("disposable action output unavailable"));
        }
        if self.handoff.is_some() && !stage.is_some_and(Stage::publish) {
            return Err(Status::not_found("disposable handoff unavailable"));
        }
        Ok(Response::new(stored.result))
    }

    async fn update_action_result(
        &self,
        request: Request<UpdateActionResultRequest>,
    ) -> Result<Response<ActionResult>, Status> {
        let request = request.into_inner();
        scope(&request.instance_name, request.digest_function, 0)?;
        let (key, size) = action_key(request.action_digest.as_ref())?;
        let result = request
            .action_result
            .ok_or_else(|| Status::invalid_argument("missing action result"))?;
        validate_publication(&result)?;
        let closure = Closure::with_profile(&result, self.action_profile()).map_err(|error| {
            if error.code() == Code::NotFound {
                Status::failed_precondition("invalid or unsupported action dependency")
            } else {
                error
            }
        })?;
        let closure = self
            .prove_action(closure, None, None, false)
            .await?
            .ok_or_else(|| Status::failed_precondition("disposable action output unavailable"))?;
        let bytes = closure.encode(&result)?;
        self.actions.put((key, size), bytes).await?;
        Ok(Response::new(result))
    }
}

#[cfg(test)]
mod tests;

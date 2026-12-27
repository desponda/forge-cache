//! A disposable action is usable only while its whole closure verifies.
use super::{
    super::{
        ranges::Plan,
        stream::{check_disposable_sources, payload_peer_timeout, replay_fetch},
    },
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
    frontend::{
        Frontend, OWNER_TIMEOUT,
        spool_lease::{Reservation, SpoolFile},
    },
    scope,
};
use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT};
use std::{future::Future, sync::Arc};
use tokio::{sync::OwnedSemaphorePermit, time::Instant};
use tonic::{Code, Request, Response, Status};

impl Routes {
    // Either proof path can succeed on any earlier home. Take one final
    // snapshot and conservatively require coverage of the whole prior set.
    fn still_covers(&self, earlier: &Self, closure: &Closure) -> bool {
        if self.same_sources(earlier) {
            return true;
        }
        closure
            .payloads()
            .chain(closure.descriptors())
            .all(|(key, _)| self.covers_sources(earlier, &key))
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
        super::proof_until(deadline, async {
            let transport = self.transport();
            let permit = transfer(&transport.transfers, &transport.transfer_waiters).await?;
            let (spool_transfer, _permit) =
                if stage.as_ref().is_some_and(|stage| stage.captures_file()) {
                    (Some(Arc::new(permit)), None)
                } else {
                    (None, Some(permit))
                };
            let routes = self.routes();
            let verified = verify_closure(
                closure,
                self.action_profile(),
                recorded,
                stage,
                |edge, intent| {
                    read_dependency_with_fallback(
                        routes.primary(&edge.0),
                        routes.alternatives(&edge.0),
                        edge,
                        intent,
                        local_verify,
                        spool_transfer.as_ref(),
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
    }
}

enum Retain {
    VerifyOnly,
    Buffer,
    File(Reservation),
}

enum Proof {
    Buffered(Vec<u8>),
    File(Option<Arc<SpoolFile>>),
}

async fn read_dependency_with_fallback<'a>(
    primary: &'a Frontend,
    alternatives: impl IntoIterator<Item = &'a Frontend>,
    (key, size): Edge,
    intent: Retain,
    local_verify: bool,
    transfer: Option<&Arc<OwnedSemaphorePermit>>,
    deadline: Instant,
) -> Result<Option<Proof>, Status> {
    let result = match intent {
        Retain::File(reservation) => {
            let transfer = transfer.expect("action spool owns a transfer permit");
            let until = deadline.min(Instant::now() + payload_peer_timeout(size));
            let mut reservation = Some(reservation);
            let mut result = Err(Status::not_found("storage owner absent"));
            for peer in std::iter::once(primary).chain(alternatives) {
                result = super::proof_until(
                    until,
                    replay_fetch::handoff(peer, key, size, &mut reservation, transfer, until),
                )
                .await;
                if !matches!(&result, Err(error) if error.code() == Code::NotFound) {
                    break;
                }
            }
            result.map(Proof::File)
        }
        Retain::VerifyOnly if local_verify => {
            check_disposable_sources(primary, alternatives, (key, size), deadline)
                .await
                .map(|()| Proof::Buffered(Vec::new()))
        }
        intent => {
            let plan = if matches!(intent, Retain::Buffer) {
                Plan::whole(key, size)
            } else {
                Plan::verify_only(key, size, false)
            };
            super::stream::read_verified_sources(primary, alternatives, &plan, deadline)
                .await
                .map(Proof::Buffered)
        }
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
    F: FnMut(Edge, Retain) -> Read,
    Read: Future<Output = Result<Option<Proof>, Status>>,
{
    for edge in closure
        .payloads()
        .chain(recorded.into_iter().flatten().copied())
    {
        owner_size(edge, profile)?;
    }
    let mut missing_tree = false;
    for edge in closure.descriptors() {
        match read(edge, Retain::Buffer).await? {
            Some(Proof::Buffered(bytes)) => {
                closure.expand(edge, &bytes)?;
                if let Some(stage) = stage.as_deref_mut()
                    && stage.needs(edge)
                {
                    stage.accept(edge, bytes);
                }
            }
            Some(Proof::File(_)) => unreachable!("Tree proof must return a buffer"),
            None => missing_tree = true,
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
        // A resident lease saves a second buffer or spool, never a proof.
        let mut stage = stage.as_deref_mut();
        let intent = if let Some(stage) = stage.as_deref_mut() {
            if let Some(file) = stage.take_spool(edge) {
                Retain::File(file)
            } else if stage.needs(edge) {
                Retain::Buffer
            } else {
                Retain::VerifyOnly
            }
        } else {
            Retain::VerifyOnly
        };
        let buffered = matches!(intent, Retain::Buffer);
        match read(edge, intent).await? {
            Some(Proof::Buffered(bytes)) if buffered => {
                stage.expect("capture has a stage").accept(edge, bytes);
            }
            Some(Proof::File(Some(file))) => {
                stage.expect("capture has a stage").accept_file(edge, file);
            }
            Some(_) => {}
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

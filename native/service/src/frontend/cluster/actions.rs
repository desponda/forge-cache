use super::{
    Authority, Cluster,
    live::{ReplacementWrite, Router},
};
use crate::{
    Backend,
    actions::{action_key, dependencies, validate_result},
    api::{
        ActionResult, GetActionResultRequest, UpdateActionResultRequest,
        action_cache_server::ActionCache,
    },
    scope, storage_error,
};
use prost::Message;
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};
use tonic::{Code, Request, Response, Status};

fn publication_error(error: Status) -> Status {
    if error.code() == Code::NotFound {
        Status::failed_precondition("missing or unsupported action output")
    } else {
        error
    }
}

impl Cluster {
    async fn verify_outputs(
        &self,
        result: &ActionResult,
        publish: bool,
    ) -> Result<(i64, Option<Arc<ReplacementWrite>>), Status> {
        // Keep one verified output at a time. Shared action validation caps
        // total distinct logical bytes and checks stdout and stderr too.
        let mut pending = Vec::new();
        let outputs = dependencies(result)?;
        if let Some(catalog) = self.catalog() {
            catalog
                .require(&outputs.iter().copied().collect::<Vec<_>>())
                .await?;
        }
        let (view, revision) = self.routed()?;
        let route = view.as_ref();
        let group = route
            .replacement_group()
            .filter(|&group| publish && outputs.iter().any(|(key, _)| route.shard(key) == group));
        let replacement = group.map(|_| route.admit_replacement_write()).transpose()?;
        let verify = async {
            for (key, size) in outputs {
                if let Some(replacement) = &replacement
                    && group == Some(route.shard(&key))
                {
                    replacement.verify_output(key, size).await?;
                    pending.push((key, size));
                    continue;
                }
                if route.verify_dependency(key, size, publish).await? {
                    pending.push((key, size));
                }
                if publish && let Some(target) = route.destination() {
                    let until = Instant::now() + super::stream::PEER_TIMEOUT;
                    route
                        .stage_write(until, super::live::stage_output(route, target, key, size))
                        .await?;
                }
            }
            route.record_mutation(pending, replacement.clone()).await
        };
        if replacement.is_some() {
            timeout_at(Instant::now() + crate::frontend::OWNER_TIMEOUT, verify)
                .await
                .map_err(|_| {
                    Status::deadline_exceeded("replacement action verification timed out")
                })??;
        } else {
            verify.await?;
        }
        Ok((revision, replacement))
    }
}

#[tonic::async_trait]
impl ActionCache for Cluster {
    async fn get_action_result(
        &self,
        request: Request<GetActionResultRequest>,
    ) -> Result<Response<ActionResult>, Status> {
        if let Authority::Remote(peer) = &self.actions {
            return peer.get_action_result(request).await;
        }
        let r = request.into_inner();
        scope(&r.instance_name, r.digest_function, 0)?;
        let (key, size) = action_key(r.action_digest.as_ref())?;
        let bytes = if let Some(catalog) = self.catalog() {
            catalog.action(key, size).await?
        } else {
            self.local_actions()?
                .run(move |store| {
                    store
                        .read()
                        .map_err(|_| Status::internal("action store unavailable"))?
                        .get_action(key, size)
                        .map_err(storage_error)?
                        .ok_or_else(|| Status::not_found("missing action"))
                })
                .await?
                .into_inner()
        };
        crate::codec::preflight::<ActionResult>(&bytes)?;
        let result = ActionResult::decode(bytes.as_slice())
            .map_err(|_| Status::data_loss("invalid action"))?;
        validate_result(&result).map_err(|_| Status::data_loss("unsupported stored action"))?;
        self.verify_outputs(&result, false).await?;
        Ok(Response::new(result))
    }

    async fn update_action_result(
        &self,
        request: Request<UpdateActionResultRequest>,
    ) -> Result<Response<ActionResult>, Status> {
        if let Authority::Remote(peer) = &self.actions {
            return peer.update_action_result(request).await;
        }
        let r = request.into_inner();
        scope(&r.instance_name, r.digest_function, 0)?;
        let (key, size) = action_key(r.action_digest.as_ref())?;
        let result = r
            .action_result
            .ok_or_else(|| Status::invalid_argument("missing action result"))?;
        validate_result(&result)?;
        if let Some(catalog) = self.catalog() {
            let encoded = result.encode_to_vec();
            // A confirmed placement mismatch invalidates the owner proofs.
            // Re-check the outputs. A lost transaction reply is never retried.
            for _ in 0..3 {
                let (revision, _) = self
                    .verify_outputs(&result, true)
                    .await
                    .map_err(publication_error)?;
                if catalog
                    .put_action_at(key, size, &encoded, Some(revision))
                    .await?
                {
                    return Ok(Response::new(result));
                }
            }
            return Err(Status::aborted(
                "placement changed repeatedly during action publication",
            ));
        }
        let (_, replacement) = self
            .verify_outputs(&result, true)
            .await
            .map_err(publication_error)?;
        let snapshot = Router::mutation_snapshot();
        self.local_actions()?
            .run(move |store| {
                let _snapshot = snapshot;
                let bytes = result.encode_to_vec();
                let mut store = store
                    .write()
                    .map_err(|_| Status::internal("action store unavailable"))?;
                if let Some(replacement) = &replacement {
                    let Backend::Standard(db) = &*store else {
                        return Err(Status::failed_precondition(
                            "replacement requires standard storage",
                        ));
                    };
                    replacement.check_commit(db)?;
                }
                store.put_action(key, size, &bytes).map_err(storage_error)?;
                Ok(result)
            })
            .await
    }
}

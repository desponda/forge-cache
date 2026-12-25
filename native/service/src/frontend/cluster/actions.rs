use super::{Authority, Cluster};
use crate::{
    actions::{Closure, Stored, action_key, validate_publication},
    api::{
        ActionResult, GetActionResultRequest, UpdateActionResultRequest,
        action_cache_server::ActionCache,
    },
    scope, storage_error,
};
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
    ) -> Result<(i64, Closure), Status> {
        let call = self.check_outputs(result, publish);
        if result.output_directories.is_empty() {
            return call.await;
        }
        // Many tiny leaves must not multiply the owner deadline by the
        // entire graph. No action has been published at this point.
        tokio::time::timeout(std::time::Duration::from_secs(30), call)
            .await
            .map_err(|_| Status::deadline_exceeded("directory output verification timed out"))?
    }

    async fn check_outputs(
        &self,
        result: &ActionResult,
        publish: bool,
    ) -> Result<(i64, Closure), Status> {
        let mut pending = Vec::new();
        let mut outputs = Closure::new(result)?;
        let descriptors = outputs.descriptors();
        // Reading an unpublished descriptor must never reveal its leaves.
        // For file-only actions preserve the single receipt query.
        if let Some(catalog) = self.catalog() {
            if descriptors.is_empty() {
                catalog
                    .require(&outputs.payloads().collect::<Vec<_>>())
                    .await?;
            } else {
                catalog.require(&descriptors).await?;
            }
        }
        let (view, revision) = self.routed()?;
        let route = view.as_ref();
        // Large two-copy CAS acknowledgements do not relax ActionCache
        // publication. Require actual reads from all pins, even when the
        // CAS route would skip a cooling owner. Lookups retain their
        // existing behavior and dependency checks still stream the bytes.
        let strict;
        let verifier = if publish
            && route.tolerate_one
            && route.spool.is_some()
            && matches!(&route.actions, Authority::Local(_))
        {
            strict = Self {
                tolerate_one: false,
                ..route.clone()
            };
            &strict
        } else {
            route
        };
        for &(key, size) in &descriptors {
            let (bytes, degraded) = verifier.verified_tree(key, size, publish).await?;
            outputs.expand((key, size), &bytes)?;
            if degraded {
                pending.push((key, size));
            }
        }
        if !descriptors.is_empty()
            && let Some(catalog) = self.catalog()
        {
            catalog
                .require(&outputs.payloads().collect::<Vec<_>>())
                .await?;
            if self.routed()?.1 != revision {
                return Err(Status::aborted(
                    "placement changed while resolving directory outputs",
                ));
            }
        }
        // Keep one verified output at a time. The initial Tree fetch
        // already covered the descriptor replicas under this placement.
        for (key, size) in descriptors.into_iter().chain(outputs.payloads()) {
            if !outputs.is_descriptor((key, size))
                && verifier.verify_dependency(key, size, publish).await?
            {
                pending.push((key, size));
            }
            if publish && let Some(target) = route.destination() {
                let until = tokio::time::Instant::now() + super::stream::PEER_TIMEOUT;
                route
                    .stage_write(until, super::live::stage_output(route, target, key, size))
                    .await?;
            }
        }
        route.record(pending).await?;
        Ok((revision, outputs))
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
        let stored = Stored::decode(&bytes)?;
        let (_, verified) = self.verify_outputs(&stored.result, false).await?;
        verified.check(stored.edges.as_deref())?;
        Ok(Response::new(stored.result))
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
        validate_publication(&result)?;
        if let Some(catalog) = self.catalog() {
            // A confirmed placement mismatch invalidates the owner proofs.
            // Re-check the outputs. A lost transaction reply is never retried.
            for _ in 0..3 {
                let (revision, outputs) = self
                    .verify_outputs(&result, true)
                    .await
                    .map_err(publication_error)?;
                let encoded = outputs.encode(&result)?;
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
        let (_, outputs) = self
            .verify_outputs(&result, true)
            .await
            .map_err(publication_error)?;
        self.local_actions()?
            .run(move |store| {
                let bytes = outputs.encode(&result)?;
                store
                    .write()
                    .map_err(|_| Status::internal("action store unavailable"))?
                    .put_action(key, size, &bytes)
                    .map_err(storage_error)?;
                Ok(result)
            })
            .await
    }
}

#[cfg(test)]
mod large_two_ack_tests;

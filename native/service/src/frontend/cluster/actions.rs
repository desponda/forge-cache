use super::{
    Authority, Cluster,
    catalog::ActionLookup,
    live::{ReplacementWrite, Router},
    stream::DependencyCheck,
};
use crate::{
    Backend,
    actions::{Closure, OutputProfile, Stored, action_key, validate_publication},
    api::{
        ActionResult, GetActionResultRequest, UpdateActionResultRequest,
        action_cache_server::ActionCache,
    },
    scope, storage_error,
};
use std::{sync::Arc, time::Duration};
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
    pub(in crate::frontend::cluster) fn action_output_profile(&self) -> OutputProfile {
        match &self.actions {
            Authority::Quorum(catalog, _) => catalog.action_profile(),
            Authority::Local(_) if self.spool.is_some() => OutputProfile::Large,
            _ => OutputProfile::Standard,
        }
    }

    async fn verify_outputs(
        &self,
        result: &ActionResult,
        publish: bool,
    ) -> Result<(i64, Closure, Option<Arc<ReplacementWrite>>), Status> {
        self.verify_outputs_at(result, publish, None).await
    }

    async fn verify_outputs_at(
        &self,
        result: &ActionResult,
        publish: bool,
        lookup: Option<&ActionLookup>,
    ) -> Result<(i64, Closure, Option<Arc<ReplacementWrite>>), Status> {
        let profile = self.action_output_profile();
        if let Some(catalog) = self.catalog()
            && (catalog.large() != self.spool.is_some() || (catalog.large() && self.local_verify))
        {
            return Err(Status::failed_precondition(
                "catalog action verification profile mismatch",
            ));
        }
        let deadline = match profile {
            OutputProfile::Large => Some(Instant::now() + crate::frontend::OWNER_TIMEOUT),
            OutputProfile::Standard if !result.output_directories.is_empty() => {
                Some(Instant::now() + Duration::from_secs(30))
            }
            OutputProfile::Standard => None,
        };
        let call = self.check_outputs(result, publish, profile, deadline, lookup);
        // A full proof includes the streaming and growth state machines.
        // Pass only a pinned reference through the timer, so its construction
        // and polling do not move another copy of the proof on the stack.
        tokio::pin!(call);
        let Some(deadline) = deadline else {
            return call.await;
        };
        // Bound the entire proof, including every owner attempt and any
        // destination work. A file-only large action needs the same guard.
        timeout_at(deadline, call).await.map_err(|_| {
            Status::deadline_exceeded(match profile {
                OutputProfile::Large => "large action output verification timed out",
                OutputProfile::Standard => "directory output verification timed out",
            })
        })?
    }

    async fn publish_catalog_action(
        &self,
        catalog: &super::catalog::Catalog,
        key: [u8; 32],
        size: u64,
        result: &ActionResult,
    ) -> Result<(), Status> {
        // A confirmed placement mismatch invalidates the owner proofs.
        // Re-check the outputs. A lost transaction reply is never retried.
        for _ in 0..3 {
            let (revision, outputs, _) = self
                .verify_outputs(result, true)
                .await
                .map_err(publication_error)?;
            let encoded = outputs.encode(result)?;
            if catalog
                .put_action_at(key, size, &encoded, Some(revision))
                .await?
            {
                return Ok(());
            }
        }
        Err(Status::aborted(
            "placement changed repeatedly during action publication",
        ))
    }

    async fn check_outputs(
        &self,
        result: &ActionResult,
        publish: bool,
        profile: OutputProfile,
        deadline: Option<Instant>,
        lookup: Option<&ActionLookup>,
    ) -> Result<(i64, Closure, Option<Arc<ReplacementWrite>>), Status> {
        let action_epoch = lookup.map(|r| r.epoch);
        let mut pending = Vec::new();
        let mut outputs = Closure::with_profile(result, profile)?;
        let descriptors = outputs.descriptors();
        // Reading an unpublished descriptor must never reveal its leaves.
        // For file-only actions preserve the single receipt query.
        let receipts = if let Some(catalog) = self.catalog() {
            if descriptors.is_empty() {
                let files = outputs.payloads().collect::<Vec<_>>();
                if let Some(read) = lookup {
                    catalog.file_receipts(read, &files).await?
                } else {
                    catalog.require_outputs(&files, publish).await?
                }
            } else {
                catalog.require_outputs(&descriptors, publish).await?
            }
        } else {
            Default::default()
        };
        let (view, revision, rebuilding) = self.routed_state()?;
        let route = view.as_ref();
        if route.receipt_serial() != receipts.serial
            || (!publish && receipts.protected && action_epoch.is_some_and(|old| old != revision))
        {
            return Err(Status::aborted(
                "receipt lifecycle changed during action admission",
            ));
        }
        if !publish
            && profile == OutputProfile::Standard
            && descriptors.is_empty()
            && action_epoch == Some(revision)
            && (receipts.serial == 0 || receipts.protected)
            && !route.local_verify
            && route.destination().is_none()
            && !rebuilding
            && let Some(catalog) = self.catalog()
            && route
                .verify_small_action_payloads(outputs.payloads())
                .await?
        {
            // Withdrawal requires a new CONFIG revision. Fence it and any
            // placement change after the last batch and fallback owner proof.
            catalog.confirm_action_epoch(revision).await?;
            return Ok((revision, outputs, None));
        }
        // The only exception to strict large publication is an explicit
        // file-only policy on a stable layout. Every dependency still
        // needs an authenticated receipt and fresh calls to all three pins.
        if publish
            && profile == OutputProfile::Large
            && descriptors.is_empty()
            && route.tolerate_one
            && !rebuilding
            && route.destination().is_none()
            && let Some(catalog) = route.catalog()
            && catalog.degraded_actions()
        {
            let mut omitted = None;
            for (key, size) in outputs.payloads() {
                if route
                    .verify_publication_file(key, size, &mut omitted)
                    .await?
                {
                    pending.push((key, size));
                }
            }
            if !pending.is_empty() {
                catalog
                    .renew_action_repairs(
                        &route.admitted_pins()?,
                        route.receipt_serial(),
                        revision,
                        &pending,
                    )
                    .await?;
            }
            // The action transaction compares the same CONFIG, including
            // for a duplicate result. No lost renewal reply is retried.
            return Ok((revision, outputs, None));
        }
        // Growth, recovery and directory closures retain strict proof.
        // Only a fresh lookup may use the owner's compact confirmation.
        let strict;
        let verifier = if publish && route.tolerate_one && profile == OutputProfile::Large {
            strict = Self {
                tolerate_one: false,
                ..route.clone()
            };
            &strict
        } else {
            route
        };
        let replacement_group = route.replacement_group().filter(|_| publish);
        let replaces = |key| replacement_group.is_some_and(|group| route.shard(&key) == group);
        for &(key, size) in &descriptors {
            // For a replaced group, get the exact descriptor from the live
            // source. The complete successor proof runs under the mutation
            // guard below, before any dependency can be recorded.
            let (bytes, degraded) = verifier
                .verified_tree(key, size, publish && !replaces(key))
                .await?;
            outputs.expand((key, size), &bytes)?;
            if degraded {
                pending.push((key, size));
            }
        }
        if !descriptors.is_empty()
            && let Some(catalog) = self.catalog()
        {
            let children = catalog
                .require_outputs(&outputs.payloads().collect::<Vec<_>>(), publish)
                .await?;
            if children != receipts || self.routed()?.1 != revision {
                return Err(Status::aborted(
                    "placement changed while resolving directory outputs",
                ));
            }
        }
        // Discover affected dependencies after expansion. A Tree may be
        // outside the replaced group even when a nested leaf is inside it.
        let edges = || descriptors.iter().copied().chain(outputs.payloads());
        let replacement = if replacement_group.is_some() && edges().any(|(key, _)| replaces(key)) {
            Some(route.admit_replacement_write()?)
        } else {
            None
        };
        let check = if publish {
            DependencyCheck::Publish
        } else {
            DependencyCheck::ActionHit
        };
        let verify = async {
            for (key, size) in edges() {
                if let Some(replacement) = &replacement
                    && replaces(key)
                {
                    replacement.verify_output(key, size).await?;
                    pending.push((key, size));
                    continue;
                }
                // The initial Tree fetch already checked unaffected
                // descriptors. Payloads still need their own owner proof.
                if !outputs.is_descriptor((key, size))
                    && verifier.verify_dependency(key, size, check).await?
                {
                    pending.push((key, size));
                }
                if publish && let Some(target) = route.destination() {
                    let until = if profile == OutputProfile::Large {
                        deadline.expect("large action proof deadline")
                    } else {
                        Instant::now() + super::stream::PEER_TIMEOUT
                    };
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
        if !publish
            && let Some(catalog) = self.catalog()
            && catalog.fence_action_hits()
        {
            // The owner proof may be significantly later than the receipt
            // reads. Recheck the authenticated CONFIG before returning it.
            catalog.confirm_action_epoch(revision).await?;
        }
        Ok((revision, outputs, replacement))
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
        let (bytes, lookup) = if let Some(catalog) = self.catalog() {
            let (bytes, read) = catalog.read_action(key, size).await?;
            (bytes, Some(read))
        } else {
            let bytes = self
                .local_actions()?
                .run(move |store| {
                    store
                        .read()
                        .map_err(|_| Status::internal("action store unavailable"))?
                        .get_action(key, size)
                        .map_err(storage_error)?
                        .ok_or_else(|| Status::not_found("missing action"))
                })
                .await?
                .into_inner();
            (bytes, None)
        };
        let stored = Stored::decode(&bytes)?;
        let (revision, verified, _) = self
            .verify_outputs_at(&stored.result, false, lookup.as_ref())
            .await?;
        if self
            .catalog()
            .is_some_and(|catalog| catalog.fence_action_hits())
            && lookup.as_ref().is_some_and(|read| read.epoch != revision)
        {
            return Err(Status::aborted("placement changed during action lookup"));
        }
        verified.check(stored.edges.as_deref())?;
        if stored.result.output_directories.is_empty()
            && let (Some(catalog), Some(read)) = (self.catalog(), lookup.as_ref())
        {
            catalog.remember_files(read, verified.payloads());
        }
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
            self.publish_catalog_action(catalog, key, size, &result)
                .await?;
            return Ok(Response::new(result));
        }
        let (_, outputs, replacement) = self
            .verify_outputs(&result, true)
            .await
            .map_err(publication_error)?;
        let snapshot = Router::mutation_snapshot();
        self.local_actions()?
            .run(move |store| {
                let _snapshot = snapshot;
                let bytes = outputs.encode(&result)?;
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

#[cfg(test)]
mod large_lookup_tests;
#[cfg(test)]
pub(super) mod large_two_ack_tests;

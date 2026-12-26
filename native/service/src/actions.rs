mod closure;
use crate::{Cache, ITEMS, api, parse, scope, storage_error};
use api::{
    ActionResult, GetActionResultRequest, UpdateActionResultRequest,
    action_cache_server::ActionCache,
};
pub(crate) use closure::{Closure, Stored};
use forge_service::store::{ACTION_LIMIT, OBJECT_LIMIT, Store};
use prost::Message;
use std::collections::HashSet;
use tonic::{Request, Response, Status};

pub(crate) fn action_key(digest: Option<&api::Digest>) -> Result<([u8; 32], u64), Status> {
    parse(digest.ok_or_else(|| Status::invalid_argument("missing action digest"))?)
}

fn missing() -> Status {
    Status::not_found("missing or incomplete action result")
}

// Bound the work of checking a hot action even when output references repeat.
fn direct_dependencies(result: &ActionResult) -> Result<HashSet<([u8; 32], u64)>, Status> {
    if result.output_files.len() > ITEMS {
        return Err(missing());
    }
    let mut seen = HashSet::new();
    let mut remaining = 64u64 << 20;
    let mut verify = |d: &api::Digest| {
        let (key, size) = parse(d).map_err(|_| missing())?;
        if seen.insert((key, size)) {
            remaining = remaining.checked_sub(size).ok_or_else(missing)?;
        }
        Ok::<_, Status>(())
    };
    for file in &result.output_files {
        verify(file.digest.as_ref().ok_or_else(missing)?)?;
    }
    for d in result.stdout_digest.iter().chain(&result.stderr_digest) {
        verify(d)?;
    }
    Ok(seen)
}

fn verify_outputs(store: &Store, result: &ActionResult) -> Result<Closure, Status> {
    let mut plan = Closure::new(result)?;
    for (key, size) in plan.descriptors() {
        let bytes = store
            .get(key, size)
            .map_err(storage_error)?
            .ok_or_else(missing)?;
        plan.expand((key, size), &bytes)?;
    }
    for (key, size) in plan.payloads() {
        let present = if size > store.object_limit() as u64 {
            false
        } else if size > OBJECT_LIMIT as u64 {
            // Authenticate the whole output without retaining it for an action lookup.
            store.verify(key, size).map_err(storage_error)?
        } else {
            store.get(key, size).map_err(storage_error)?.is_some()
        };
        if !present {
            return Err(missing());
        }
    }
    Ok(plan)
}

pub(crate) fn stored_dependencies(bytes: &[u8]) -> std::io::Result<Vec<([u8; 32], u64)>> {
    Stored::decode(bytes)
        .and_then(Stored::into_dependencies)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid stored action"))
}

#[tonic::async_trait]
impl ActionCache for Cache {
    async fn get_action_result(
        &self,
        req: Request<GetActionResultRequest>,
    ) -> Result<Response<ActionResult>, Status> {
        let r = req.into_inner();
        scope(&r.instance_name, r.digest_function, 0)?;
        let (key, size) = action_key(r.action_digest.as_ref())?;
        self.run(move |store| {
            let store = store
                .read()
                .map_err(|_| Status::internal("store unavailable"))?;
            let bytes = store
                .get_action(key, size)
                .map_err(storage_error)?
                .ok_or_else(missing)?;
            let stored = Stored::decode(&bytes)?;
            verify_outputs(&store, &stored.result)?.check(stored.edges.as_deref())?;
            Ok(stored.result)
        })
        .await
    }

    async fn update_action_result(
        &self,
        req: Request<UpdateActionResultRequest>,
    ) -> Result<Response<ActionResult>, Status> {
        if self.cas_only {
            return Err(Status::failed_precondition(
                "dedicated CAS owner does not publish actions",
            ));
        }
        let r = req.into_inner();
        scope(&r.instance_name, r.digest_function, 0)?;
        let (key, size) = action_key(r.action_digest.as_ref())?;
        let result = r
            .action_result
            .ok_or_else(|| Status::invalid_argument("missing action result"))?;
        validate_publication(&result)?;
        self.run(move |store| {
            let mut db = store
                .write()
                .map_err(|_| Status::internal("store unavailable"))?;
            let closure = verify_outputs(&db, &result).map_err(|error| {
                if error.code() == tonic::Code::NotFound {
                    Status::failed_precondition("missing or unsupported action output")
                } else {
                    error
                }
            })?;
            let bytes = closure.encode(&result)?;
            db.put_action(key, size, &bytes).map_err(storage_error)?;
            Ok(result)
        })
        .await
    }
}

// Deployment policy applies to new publications only. All current binaries
// must still read and maintain previously acknowledged directory actions.
static DIRECTORY_OUTPUTS: std::sync::OnceLock<bool> = std::sync::OnceLock::new();

pub(crate) fn directory_outputs_enabled() -> bool {
    DIRECTORY_OUTPUTS.get() == Some(&true)
}

pub(crate) fn configure_directory_outputs(enabled: bool) {
    DIRECTORY_OUTPUTS
        .set(enabled)
        .expect("one startup configuration");
}

pub(crate) fn validate_publication(result: &ActionResult) -> Result<(), Status> {
    if !result.output_directories.is_empty() && !directory_outputs_enabled() {
        return Err(Status::unimplemented(
            "directory output publication is disabled",
        ));
    }
    validate_result(result)
}

fn validate_result(result: &ActionResult) -> Result<(), Status> {
    crate::tree_paths::validate(result)?;
    if result.encoded_len() > ACTION_LIMIT || result.output_files.len() > ITEMS {
        return Err(Status::resource_exhausted("action result exceeds limits"));
    }
    if !result.stdout_raw.is_empty()
        || !result.stderr_raw.is_empty()
        || result.output_files.iter().any(|f| !f.contents.is_empty())
    {
        return Err(Status::invalid_argument("upload output bytes to CAS"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;
    use sha2::{Digest, Sha256};
    use std::{fs::OpenOptions, os::unix::fs::FileExt};
    use tonic::Code;

    #[tokio::test]
    async fn verifies_large_action_output_without_inlining_and_rechecks_corruption() {
        const SIZE: u64 = OBJECT_LIMIT as u64 + 1;
        let dir = Dir::new();
        let mut store = Store::open_large(&dir.0, SIZE, 8, 8192, false).unwrap();
        let body = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(dir.0.join("fixture"))
            .unwrap();
        body.set_len(SIZE).unwrap();
        let mut hash = Sha256::new();
        for _ in 0..OBJECT_LIMIT / 4096 {
            hash.update([0; 4096]);
        }
        hash.update([0]);
        let hash = hash.finalize();
        let digest = api::Digest {
            hash: format!("{hash:x}"),
            size_bytes: SIZE as i64,
        };
        let result = ActionResult {
            output_files: vec![api::OutputFile {
                path: "artifact".into(),
                digest: Some(digest.clone()),
                ..Default::default()
            }],
            stdout_digest: Some(digest),
            ..Default::default()
        };
        assert_eq!(
            verify_outputs(&store, &result).unwrap_err().code(),
            Code::NotFound
        );
        store.put_large(hash.into(), SIZE, body).unwrap();
        let mut wrong_size = result.clone();
        wrong_size.stdout_digest = None;
        wrong_size.output_files[0]
            .digest
            .as_mut()
            .unwrap()
            .size_bytes += 1;
        assert_eq!(
            verify_outputs(&store, &wrong_size).unwrap_err().code(),
            Code::NotFound
        );

        let cache = Cache::new(store);
        let action = api::Digest {
            hash: "01".repeat(32),
            size_bytes: 9,
        };
        let updated = cache
            .update_action_result(Request::new(UpdateActionResultRequest {
                action_digest: Some(action.clone()),
                action_result: Some(result.clone()),
                ..Default::default()
            }))
            .await
            .unwrap();
        assert_eq!(updated.into_inner(), result);
        let get = || {
            Request::new(GetActionResultRequest {
                action_digest: Some(action.clone()),
                inline_stdout: true,
                inline_output_files: vec!["artifact".into()],
                ..Default::default()
            })
        };
        assert_eq!(
            cache.get_action_result(get()).await.unwrap().into_inner(),
            result
        );

        OpenOptions::new()
            .write(true)
            .open(dir.0.join("payload.v1.seg"))
            .unwrap()
            .write_all_at(b"!", 0)
            .unwrap();
        assert_eq!(
            cache.get_action_result(get()).await.unwrap_err().code(),
            Code::DataLoss
        );
    }
}

use crate::{Cache, ITEMS, api, parse, scope, storage_error};
use api::{
    ActionResult, GetActionResultRequest, UpdateActionResultRequest,
    action_cache_server::ActionCache,
};
use forge_service::store::{ACTION_LIMIT, Store};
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
pub(crate) fn dependencies(result: &ActionResult) -> Result<HashSet<([u8; 32], u64)>, Status> {
    if !result.output_directories.is_empty() || result.output_files.len() > ITEMS {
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

fn verify_outputs(store: &Store, result: &ActionResult) -> Result<(), Status> {
    for (key, size) in dependencies(result)? {
        store
            .get(key, size)
            .map_err(storage_error)?
            .ok_or_else(missing)?;
    }
    Ok(())
}

pub(crate) fn stored_dependencies(bytes: &[u8]) -> std::io::Result<Vec<([u8; 32], u64)>> {
    let invalid = || std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid stored action");
    crate::codec::preflight::<ActionResult>(bytes).map_err(|_| invalid())?;
    let result = ActionResult::decode(bytes).map_err(|_| invalid())?;
    if !result.stdout_raw.is_empty()
        || !result.stderr_raw.is_empty()
        || result.output_files.iter().any(|f| !f.contents.is_empty())
    {
        return Err(invalid());
    }
    Ok(dependencies(&result)
        .map_err(|_| invalid())?
        .into_iter()
        .collect())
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
            crate::codec::preflight::<ActionResult>(&bytes)?;
            let result = ActionResult::decode(bytes.as_slice())
                .map_err(|_| Status::data_loss("invalid action result"))?;
            verify_outputs(&store, &result)?;
            Ok(result)
        })
        .await
    }

    async fn update_action_result(
        &self,
        req: Request<UpdateActionResultRequest>,
    ) -> Result<Response<ActionResult>, Status> {
        let r = req.into_inner();
        scope(&r.instance_name, r.digest_function, 0)?;
        let (key, size) = action_key(r.action_digest.as_ref())?;
        let result = r
            .action_result
            .ok_or_else(|| Status::invalid_argument("missing action result"))?;
        validate_result(&result)?;
        self.run(move |store| {
            let bytes = result.encode_to_vec();
            let mut db = store
                .write()
                .map_err(|_| Status::internal("store unavailable"))?;
            verify_outputs(&db, &result).map_err(|error| {
                if error.code() == tonic::Code::NotFound {
                    Status::failed_precondition("missing or unsupported action output")
                } else {
                    error
                }
            })?;
            db.put_action(key, size, &bytes).map_err(storage_error)?;
            Ok(result)
        })
        .await
    }
}

pub(crate) fn validate_result(result: &ActionResult) -> Result<(), Status> {
    if !result.output_directories.is_empty() {
        return Err(Status::unimplemented(
            "directory output verification unavailable",
        ));
    }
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

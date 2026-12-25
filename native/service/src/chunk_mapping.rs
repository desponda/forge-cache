//! A mapping is visible only after every distinct chunk is readable as a
//! regular CAS object. Slow readers retain a bounded digest list, never a
//! writer lock, a database transaction or the parent payload.
use crate::{Backend, Cache, RPC_TIMEOUT, api, bytestream, parse, scope, storage_error};
use api::{GetChunkMappingRequest, GetChunkMappingResponse};
use sha2::{Sha256, digest::Output};
use tokio::sync::oneshot;
use tonic::{Response, Status, codegen::BoxStream};

pub(crate) mod codec;
mod register;
pub(super) use register::serve as register;

const PAGE: usize = 128;

fn parent(
    instance: &str,
    function: i32,
    digest: Option<&api::Digest>,
) -> Result<([u8; 32], u64), Status> {
    scope(instance, function, 1)?;
    if function != api::digest_function::Value::Sha256 as i32 {
        return Err(Status::invalid_argument(
            "chunk mapping requires explicit SHA-256",
        ));
    }
    parse(digest.ok_or_else(|| Status::invalid_argument("missing blob digest"))?)
}

pub(super) async fn serve(
    cache: &Cache,
    request: GetChunkMappingRequest,
) -> Result<Response<BoxStream<GetChunkMappingResponse>>, Status> {
    if !cache.chunk_mapping {
        return Err(Status::unimplemented("chunk mapping disabled"));
    }
    let (key, size) = parent(
        &request.instance_name,
        request.digest_function,
        request.blob_digest.as_ref(),
    )?;
    let permit = bytestream::transfer(&cache.transfers, &cache.transfer_waiters).await?;
    let (cancelled, _guard) = oneshot::channel::<()>();
    let (mapping, permit) = cache
        .run(move |backend| {
            let mut db = backend
                .write()
                .map_err(|_| Status::internal("store unavailable"))?;
            if cancelled.is_closed() {
                return Err(Status::cancelled("mapping request cancelled"));
            }
            let Backend::Standard(owner) = &mut *db else {
                return Err(Status::failed_precondition(
                    "mapping requires a standard owner",
                ));
            };
            let mapping = owner
                .chunk_mapping(key, size)
                .map_err(storage_error)?
                .ok_or_else(|| Status::not_found("missing blob"))?;
            Ok((mapping, permit))
        })
        .await?
        .into_inner();

    // The requested algorithm is a preference. Forge CDC has no REAPI
    // algorithm identifier, so use UNKNOWN even for a named preference.
    // Send one explicit response for the implicit empty blob as well.
    let mut chunks = mapping.into_iter();
    let mut first = true;
    let pages = tokio_stream::iter(std::iter::from_fn(move || {
        if !first && chunks.len() == 0 {
            return None;
        }
        first = false;
        let chunk_digests = chunks
            .by_ref()
            .take(PAGE)
            .map(|(key, len)| api::Digest {
                hash: format!("{:x}", Output::<Sha256>::from(key)),
                size_bytes: len as i64,
            })
            .collect();
        Some(Ok(GetChunkMappingResponse {
            chunk_digests,
            chunking_function: api::chunking_function::Value::Unknown as i32,
        }))
    }));
    let deadline = tokio::time::Instant::now() + RPC_TIMEOUT;
    Ok(Response::new(bytestream::timed(
        Box::pin(pages),
        permit,
        deadline,
    )))
}

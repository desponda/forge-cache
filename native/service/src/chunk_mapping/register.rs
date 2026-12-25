use crate::{Backend, Cache, RPC_TIMEOUT, api, bytestream, parse, storage_error};
use api::{Digest, RegisterChunkMappingRequest, RegisterChunkMappingResponse};
use forge_service::store::OBJECT_LIMIT;
use std::io::ErrorKind;
use tokio::{sync::oneshot, time::Instant};
use tokio_stream::{Stream, StreamExt as _};
use tonic::{Response, Status, Streaming};

pub(super) const FRAME_ITEMS: usize = 128;
const FRAMES: usize = 128;
const OCCURRENCES: usize = 4096;

struct Registration {
    digest: Digest,
    key: [u8; 32],
    size: u64,
    chunks: Vec<([u8; 32], u64)>,
}

pub(crate) async fn serve(
    cache: &Cache,
    stream: Streaming<RegisterChunkMappingRequest>,
) -> Result<Response<RegisterChunkMappingResponse>, Status> {
    if !cache.chunk_mapping {
        return Err(Status::unimplemented("chunk mapping disabled"));
    }
    let deadline = Instant::now() + RPC_TIMEOUT;
    tokio::time::timeout_at(deadline, async {
        let transfer = bytestream::transfer(&cache.transfers, &cache.transfer_waiters).await?;
        let Registration {
            digest,
            key,
            size,
            chunks,
        } = receive(stream).await?;
        let (cancelled, alive) = oneshot::channel::<()>();
        let result = cache
            .run(move |backend| {
                // A cancelled RPC must retain its transfer and worker slots
                // until any blocking verification or publication finishes.
                let _transfer = transfer;
                let mut db = backend
                    .write()
                    .map_err(|_| Status::internal("store unavailable"))?;
                if cancelled.is_closed() {
                    return Err(Status::cancelled("mapping registration cancelled"));
                }
                if Instant::now() >= deadline {
                    return Err(expired());
                }
                let Backend::Standard(owner) = &mut *db else {
                    return Err(Status::failed_precondition(
                        "mapping requires a standard owner",
                    ));
                };
                owner
                    .register_chunk_mapping(key, size, &chunks)
                    .map_err(|error| match error.kind() {
                        ErrorKind::NotFound => Status::not_found("missing source chunk"),
                        _ => storage_error(error),
                    })?;
                Ok(RegisterChunkMappingResponse {
                    blob_digest: Some(digest),
                })
            })
            .await;
        drop(alive);
        if Instant::now() >= deadline {
            return Err(expired());
        }
        result
    })
    .await
    .map_err(|_| expired())?
}

fn expired() -> Status {
    Status::deadline_exceeded("mapping registration timed out")
}

async fn receive(
    mut stream: impl Stream<Item = Result<RegisterChunkMappingRequest, Status>> + Unpin,
) -> Result<Registration, Status> {
    let mut first = stream
        .next()
        .await
        .transpose()?
        .ok_or_else(|| Status::invalid_argument("missing mapping header"))?;
    if first.chunking_function != api::chunking_function::Value::Unknown as i32 {
        return Err(Status::invalid_argument(
            "mapping registration supports only UNKNOWN chunking",
        ));
    }
    let digest = first
        .blob_digest
        .take()
        .ok_or_else(|| Status::invalid_argument("missing blob digest"))?;
    let (key, size) = super::parent(&first.instance_name, first.digest_function, Some(&digest))?;
    if size > OBJECT_LIMIT as u64 {
        return Err(Status::invalid_argument("blob exceeds 16 MiB"));
    }

    let mut chunks = Vec::new();
    let mut remaining = size;
    let mut frame = Some(first);
    let mut frame_count = 0;
    while let Some(request) = frame {
        frame_count += 1;
        if frame_count > FRAMES {
            return Err(Status::resource_exhausted("mapping frame limit exceeded"));
        }
        let entries = request.chunk_digests;
        if entries.len() > FRAME_ITEMS || entries.len() > OCCURRENCES - chunks.len() {
            return Err(Status::resource_exhausted("mapping digest limit exceeded"));
        }
        for entry in entries {
            let (key, size) = parse(&entry)?;
            remaining = remaining
                .checked_sub(size)
                .ok_or_else(|| Status::invalid_argument("chunks exceed blob length"))?;
            chunks.push((key, size));
        }
        frame = stream.next().await.transpose()?;
    }
    if remaining != 0 {
        return Err(Status::invalid_argument("chunks do not cover blob length"));
    }
    Ok(Registration {
        digest,
        key,
        size,
        chunks,
    })
}

#[cfg(test)]
mod tests;

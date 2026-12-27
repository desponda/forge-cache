use super::{
    super::{
        ranges::Plan,
        stream::{payload_peer_timeout, replay_fetch, verify_frames, write_peer},
    },
    Disposable, Routes,
};
use crate::{
    bytestream::{FRAME, ReadRange, resource, timed, transfer, upload_checked, validate_read},
    frontend::{
        Frontend, OWNER_TIMEOUT,
        completion::{self, after_evidence},
        stream::Upload,
    },
    wire::google::bytestream::{
        QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
        WriteResponse, byte_stream_server::ByteStream,
    },
};
use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT};
use prost::bytes::Bytes;
#[cfg(test)]
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::{
    sync::OwnedSemaphorePermit,
    time::{Instant, timeout_at},
};
use tonic::{Code, Request, Response, Status, Streaming, codegen::BoxStream};

mod large;
mod large_write;
#[cfg(test)]
mod tests;

impl Routes {
    fn admit_upload(&self, key: &[u8; 32]) -> Result<(), Status> {
        if self.blocked_write == Some(self.index(key)) {
            return Err(Status::unavailable("replacement CAS slot pending adoption"));
        }
        Ok(())
    }
}

#[cfg(test)]
async fn read_verified(peer: &Frontend, plan: &Plan) -> Result<Vec<u8>, Status> {
    let until = Instant::now() + payload_peer_timeout(plan.size as u64);
    read_verified_sources(peer, None, plan, until).await
}

pub(super) async fn read_verified_sources<'a>(
    primary: &Frontend,
    alternatives: impl IntoIterator<Item = &'a Frontend>,
    plan: &Plan,
    request_deadline: Instant,
) -> Result<Vec<u8>, Status> {
    let size = plan.size as u64;
    if !plan.whole_read() || (size > OBJECT_LIMIT as u64 && !plan.retain.is_empty()) {
        return Err(Status::invalid_argument(
            "disposable proofs read the whole object and retain only bounded ranges",
        ));
    }
    // Every opening attempt shares one absolute owner-proof deadline.
    let deadline = request_deadline.min(Instant::now() + payload_peer_timeout(size));
    let mut result = read_verified_until(primary, plan, deadline).await;
    for peer in alternatives {
        if !matches!(&result, Err(error) if error.code() == Code::NotFound) {
            break;
        }
        result = read_verified_until(peer, plan, deadline).await;
    }
    result
}

async fn read_verified_until(
    peer: &Frontend,
    plan: &Plan,
    deadline: Instant,
) -> Result<Vec<u8>, Status> {
    if Instant::now() >= deadline {
        return Err(Status::deadline_exceeded("owner timed out"));
    }
    // The strict opener validates the pin and HTTP/gRPC opening evidence.
    // Only absence at that boundary may select the alternate.
    let mut body =
        replay_fetch::open_disposable(peer, plan.key, plan.size as u64, deadline).await?;
    timeout_at(deadline, async {
        let mut bytes = Vec::with_capacity(plan.retain.len());
        // Once the owner accepted the read, a late miss contradicts that
        // evidence even if the response carried no data frames.
        verify_frames(&mut body, plan, &mut bytes)
            .await
            .map_err(after_evidence)?;
        completion::finish(&mut body)
            .await
            .map_err(after_evidence)?;
        Ok(bytes)
    })
    .await
    .map_err(|_| Status::deadline_exceeded("owner timed out"))?
}

// Protobuf slices can outlive their source stream. Keep the reservation
// with the retained bytes until the final slice is dropped.
struct ReadBuffer {
    bytes: Bytes,
    _permit: Arc<OwnedSemaphorePermit>,
}

impl AsRef<[u8]> for ReadBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

fn response_frames(
    bytes: Bytes,
    permit: OwnedSemaphorePermit,
    deadline: Instant,
) -> BoxStream<ReadResponse> {
    let permit = Arc::new(permit);
    let mut data = Bytes::from_owner(ReadBuffer {
        bytes,
        _permit: permit.clone(),
    });
    let frames = tokio_stream::iter(std::iter::from_fn(move || {
        (!data.is_empty()).then(|| {
            Ok(ReadResponse {
                data: data.split_to(data.len().min(FRAME)),
            })
        })
    }));
    timed(Box::pin(frames), permit, deadline)
}

impl Disposable {
    fn check_stream_size(&self, size: u64) -> Result<(), Status> {
        let (limit, message) = if self.spool.is_some() {
            (LARGE_OBJECT_LIMIT, "blob exceeds 128 MiB")
        } else {
            (OBJECT_LIMIT, "blob exceeds 16 MiB")
        };
        if size > limit as u64 {
            return Err(Status::invalid_argument(message));
        }
        Ok(())
    }

    async fn stream_permit(&self) -> Result<OwnedSemaphorePermit, Status> {
        let pool = self.transport();
        transfer(&pool.transfers, &pool.transfer_waiters).await
    }
}

#[tonic::async_trait]
impl ByteStream for Disposable {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let range = validate_read(request.get_ref())?;
        self.check_stream_size(range.size)?;
        let permit = self.stream_permit().await?;
        // Upstream proof and downstream delivery share one RPC budget.
        let deadline = Instant::now() + OWNER_TIMEOUT;
        let routes = self.routes();
        if let Some(lease) = self
            .spool
            .as_ref()
            .filter(|_| range.size > OBJECT_LIMIT as u64)
        {
            return large::read(
                routes.primary(&range.key),
                routes.alternatives(&range.key).next(),
                range,
                permit,
                lease,
                deadline,
            )
            .await;
        }
        let ReadRange {
            key,
            size,
            start,
            end,
        } = range;
        if let Some(bytes) = self
            .handoff
            .as_ref()
            .and_then(|hold| hold.lookup((key, size)))
        {
            let bytes = bytes.slice(start as usize..end as usize);
            return Ok(Response::new(response_frames(bytes, permit, deadline)));
        }
        let mut plan = Plan::whole(key, size);
        plan.retain = start as usize..end as usize;
        let bytes = read_verified_sources(
            routes.primary(&key),
            routes.alternatives(&key),
            &plan,
            deadline,
        )
        .await?
        .into();
        Ok(Response::new(response_frames(bytes, permit, deadline)))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        let permit = self.stream_permit().await?;
        if let Some(lease) = &self.spool {
            return large_write::write(self, request, permit, lease).await;
        }
        timeout_at(Instant::now() + OWNER_TIMEOUT, async {
            // A paused client must not occupy transfer capacity for a
            // destination we already know cannot accept a write.
            let (key, name, bytes) =
                upload_checked(request.into_inner(), |key| self.routes().admit_upload(key)).await?;
            large_write::verify_buffered(key, &bytes).await?;
            let committed_size = bytes.len() as i64;
            let payload = Arc::new(Upload {
                bytes,
                _transfer: permit,
            });
            let routes = self.routes();
            // A transition may also have begun while receiving the body.
            routes.admit_upload(&key)?;
            write_peer(routes.primary(&key), name, &payload).await?;
            Ok(Response::new(WriteResponse { committed_size }))
        })
        .await
        .map_err(|_| Status::deadline_exceeded("upload timed out"))?
    }

    async fn query_write_status(
        &self,
        request: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        let (key, size) = resource(&request.get_ref().resource_name, true)?;
        self.check_stream_size(size)?;
        let _permit = self.stream_permit().await?;
        // There is no session ledger. Only a fresh pinned proof of the whole
        // immutable object establishes completion, with no retained payload.
        let plan = Plan::verify_only(key, size, false);
        let deadline = Instant::now() + payload_peer_timeout(size);
        let routes = self.routes();
        read_verified_sources(
            routes.primary(&key),
            routes.alternatives(&key),
            &plan,
            deadline,
        )
        .await?;
        Ok(Response::new(QueryWriteStatusResponse {
            committed_size: size as i64,
            complete: true,
        }))
    }
}

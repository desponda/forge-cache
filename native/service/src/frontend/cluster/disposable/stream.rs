use super::{
    super::{
        ranges::Plan,
        stream::{PEER_TIMEOUT, open_replica, verify_frames, write_peer},
    },
    Disposable, Routes,
};
use crate::{
    bytestream::{FRAME, ReadRange, resource, timed, transfer, upload_checked, validate_read},
    frontend::{
        Frontend, OWNER_TIMEOUT,
        completion::{self, after_evidence},
        disconnected, forward_until,
        stream::Upload,
    },
    wire::google::bytestream::{
        QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
        WriteResponse, byte_stream_server::ByteStream,
    },
};
use forge_service::store::OBJECT_LIMIT;
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::{
    sync::OwnedSemaphorePermit,
    time::{Instant, timeout_at},
};
use tonic::{Code, Request, Response, Status, Streaming, codegen::BoxStream};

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

fn check_size(size: u64) -> Result<(), Status> {
    if size > OBJECT_LIMIT as u64 {
        return Err(Status::invalid_argument("blob exceeds 16 MiB"));
    }
    Ok(())
}

#[cfg(test)]
async fn read_verified(peer: &Frontend, plan: &Plan) -> Result<Vec<u8>, Status> {
    read_verified_pair(peer, None, plan, Instant::now() + PEER_TIMEOUT).await
}

pub(super) async fn read_verified_pair(
    primary: &Frontend,
    secondary: Option<&Frontend>,
    plan: &Plan,
    request_deadline: Instant,
) -> Result<Vec<u8>, Status> {
    // A second owner shares the first owner's budget, including queueing,
    // verification and trailers.
    let deadline = request_deadline.min(Instant::now() + PEER_TIMEOUT);
    match (
        read_verified_until(primary, plan, deadline).await,
        secondary,
    ) {
        (Err(error), Some(peer)) if error.code() == Code::NotFound => {
            read_verified_until(peer, plan, deadline).await
        }
        (result, _) => result,
    }
}

async fn read_verified_until(
    peer: &Frontend,
    plan: &Plan,
    deadline: Instant,
) -> Result<Vec<u8>, Status> {
    if peer.replica.is_none() {
        return Err(Status::failed_precondition(
            "disposable read requires a pinned owner",
        ));
    }
    if Instant::now() >= deadline {
        return Err(Status::deadline_exceeded("owner timed out"));
    }
    // Only an opening disconnect may count as absence, for both an
    // action dependency and a direct read.
    // A genuine absent object from the owner also fails before it opens a
    // successful ReadResponse stream.
    let mut body = forward_until(
        async { open_replica(peer, plan).await.map(Response::new) },
        deadline,
    )
    .await
    .map_err(|error| {
        if disconnected(&error) {
            Status::not_found("storage owner absent")
        } else {
            error
        }
    })?
    .into_inner();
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
    bytes: Vec<u8>,
    _permit: Arc<OwnedSemaphorePermit>,
}

impl AsRef<[u8]> for ReadBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

fn response_frames(
    bytes: Vec<u8>,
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
        let ReadRange {
            key,
            size,
            start,
            end,
        } = validate_read(request.get_ref())?;
        check_size(size)?;
        let permit = self.stream_permit().await?;
        // Owner proof fits within this RPC deadline. Serving the verified
        // bytes uses its remainder rather than starting a new timeout.
        let deadline = Instant::now() + OWNER_TIMEOUT;
        let mut plan = Plan::whole(key, size);
        plan.retain = start as usize..end as usize;
        let routes = self.routes();
        let bytes = read_verified_pair(
            routes.primary(&key),
            routes.secondary(&key),
            &plan,
            deadline,
        )
        .await?;
        Ok(Response::new(response_frames(bytes, permit, deadline)))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        let permit = self.stream_permit().await?;
        timeout_at(Instant::now() + OWNER_TIMEOUT, async {
            // A paused client must not occupy transfer capacity for a
            // destination we already know cannot accept a write.
            let (key, name, bytes) =
                upload_checked(request.into_inner(), |key| self.routes().admit_upload(key)).await?;
            let mut hash = Sha256::new();
            for chunk in bytes.chunks(1 << 20) {
                hash.update(chunk);
                tokio::task::yield_now().await;
            }
            if <[u8; 32]>::from(hash.finalize()) != key {
                return Err(Status::invalid_argument("upload digest mismatch"));
            }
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
        check_size(size)?;
        let _permit = self.stream_permit().await?;
        // There is no session ledger. Only a fresh pinned proof of the whole
        // immutable object establishes completion, with no retained payload.
        let plan = Plan::verify_only(key, size, false);
        let deadline = Instant::now() + PEER_TIMEOUT;
        let routes = self.routes();
        read_verified_pair(
            routes.primary(&key),
            routes.secondary(&key),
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

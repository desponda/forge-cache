use super::{
    super::{
        ranges::Plan,
        stream::{open_replica, payload_peer_timeout, replay_fetch, verify_frames, write_peer},
    },
    Disposable,
};
use crate::{
    bytestream::{FRAME, ReadRange, resource, timed, transfer, upload, validate_read},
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
use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT};
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::{
    sync::OwnedSemaphorePermit,
    time::{Instant, timeout_at},
};
use tonic::{Request, Response, Status, Streaming, codegen::BoxStream};

mod large;
mod large_write;
#[cfg(test)]
mod tests;

pub(super) async fn read_verified(peer: &Frontend, plan: &Plan) -> Result<Vec<u8>, Status> {
    let size = plan.size as u64;
    let deadline = Instant::now() + payload_peer_timeout(size);
    // Only an opening disconnect may count as absence, for both an
    // action dependency and a direct read.
    // A genuine absent object from the owner also fails before it opens a
    // successful ReadResponse stream.
    let mut body = if size > OBJECT_LIMIT as u64 {
        if !plan.whole_read() || !plan.retain.is_empty() {
            return Err(Status::invalid_argument(
                "large proof must verify without retaining bytes",
            ));
        }
        replay_fetch::open_disposable(peer, plan.key, size, deadline).await?
    } else {
        forward_until(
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
        .into_inner()
    };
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
        let deadline = Instant::now() + OWNER_TIMEOUT;
        if let Some(lease) = self
            .spool
            .as_ref()
            .filter(|_| range.size > OBJECT_LIMIT as u64)
        {
            return large::read(self.peer(&range.key), range, permit, lease, deadline).await;
        }
        let ReadRange {
            key,
            size,
            start,
            end,
        } = range;
        let mut plan = Plan::whole(key, size);
        plan.retain = start as usize..end as usize;
        let bytes = read_verified(self.peer(&key), &plan).await?;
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
            let (key, name, bytes) = upload(request.into_inner()).await?;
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
            write_peer(self.peer(&key), name, &payload).await?;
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
        read_verified(self.peer(&key), &plan).await?;
        Ok(Response::new(QueryWriteStatusResponse {
            committed_size: size as i64,
            complete: true,
        }))
    }
}

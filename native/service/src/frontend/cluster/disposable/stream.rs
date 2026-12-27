use super::{
    super::{
        ranges::Plan,
        stream::{payload_peer_timeout, replay_fetch, replay_response, verify_frames, write_peer},
    },
    Disposable, Routes,
};
use crate::{
    bytestream::{FRAME, ReadRange, resource, timed, transfer, upload_checked, validate_read},
    frontend::{
        Frontend, OWNER_TIMEOUT,
        completion::{self, after_evidence},
        ram,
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
// A successful owner write can outlive multiple adoptions. At a wide
// cut, only acknowledge bytes still addressable through the local view.
// There is no replay: a refused item may already have committed.
impl Disposable {
    fn wide_view(&self) -> Option<Routes> {
        self.growth
            .as_ref()?
            .routes()
            .filter(|view| view.owners.len() > super::super::placement::MAX_GROUPS)
    }

    fn fence_upload(&self, earlier: &Routes, key: &[u8; 32]) -> Result<(), Status> {
        if let Some(view) = self.wide_view()
            && !view.covers_slot(earlier, key, earlier.index(key))
        {
            return Err(Status::unavailable("upload destination no longer eligible"));
        }
        Ok(())
    }

    pub(super) fn fence_batch(
        &self,
        earlier: &Routes,
        request: &crate::api::BatchUpdateBlobsRequest,
        outcomes: &mut [Code],
    ) {
        let Some(view) = self.wide_view() else { return };
        if view.same_sources(earlier) {
            return;
        }
        for (item, code) in request.requests.iter().zip(outcomes) {
            if *code == Code::Ok {
                let (key, _) = crate::parse(item.digest.as_ref().expect("validated write digest"))
                    .expect("validated batch item");
                if !view.covers_slot(earlier, &key, earlier.index(&key)) {
                    *code = Code::Unavailable;
                }
            }
        }
    }
}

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
    super::proof_until(deadline, async {
        // Only absence at the strict opener may select another owner.
        let mut body =
            replay_fetch::open_disposable(peer, plan.key, plan.size as u64, deadline).await?;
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
}

// Protobuf slices can outlive their source stream. Keep the reservation
// with the retained bytes until the final slice is dropped.
struct ReadBuffer<B> {
    bytes: B,
    _permit: Arc<OwnedSemaphorePermit>,
}

impl<B: AsRef<[u8]>> AsRef<[u8]> for ReadBuffer<B> {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

fn response_frames(
    bytes: impl AsRef<[u8]> + Send + 'static,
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

// Only public reads use RAM. Publication, action validation, presence
// and upload status still need direct confirmation from the pinned owner.
async fn fill_hot(
    cache: &Arc<ram::Cache>,
    routes: &super::Routes,
    range: &ReadRange,
    deadline: Instant,
) -> Result<Option<Bytes>, Status> {
    if !cache.can_fill(range) {
        return Ok(None);
    }

    let bytes = if cache.coalesces() {
        let mut sources =
            std::iter::once(routes.primary(&range.key)).chain(routes.alternatives(&range.key));
        let pins = std::array::from_fn(|_| sources.next().and_then(|peer| peer.replica.clone()));
        assert!(
            sources.next().is_none(),
            "disposable read path exceeds the owner bound"
        );
        let routes = routes.clone();
        let shared = cache.clone();
        cache
            .coalesce_from(range, deadline, pins, move |range| async move {
                fill_resident(&shared, &routes, &range, deadline).await
            })
            .await?
    } else {
        fill_resident(cache, routes, range, deadline).await?
    };
    Ok(Some(bytes))
}

// A shared fill must use the complete pinned path from the initiating read.
async fn fill_resident(
    cache: &ram::Cache,
    routes: &super::Routes,
    range: &ReadRange,
    deadline: Instant,
) -> Result<Bytes, Status> {
    let plan = Plan::whole(range.key, range.size);
    let proof = read_verified_sources(
        routes.primary(&range.key),
        routes.alternatives(&range.key),
        &plan,
        deadline,
    );
    cache.fill_verified(range, deadline, proof).await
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
            if let Some(file) = self
                .handoff
                .as_ref()
                .and_then(|handoff| handoff.spool((range.key, range.size)))
            {
                return Ok(Response::new(replay_response::handoff(
                    file,
                    range.start..range.end,
                    Arc::new(permit),
                    deadline,
                )));
            }
            return large::read(
                routes.primary(&range.key),
                routes.alternatives(&range.key),
                range,
                permit,
                lease,
                deadline,
            )
            .await;
        }
        if let Some(bytes) = self.cached_read((range.key, range.size), |bytes| bytes) {
            let bytes = bytes.slice(range.start as usize..range.end as usize);
            return Ok(Response::new(response_frames(bytes, permit, deadline)));
        }
        if let Some(cache) = &self.ram
            && let Some(bytes) = fill_hot(cache, &routes, &range, deadline).await?
        {
            return Ok(Response::new(response_frames(bytes, permit, deadline)));
        }
        let ReadRange {
            key,
            size,
            start,
            end,
        } = range;
        let mut plan = Plan::whole(key, size);
        plan.retain = start as usize..end as usize;
        let bytes = read_verified_sources(
            routes.primary(&key),
            routes.alternatives(&key),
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
            self.fence_upload(&routes, &key)?;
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
        // Completion can resolve an ambiguous write. As for action
        // proofs, either earlier source could have supplied the bytes.
        if let Some(view) = self.wide_view()
            && !view.covers_sources(&routes, &key)
        {
            return Err(Status::unavailable("upload proof no longer eligible"));
        }
        Ok(Response::new(QueryWriteStatusResponse {
            committed_size: size as i64,
            complete: true,
        }))
    }
}

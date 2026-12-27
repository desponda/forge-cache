//! A large disposable edge acknowledges exactly one pinned owner.
use super::Disposable;
use crate::{
    bytestream::{RouterUpload, router_upload},
    frontend::{
        OWNER_TIMEOUT,
        cluster::stream::{replay_upload, write_peer},
        spool_lease::SpoolLease,
        stream::Upload,
    },
    wire::google::bytestream::{WriteRequest, WriteResponse},
};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::{
    sync::OwnedSemaphorePermit,
    time::{Instant, timeout_at},
};
use tonic::{Request, Response, Status, Streaming};

pub(super) async fn verify_buffered(key: [u8; 32], bytes: &[u8]) -> Result<(), Status> {
    let mut hash = Sha256::new();
    for chunk in bytes.chunks(1 << 20) {
        hash.update(chunk);
        tokio::task::yield_now().await;
    }
    if <[u8; 32]>::from(hash.finalize()) != key {
        return Err(Status::invalid_argument("upload digest mismatch"));
    }
    Ok(())
}

pub(super) async fn write(
    edge: &Disposable,
    request: Request<Streaming<WriteRequest>>,
    permit: OwnedSemaphorePermit,
    lease: &SpoolLease,
) -> Result<Response<WriteResponse>, Status> {
    let until = Instant::now() + OWNER_TIMEOUT;
    timeout_at(until, async {
        // Staging temporarily moves the permit into each scratch worker.
        // Once intake finishes, the replay or buffered send takes it over.
        let mut permit = Some(permit);
        let input = router_upload(request.into_inner(), lease, &mut permit, |key| {
            edge.routes().admit_upload(key)
        })
        .await?;
        let permit = permit.ok_or_else(|| Status::internal("missing upload slot"))?;
        let size = match input {
            RouterUpload::Buffered(key, name, bytes) => {
                verify_buffered(key, &bytes).await?;
                let routes = edge.routes();
                routes.admit_upload(&key)?;
                let size = bytes.len() as u64;
                let payload = Arc::new(Upload {
                    bytes,
                    _transfer: permit,
                });
                write_peer(routes.primary(&key), name, &payload).await?;
                edge.fence_upload(&routes, &key)?;
                size
            }
            RouterUpload::Sealed(key, name, spool) => {
                // The first-frame check may precede a prepared replacement.
                let routes = edge.routes();
                routes.admit_upload(&key)?;
                let peer = routes.primary(&key);
                let size = spool.len();
                let channel = peer.dispatch(peer.upload_slot()?)?;
                replay_upload::send(channel, &name, spool, Arc::new(permit), until).await?;
                edge.fence_upload(&routes, &key)?;
                size
            }
        };
        Ok(Response::new(WriteResponse {
            committed_size: size as i64,
        }))
    })
    .await
    .map_err(|_| Status::deadline_exceeded("upload timed out"))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

    #[tokio::test]
    async fn buffered_upload_checks_empty_and_every_hash_window() {
        let empty = Sha256::digest([]).into();
        verify_buffered(empty, &[]).await.unwrap();

        let mut bytes = vec![0; (1 << 20) + 1];
        let key = Sha256::digest(&bytes).into();
        verify_buffered(key, &bytes).await.unwrap();
        *bytes.last_mut().unwrap() = 1;
        assert_eq!(
            verify_buffered(key, &bytes).await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }
}

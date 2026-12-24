use super::Cluster;
use crate::bytestream::{FRAME, resource, timed, transfer, upload, validate_read};
use crate::frontend::{
    Frontend, OWNER_TIMEOUT, forward_until,
    stream::{Upload, frames},
};
use crate::wire::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
    WriteResponse, byte_stream_client::ByteStreamClient, byte_stream_server::ByteStream,
};
use forge_service::store::OBJECT_LIMIT;
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use tokio::{sync::OwnedSemaphorePermit, time::Instant};
use tokio_stream::{Stream, StreamExt};
use tonic::{Code, Request, Response, Status, Streaming, codegen::BoxStream};

// Leave time for fallback and downstream delivery even if a peer stalls.
const PEER_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) fn blob_name(key: [u8; 32], size: u64) -> String {
    let hash = sha2::digest::Output::<Sha256>::from(key);
    format!("blobs/{hash:x}/{size}")
}

pub(super) async fn read_peer(
    peer: &Frontend,
    key: [u8; 32],
    size: u64,
    bytes: &mut Vec<u8>,
) -> Result<(), Status> {
    let call = fetch(peer, key, size as usize, bytes);
    forward_until(call, Instant::now() + PEER_TIMEOUT).await?;
    Ok(())
}

pub(super) async fn write_peer(
    peer: &Frontend,
    name: String,
    payload: &Arc<Upload>,
) -> Result<(), Status> {
    let channel = peer.request_channel(&peer.upload_bodies, "owner upload queue full")?;
    let mut client = ByteStreamClient::new(channel).max_decoding_message_size(128);
    let body = tokio_stream::iter(frames(name, payload));
    let reply = forward_until(client.write(body), Instant::now() + PEER_TIMEOUT).await?;
    if reply.get_ref().committed_size != payload.bytes.len() as i64 {
        return Err(Status::data_loss("unexpected replica acknowledgement"));
    }
    Ok(())
}

async fn fetch(
    peer: &Frontend,
    key: [u8; 32],
    size: usize,
    bytes: &mut Vec<u8>,
) -> Result<Response<()>, Status> {
    let channel = peer.request_channel(&peer.read_bodies, "owner read queue full")?;
    let mut client = ByteStreamClient::new(channel).max_decoding_message_size(FRAME + 16);
    let input = client
        .read(ReadRequest {
            resource_name: blob_name(key, size as u64),
            ..Default::default()
        })
        .await?
        .into_inner();
    collect(input, key, size, bytes).await?;
    Ok(Response::new(()))
}

async fn collect(
    mut input: impl Stream<Item = Result<ReadResponse, Status>> + Unpin,
    key: [u8; 32],
    size: usize,
    bytes: &mut Vec<u8>,
) -> Result<(), Status> {
    bytes.clear();
    let mut hash = Sha256::new();
    let mut count = 0;
    while let Some(frame) = input.next().await {
        // A miss after returning any bytes is never permission to repair.
        let frame = match frame {
            Err(e) if e.code() == Code::NotFound && count != 0 => {
                return Err(Status::data_loss("replica disappeared mid-read"));
            }
            other => other?,
        };
        count += 1;
        let len = frame.data.len();
        if count > 16384 || len == 0 || len > FRAME || len > size - bytes.len() {
            return Err(Status::data_loss("invalid replica frame"));
        }
        hash.update(&frame.data);
        bytes.extend_from_slice(&frame.data);
    }
    if bytes.len() != size || <[u8; 32]>::from(hash.finalize()) != key {
        return Err(Status::data_loss("invalid replica content"));
    }
    Ok(())
}

impl Cluster {
    async fn read_candidate(
        &self,
        group: usize,
        member: usize,
        key: [u8; 32],
        size: u64,
        bytes: &mut Vec<u8>,
    ) -> Result<(), Status> {
        if let Some(metrics) = self.mirror_metrics(group) {
            metrics.peers[member].read_attempts.add(1);
        }
        read_peer(&self.shards[group][member], key, size, bytes).await
    }

    async fn stream_permit(&self) -> Result<OwnedSemaphorePermit, Status> {
        let pool = self.transport();
        transfer(&pool.transfers, &pool.transfer_waiters).await
    }

    pub(super) async fn verify_dependency(
        &self,
        key: [u8; 32],
        size: u64,
        publish: bool,
    ) -> Result<bool, Status> {
        let _permit = self.stream_permit().await?;
        if !publish {
            self.fetch_verified(key, size).await?;
            return Ok(false);
        }
        if size > OBJECT_LIMIT as u64 {
            return Err(Status::not_found("blob exceeds owner limit"));
        }
        let mut bytes = Vec::with_capacity(size as usize);
        let mut skipped = false;
        let group = self.shard(&key);
        for member in 0..self.shards[group].len() {
            let read = self.read_candidate(group, member, key, size, &mut bytes);
            if let Err(error) = self.mirror(group, member, &mut skipped, read).await {
                if self.tolerate_one && !skipped && error.code() == Code::NotFound {
                    skipped = true;
                } else {
                    return Err(error);
                }
            }
        }
        Ok(skipped)
    }

    // Reuse one charged buffer. Never splice a failed replica's prefix into
    // another read, and never return a range until the full digest is known.
    async fn fetch_verified(&self, key: [u8; 32], size: u64) -> Result<Vec<u8>, Status> {
        if size > OBJECT_LIMIT as u64 {
            return Err(Status::not_found("blob exceeds owner limit"));
        }
        let mut bytes = Vec::with_capacity(size as usize);
        let mut failure = Status::not_found("missing blob");
        let group = self.shard(&key);
        for member in self.rotation.order(group) {
            match self
                .read_candidate(group, member, key, size, &mut bytes)
                .await
            {
                Ok(()) => {
                    if let Some(metrics) = self.mirror_metrics(group) {
                        metrics.peers[member].read_selected_items.add(1);
                    }
                    return Ok(bytes);
                }
                Err(error) => {
                    self.observe_failure(group, member, &error);
                    if error.code() != Code::NotFound && failure.code() != Code::DataLoss {
                        failure = error;
                    }
                }
            }
        }
        Err(failure)
    }
}

#[tonic::async_trait]
impl ByteStream for Cluster {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let range = validate_read(request.get_ref())?;
        let permit = self.stream_permit().await?;
        let deadline = Instant::now() + OWNER_TIMEOUT;
        let bytes = self.fetch_verified(range.key, range.size).await?;
        let mut data = Bytes::from(bytes).slice(range.start as usize..range.end as usize);
        let stream = tokio_stream::iter(std::iter::from_fn(move || {
            if data.is_empty() {
                return None;
            }
            Some(Ok(ReadResponse {
                data: data.split_to(data.len().min(FRAME)),
            }))
        }));
        Ok(Response::new(timed(Box::pin(stream), permit, deadline)))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        let permit = self.stream_permit().await?;
        let (key, name, bytes) = upload(request.into_inner()).await?;
        // Keep a large digest check cancellable without detaching the buffer
        // from its permit or queuing work on the blocking pool.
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
        // A failed send may leave earlier copies committed. Never replay it.
        let mut skipped = false;
        let group = self.shard(&key);
        for (member, peer) in self.shards[group].iter().enumerate() {
            self.mirror(
                group,
                member,
                &mut skipped,
                write_peer(peer, name.clone(), &payload),
            )
            .await?;
        }
        if skipped {
            self.record(vec![(key, committed_size as u64)]).await?;
            if let Some(metrics) = self.mirror_metrics(group) {
                metrics.degraded_write_items.add(1);
            }
        }
        Ok(Response::new(WriteResponse { committed_size }))
    }

    async fn query_write_status(
        &self,
        request: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        let request = request.into_inner();
        let (key, size) = resource(&request.resource_name, true)?;
        let mut skipped = false;
        let group = self.shard(&key);
        for (member, peer) in self.shards[group].iter().enumerate() {
            let mut client =
                ByteStreamClient::new(peer.unary_channel()?).max_decoding_message_size(128);
            let call = client.query_write_status(request.clone());
            let result = forward_until(call, Instant::now() + PEER_TIMEOUT);
            let Some(response) = self.mirror(group, member, &mut skipped, result).await? else {
                continue;
            };
            let reply = response.into_inner();
            if !reply.complete {
                return Err(Status::not_found("incomplete replica"));
            }
            if reply.committed_size != size as i64 {
                return Err(Status::data_loss("unexpected replica size"));
            }
        }
        if skipped {
            // Two owner commits can outlive a cancelled request whose
            // repair transaction never committed. A query is read-only.
            let pending = self
                .actions
                .run(move |store| {
                    store
                        .read()
                        .map_err(|_| Status::internal("action store unavailable"))?
                        .repair_pending(key, size)
                        .map_err(crate::storage_error)
                })
                .await?
                .into_inner();
            if !pending {
                return Err(Status::not_found("retry upload to confirm replication"));
            }
        }
        Ok(Response::new(QueryWriteStatusResponse {
            committed_size: size as i64,
            complete: true,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_a_complete_verified_replica_can_supply_a_range() {
        let key = Sha256::digest(b"abcd").into();
        let frame = |data: &'static [u8]| {
            Ok(ReadResponse {
                data: Bytes::from_static(data),
            })
        };
        let mut bytes = Vec::new();
        for frames in [
            vec![frame(b"ab")],
            vec![frame(b"ab"), frame(b"ce")],
            vec![frame(b"abcd"), frame(b"e")],
            vec![frame(b"abcd"), frame(b"")],
            vec![frame(b"abcd"), Err(Status::data_loss("bad trailers"))],
            vec![frame(b"ab"), Err(Status::not_found("late miss"))],
        ] {
            let error = collect(tokio_stream::iter(frames), key, 4, &mut bytes)
                .await
                .unwrap_err();
            assert_eq!(error.code(), Code::DataLoss);
        }
        let valid = tokio_stream::iter([frame(b"ab"), frame(b"cd")]);
        collect(valid, key, 4, &mut bytes).await.unwrap();
        assert_eq!(bytes, b"abcd");
    }

    #[tokio::test]
    async fn reject_oversized_frames_even_for_matching_content() {
        let data = Bytes::from(vec![1; FRAME + 1]);
        let key = Sha256::digest(&data).into();
        let frames = tokio_stream::iter([Ok(ReadResponse { data })]);
        let mut bytes = Vec::new();
        let error = collect(frames, key, FRAME + 1, &mut bytes)
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::DataLoss);
        assert!(bytes.is_empty());
    }
}

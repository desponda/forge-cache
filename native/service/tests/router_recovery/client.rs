//! Wire-level expectations for the router recovery fixture.
use super::{Blob, CALL, CONNECT, wire};
use hyper_util::rt::TokioIo;
use std::{collections::BTreeSet, io, net::SocketAddrV4};
use tokio::{net::TcpStream, time::timeout};
use tonic::{
    Code, Status,
    transport::{Channel, Endpoint},
};
use tower::service_fn;
use wire::{
    build::bazel::remote::execution::v2::{
        ActionResult, BatchReadBlobsRequest, BatchReadBlobsResponse, BatchUpdateBlobsRequest,
        Digest, FindMissingBlobsRequest, GetActionResultRequest, UpdateActionResultRequest,
        action_cache_client::ActionCacheClient, batch_update_blobs_request,
        content_addressable_storage_client::ContentAddressableStorageClient,
    },
    google::bytestream::{ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient},
};

pub(super) struct Client(Channel);

impl Client {
    fn endpoint(address: SocketAddrV4) -> Endpoint {
        assert!(address.ip().is_loopback());
        Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_timeout(CONNECT)
    }

    pub(super) async fn connect(address: SocketAddrV4) -> Self {
        Self(
            timeout(CONNECT, Self::endpoint(address).connect())
                .await
                .expect("connect deadline")
                .expect("connect to ready loopback service"),
        )
    }

    pub(super) async fn connect_once(address: SocketAddrV4) -> Self {
        let mut socket = Some(
            timeout(CONNECT, TcpStream::connect(address))
                .await
                .expect("frontend TCP connect deadline")
                .expect("connect to frontend TCP socket"),
        );
        let connector = service_fn(move |_| {
            let socket = socket.take();
            async move {
                socket.map(TokioIo::new).ok_or_else(|| {
                    io::Error::other("frontend client must keep its original connection")
                })
            }
        });
        Self(
            timeout(
                CONNECT,
                Self::endpoint(address).connect_with_connector(connector),
            )
            .await
            .expect("frontend HTTP/2 connect deadline")
            .expect("connect frontend without allowing reconnect"),
        )
    }

    fn cas(&self) -> ContentAddressableStorageClient<Channel> {
        ContentAddressableStorageClient::new(self.0.clone())
    }

    pub(super) async fn put_batch(&self, blobs: &[&Blob]) -> Result<(), Status> {
        let items = self
            .cas()
            .batch_update_blobs(BatchUpdateBlobsRequest {
                digest_function: 1,
                requests: blobs
                    .iter()
                    .map(|blob| batch_update_blobs_request::Request {
                        digest: Some(blob.digest.clone()),
                        data: blob.data.clone(),
                        compressor: 0,
                    })
                    .collect(),
                ..Default::default()
            })
            .await?
            .into_inner()
            .responses;
        assert_eq!(items.len(), blobs.len(), "batch acknowledgement count");
        let mut acknowledged = BTreeSet::new();
        for item in items {
            let digest = item.digest.expect("batch acknowledgement digest");
            assert!(
                blobs.iter().any(|blob| digest == blob.digest) && acknowledged.insert(digest.hash),
                "foreign or duplicate acknowledgement"
            );
            assert_eq!(item.status.map_or(0, |status| status.code), 0);
        }
        Ok(())
    }

    pub(super) async fn batch(
        &self,
        blobs: &[(&Blob, bool)],
    ) -> Result<BatchReadBlobsResponse, Status> {
        Ok(self
            .cas()
            .batch_read_blobs(BatchReadBlobsRequest {
                digest_function: 1,
                digests: blobs.iter().map(|(blob, _)| blob.digest.clone()).collect(),
                ..Default::default()
            })
            .await?
            .into_inner())
    }

    pub(super) async fn verify_batch(&self, blobs: &[(&Blob, bool)]) {
        let reply = timeout(CALL, self.batch(blobs))
            .await
            .expect("batch read deadline")
            .expect("batch read");
        assert_eq!(reply.responses.len(), blobs.len(), "batch response count");
        let mut seen = BTreeSet::new();
        for item in reply.responses {
            let digest = item.digest.expect("batch response digest");
            let (blob, present) = blobs
                .iter()
                .find(|(blob, _)| digest == blob.digest)
                .expect("unexpected digest or size");
            assert!(seen.insert(digest.hash), "duplicate batch response");
            assert_eq!(item.compressor, 0);
            let code = item
                .status
                .map_or(Code::Ok, |status| Code::from_i32(status.code));
            if *present {
                assert_eq!(code, Code::Ok, "expected {}", blob.label);
                assert_eq!(item.data.as_ref(), blob.data, "{} bytes", blob.label);
            } else {
                assert_eq!(code, Code::NotFound, "unexpected object {}", blob.label);
                assert!(item.data.is_empty(), "missing object returned payload");
            }
        }
    }

    pub(super) async fn stream(
        &self,
        blob: &Blob,
        offset: usize,
        length: usize,
    ) -> Result<(), Status> {
        let reply = ByteStreamClient::new(self.0.clone())
            .read(ReadRequest {
                resource_name: blob.resource(),
                read_offset: offset as i64,
                read_limit: length as i64,
            })
            .await?;
        let mut frames = reply.into_inner();
        let mut verified = 0;
        let limit = if length == 0 {
            blob.data.len()
        } else {
            offset + length
        };
        let expected = &blob.data[offset..limit];
        loop {
            match frames.message().await {
                Ok(Some(frame)) => {
                    assert!(!frame.data.is_empty(), "empty frame for {}", blob.label);
                    assert!(
                        expected[verified..].starts_with(&frame.data),
                        "wrong or excess bytes for {}",
                        blob.label
                    );
                    verified += frame.data.len();
                }
                Ok(None) => {
                    assert_eq!(verified, expected.len(), "short stream for {}", blob.label);
                    return Ok(());
                }
                Err(error) => {
                    assert_eq!(
                        verified, 0,
                        "failed stream exposed bytes for {}",
                        blob.label
                    );
                    return Err(error);
                }
            }
        }
    }

    pub(super) async fn put_stream(&self, blob: &Blob) -> Result<(), Status> {
        const FRAME: usize = 64 << 10;
        let mut resource_name = format!("uploads/recovery/{}", blob.resource());
        let frames: Vec<_> = (0..blob.data.len().max(1))
            .step_by(FRAME)
            .map(|offset| {
                let end = (offset + FRAME).min(blob.data.len());
                WriteRequest {
                    resource_name: std::mem::take(&mut resource_name),
                    write_offset: offset as i64,
                    finish_write: end == blob.data.len(),
                    data: blob.data[offset..end].to_vec(),
                }
            })
            .collect();
        let written = ByteStreamClient::new(self.0.clone())
            .write(tokio_stream::iter(frames))
            .await?
            .into_inner();
        assert_eq!(
            written.committed_size, blob.digest.size_bytes,
            "ByteStream acknowledgement"
        );
        Ok(())
    }

    pub(super) async fn missing(&self, blob: &Blob) -> Result<Vec<Digest>, Status> {
        Ok(self
            .cas()
            .find_missing_blobs(FindMissingBlobsRequest {
                blob_digests: vec![blob.digest.clone()],
                digest_function: 1,
                ..Default::default()
            })
            .await?
            .into_inner()
            .missing_blob_digests)
    }

    pub(super) async fn action(&self, digest: &Digest) -> Result<ActionResult, Status> {
        Ok(ActionCacheClient::new(self.0.clone())
            .get_action_result(GetActionResultRequest {
                action_digest: Some(digest.clone()),
                digest_function: 1,
                ..Default::default()
            })
            .await?
            .into_inner())
    }

    pub(super) async fn update(&self, digest: &Digest, value: &ActionResult) -> Result<(), Status> {
        let actual = ActionCacheClient::new(self.0.clone())
            .update_action_result(UpdateActionResultRequest {
                action_digest: Some(digest.clone()),
                action_result: Some(value.clone()),
                digest_function: 1,
                ..Default::default()
            })
            .await?
            .into_inner();
        assert_eq!(&actual, value, "acknowledged action differs");
        Ok(())
    }
}

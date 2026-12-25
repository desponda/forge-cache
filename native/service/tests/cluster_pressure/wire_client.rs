use super::{Blob, RPC, rpc::rpc_deadline, wire};
use std::net::SocketAddrV4;
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2::{
        self as api, content_addressable_storage_client::ContentAddressableStorageClient,
    },
    google::bytestream::{
        QueryWriteStatusRequest, QueryWriteStatusResponse, WriteRequest,
        byte_stream_client::ByteStreamClient,
    },
};

pub(super) struct Client(Channel);

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(RPC);
    request
}

fn digests(items: &[&Blob]) -> Vec<api::Digest> {
    items.iter().map(|blob| blob.digest.clone()).collect()
}

impl Client {
    pub(super) fn new(address: SocketAddrV4) -> Self {
        Self(
            Endpoint::from_shared(format!("http://{address}"))
                .unwrap()
                .connect_timeout(RPC)
                .connect_lazy(),
        )
    }

    pub(super) async fn put(&self, items: &[&Blob], expected: &[Code]) -> Result<(), Status> {
        let mut cas = ContentAddressableStorageClient::new(self.0.clone());
        let replies = rpc_deadline(
            RPC,
            cas.batch_update_blobs(request(api::BatchUpdateBlobsRequest {
                digest_function: 1,
                requests: items
                    .iter()
                    .map(|item| api::batch_update_blobs_request::Request {
                        digest: Some(item.digest.clone()),
                        data: item.bytes.clone(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })),
        )
        .await?
        .into_inner()
        .responses;
        assert_eq!(replies.len(), items.len());
        assert_eq!(replies.len(), expected.len());
        for ((reply, blob), code) in replies.iter().zip(items).zip(expected) {
            assert_eq!(reply.digest.as_ref(), Some(&blob.digest));
            assert_eq!(
                reply.status.as_ref().map_or(0, |status| status.code),
                *code as i32
            );
        }
        Ok(())
    }

    pub(super) async fn read(&self, items: &[&Blob], expected: &[Code]) {
        let mut cas = ContentAddressableStorageClient::new(self.0.clone());
        let replies = rpc_deadline(
            RPC,
            cas.batch_read_blobs(request(api::BatchReadBlobsRequest {
                digest_function: 1,
                digests: digests(items),
                ..Default::default()
            })),
        )
        .await
        .expect("batch read")
        .into_inner()
        .responses;
        assert_eq!(replies.len(), items.len());
        assert_eq!(replies.len(), expected.len());
        for ((reply, blob), code) in replies.iter().zip(items).zip(expected) {
            assert_eq!(reply.digest.as_ref(), Some(&blob.digest));
            assert_eq!(
                reply.status.as_ref().map_or(0, |status| status.code),
                *code as i32
            );
            assert_eq!(reply.compressor, 0);
            let bytes = if *code == Code::Ok {
                blob.bytes.as_slice()
            } else {
                &[]
            };
            assert!(
                reply.data == bytes,
                "incorrect byte reply for {}",
                blob.digest.hash
            );
        }
    }

    pub(super) async fn all(&self, items: &[&Blob]) {
        self.read(items, &vec![Code::Ok; items.len()]).await;
    }

    pub(super) async fn find(&self, items: &[&Blob]) -> Result<Vec<api::Digest>, Status> {
        let mut cas = ContentAddressableStorageClient::new(self.0.clone());
        Ok(rpc_deadline(
            RPC,
            cas.find_missing_blobs(request(api::FindMissingBlobsRequest {
                digest_function: 1,
                blob_digests: digests(items),
                ..Default::default()
            })),
        )
        .await?
        .into_inner()
        .missing_blob_digests)
    }

    pub(super) async fn missing(&self, items: &[&Blob], expected: &[&Blob]) {
        assert_eq!(self.find(items).await.unwrap(), digests(expected));
    }

    pub(super) async fn upload(&self, item: &Blob) -> Result<(), Status> {
        let mut stream = ByteStreamClient::new(self.0.clone());
        let reply = rpc_deadline(
            RPC,
            stream.write(request(tokio_stream::once(WriteRequest {
                resource_name: item.upload_name("cluster-pressure"),
                data: item.bytes.clone(),
                finish_write: true,
                ..Default::default()
            }))),
        )
        .await?
        .into_inner();
        assert_eq!(reply.committed_size, item.digest.size_bytes);
        Ok(())
    }

    pub(super) async fn query(&self, item: &Blob) -> Result<QueryWriteStatusResponse, Status> {
        let mut stream = ByteStreamClient::new(self.0.clone());
        Ok(rpc_deadline(
            RPC,
            stream.query_write_status(request(QueryWriteStatusRequest {
                resource_name: item.upload_name("cluster-pressure"),
            })),
        )
        .await?
        .into_inner())
    }

    pub(super) async fn complete(&self, item: &Blob) {
        assert_eq!(
            self.query(item).await.unwrap(),
            QueryWriteStatusResponse {
                committed_size: item.digest.size_bytes,
                complete: true,
            }
        );
    }
}

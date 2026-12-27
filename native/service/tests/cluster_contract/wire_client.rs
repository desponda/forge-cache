use super::{RPC, Service};
use crate::wire::{
    build::bazel::remote::execution::v2::{
        self as api, action_cache_client::ActionCacheClient,
        content_addressable_storage_client::ContentAddressableStorageClient,
    },
    google::bytestream::{
        QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, WriteRequest,
        byte_stream_client::ByteStreamClient,
    },
};
use sha2::{Digest as _, Sha256};
use std::{future::Future, time::Duration};
use tokio::time::timeout;
use tonic::{
    Code, Request, Response, Status,
    transport::{Channel, Endpoint},
};

const FRAME: usize = 256 << 10;

pub(super) struct Blob {
    id: api::Digest,
    pub data: Vec<u8>,
}

pub(super) fn digest(data: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

impl Blob {
    pub(super) fn new(data: &[u8]) -> Self {
        Self {
            id: digest(data),
            data: data.to_vec(),
        }
    }

    pub(super) fn artifact() -> Self {
        let data: Vec<_> = (0usize..(3 << 20) + 17)
            .map(|i| (i * 31 + (i >> 12)) as u8)
            .collect();
        Self {
            id: digest(&data),
            data,
        }
    }

    pub(super) fn with_wrong_bytes(&self) -> Self {
        Self {
            id: self.id.clone(),
            data: vec![0; self.data.len()],
        }
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.id.hash, self.id.size_bytes)
    }

    fn upload_resource(&self) -> String {
        format!("uploads/cluster-contract/{}", self.resource())
    }
}

pub(super) struct Client(Channel);

fn request<T>(value: T) -> Request<T> {
    request_with_timeout(value, RPC)
}

fn request_with_timeout<T>(value: T, budget: Duration) -> Request<T> {
    let mut request = Request::new(value);
    request.set_timeout(budget);
    request
}

async fn bounded<T>(operation: impl Future<Output = T>) -> T {
    bounded_with_timeout(RPC, operation).await
}

async fn bounded_with_timeout<T>(budget: Duration, operation: impl Future<Output = T>) -> T {
    timeout(budget + Duration::from_secs(1), operation)
        .await
        .expect("wire test outer deadline")
}

impl Client {
    pub(super) fn new(node: &Service) -> Self {
        Self(
            Endpoint::from_shared(format!("http://{}", node.ready.address))
                .unwrap()
                .connect_timeout(Duration::from_secs(2))
                .connect_lazy(),
        )
    }

    pub(super) async fn write(&self, items: &[&Blob], codes: &[Code]) -> Result<(), Status> {
        let mut cas = ContentAddressableStorageClient::new(self.0.clone());
        let reply = bounded(
            cas.batch_update_blobs(request(api::BatchUpdateBlobsRequest {
                requests: items
                    .iter()
                    .map(|blob| api::batch_update_blobs_request::Request {
                        digest: Some(blob.id.clone()),
                        data: blob.data.clone(),
                        ..Default::default()
                    })
                    .collect(),
                digest_function: 1,
                ..Default::default()
            })),
        )
        .await?
        .into_inner();
        assert_eq!(reply.responses.len(), items.len());
        assert_eq!(codes.len(), items.len());
        for ((response, item), code) in reply.responses.iter().zip(items).zip(codes) {
            assert_eq!(response.digest.as_ref(), Some(&item.id));
            assert_eq!(
                response.status.as_ref().map_or(0, |status| status.code),
                *code as i32
            );
        }
        Ok(())
    }

    pub(super) async fn put(&self, items: &[&Blob]) {
        self.write(items, &vec![Code::Ok; items.len()])
            .await
            .unwrap();
    }

    pub(super) async fn read(&self, items: &[&Blob], codes: &[Code]) {
        let digests: Vec<_> = items.iter().map(|item| item.id.clone()).collect();
        self.read_digests(items, &digests, codes).await;
    }

    pub(super) async fn read_with_bad_digest(&self, right: &Blob, left: &Blob) {
        let malformed = api::Digest {
            hash: "invalid".into(),
            size_bytes: 1,
        };
        let digests = [right.id.clone(), malformed, left.id.clone()];
        self.read_digests(
            &[right, left, left],
            &digests,
            &[Code::Ok, Code::InvalidArgument, Code::Ok],
        )
        .await;
    }

    async fn read_digests(&self, items: &[&Blob], digests: &[api::Digest], codes: &[Code]) {
        let mut cas = ContentAddressableStorageClient::new(self.0.clone());
        let reply = bounded(cas.batch_read_blobs(request(api::BatchReadBlobsRequest {
            digests: digests.to_vec(),
            digest_function: 1,
            ..Default::default()
        })))
        .await
        .unwrap()
        .into_inner();
        assert_eq!(reply.responses.len(), digests.len());
        assert_eq!(items.len(), digests.len());
        assert_eq!(codes.len(), digests.len());
        for (((response, digest), item), code) in
            reply.responses.iter().zip(digests).zip(items).zip(codes)
        {
            assert_eq!(response.digest.as_ref(), Some(digest));
            assert_eq!(
                response.status.as_ref().map_or(0, |status| status.code),
                *code as i32
            );
            assert_eq!(response.compressor, 0);
            let expected = if *code == Code::Ok {
                item.data.as_slice()
            } else {
                &[]
            };
            assert_eq!(response.data, expected);
        }
    }

    pub(super) async fn find(&self, items: &[&Blob]) -> Result<Vec<api::Digest>, Status> {
        let mut cas = ContentAddressableStorageClient::new(self.0.clone());
        let reply = bounded(
            cas.find_missing_blobs(request(api::FindMissingBlobsRequest {
                blob_digests: items.iter().map(|blob| blob.id.clone()).collect(),
                digest_function: 1,
                ..Default::default()
            })),
        )
        .await?
        .into_inner();
        Ok(reply.missing_blob_digests)
    }

    pub(super) async fn missing(&self, items: &[&Blob], absent: &[&Blob]) {
        assert_eq!(
            self.find(items).await.unwrap(),
            absent
                .iter()
                .map(|blob| blob.id.clone())
                .collect::<Vec<_>>(),
        );
    }

    pub(super) async fn ready_for(&self, input: &[&Blob], absent: &[&Blob]) {
        let until = tokio::time::Instant::now() + Duration::from_secs(15);
        let expected: Vec<_> = absent.iter().map(|blob| blob.id.clone()).collect();
        tokio::time::timeout_at(until, async {
            loop {
                match self.find(input).await {
                    Ok(reply) => {
                        assert_eq!(reply, expected);
                        break;
                    }
                    Err(error) => assert_eq!(error.code(), Code::Unavailable, "{error}"),
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("owner reconnection deadline");
    }

    pub(super) async fn upload(&self, item: &Blob) -> Result<i64, Status> {
        let mut stream = ByteStreamClient::new(self.0.clone());
        let frames: Vec<_> = item
            .data
            .chunks(FRAME)
            .enumerate()
            .map(|(i, data)| WriteRequest {
                resource_name: if i == 0 {
                    item.upload_resource()
                } else {
                    String::new()
                },
                write_offset: (i * FRAME) as i64,
                data: data.to_vec(),
                finish_write: (i + 1) * FRAME >= item.data.len(),
            })
            .collect();
        assert!(!frames.is_empty());
        Ok(bounded(stream.write(request(tokio_stream::iter(frames))))
            .await?
            .into_inner()
            .committed_size)
    }

    pub(super) async fn query(&self, item: &Blob) -> Result<QueryWriteStatusResponse, Status> {
        let mut stream = ByteStreamClient::new(self.0.clone());
        Ok(
            bounded(stream.query_write_status(request(QueryWriteStatusRequest {
                resource_name: item.upload_resource(),
            })))
            .await?
            .into_inner(),
        )
    }

    pub(super) async fn complete(&self, item: &Blob) {
        let status = self.query(item).await.unwrap();
        assert!(status.complete);
        assert_eq!(status.committed_size, item.id.size_bytes);
    }

    pub(super) async fn stream(&self, item: &Blob, offset: usize, limit: usize, code: Code) {
        bounded(async {
            let mut client = ByteStreamClient::new(self.0.clone());
            let read = client
                .read(request(ReadRequest {
                    resource_name: item.resource(),
                    read_offset: offset as i64,
                    read_limit: limit as i64,
                }))
                .await;
            let end = if limit == 0 {
                item.data.len()
            } else {
                (offset + limit).min(item.data.len())
            };
            let mut remaining = &item.data[offset..end];
            let actual = match read {
                Err(error) => error.code(),
                Ok(response) => {
                    let mut stream = response.into_inner();
                    loop {
                        match stream.message().await {
                            Ok(Some(frame)) => {
                                assert_eq!(code, Code::Ok, "failed read emitted data");
                                let data: &[u8] = &frame.data;
                                assert!(!data.is_empty());
                                assert!(remaining.starts_with(data));
                                remaining = &remaining[data.len()..];
                            }
                            Ok(None) => {
                                assert!(remaining.is_empty(), "short stream");
                                break Code::Ok;
                            }
                            Err(error) => break error.code(),
                        }
                    }
                }
            };
            assert_eq!(actual, code);
        })
        .await;
    }

    pub(super) async fn update(
        &self,
        key: &api::Digest,
        result: &api::ActionResult,
    ) -> Result<api::ActionResult, Status> {
        self.update_with_timeout(key, result, RPC).await
    }

    pub(super) async fn update_with_timeout(
        &self,
        key: &api::Digest,
        result: &api::ActionResult,
        budget: Duration,
    ) -> Result<api::ActionResult, Status> {
        let mut actions = ActionCacheClient::new(self.0.clone());
        action_call(
            budget,
            api::UpdateActionResultRequest {
                action_digest: Some(key.clone()),
                action_result: Some(result.clone()),
                digest_function: 1,
                ..Default::default()
            },
            |request| async move { actions.update_action_result(request).await },
        )
        .await
    }

    pub(super) async fn action(&self, key: &api::Digest) -> Result<api::ActionResult, Status> {
        self.action_with_timeout(key, RPC).await
    }

    pub(super) async fn action_with_timeout(
        &self,
        key: &api::Digest,
        budget: Duration,
    ) -> Result<api::ActionResult, Status> {
        let mut actions = ActionCacheClient::new(self.0.clone());
        action_call(
            budget,
            api::GetActionResultRequest {
                action_digest: Some(key.clone()),
                digest_function: 1,
                ..Default::default()
            },
            |request| async move { actions.get_action_result(request).await },
        )
        .await
    }
}

async fn action_call<T, F>(
    budget: Duration,
    body: T,
    call: impl FnOnce(Request<T>) -> F,
) -> Result<api::ActionResult, Status>
where
    F: Future<Output = Result<Response<api::ActionResult>, Status>>,
{
    Ok(
        bounded_with_timeout(budget, call(request_with_timeout(body, budget)))
            .await?
            .into_inner(),
    )
}

pub(super) fn action_result(outputs: &[&Blob], stdout: Option<&Blob>) -> api::ActionResult {
    api::ActionResult {
        output_files: outputs
            .iter()
            .enumerate()
            .map(|(i, blob)| api::OutputFile {
                path: format!("{i}.o"),
                digest: Some(blob.id.clone()),
                ..Default::default()
            })
            .collect(),
        stdout_digest: stdout.map(|blob| blob.id.clone()),
        ..Default::default()
    }
}

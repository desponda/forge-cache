//! Bounded REAPI checks shared by disposable owner fixtures.
use super::Result;
use crate::{
    support::Service,
    wire::{
        build::bazel::remote::execution::v2::{
            self as api, action_cache_client::ActionCacheClient,
            content_addressable_storage_client::ContentAddressableStorageClient,
        },
        google::bytestream::{WriteRequest, byte_stream_client::ByteStreamClient},
    },
};
use sha2::{Digest as _, Sha256};
use std::time::Duration;
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};

pub(crate) const RPC_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct Blob {
    pub(super) bytes: Vec<u8>,
    pub(super) digest: api::Digest,
}

impl Blob {
    pub(super) fn new(bytes: Vec<u8>) -> Self {
        let digest = digest(&bytes);
        Self { bytes, digest }
    }

    pub(super) fn upload_name(&self, id: &str) -> String {
        format!(
            "uploads/{id}/blobs/{}/{}",
            self.digest.hash, self.digest.size_bytes
        )
    }
}

pub(super) fn digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

pub(super) fn expect_code<T>(result: std::result::Result<T, Status>, expected: Code) -> Result<()> {
    match result {
        Err(error) if error.code() == expected => Ok(()),
        Err(error) => Err(format!("expected {expected:?}, got {error}").into()),
        Ok(_) => Err(format!("expected {expected:?}, RPC succeeded").into()),
    }
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC_TIMEOUT);
    request
}

pub(super) struct Client(Channel);
impl Client {
    pub(super) async fn connect(service: &Service) -> Result<Self> {
        let endpoint = Endpoint::from_shared(format!("http://{}", service.ready.address))?
            .connect_timeout(RPC_TIMEOUT)
            .timeout(RPC_TIMEOUT);
        let channel = tokio::time::timeout(RPC_TIMEOUT, endpoint.connect()).await??;
        Ok(Self(channel))
    }

    pub(super) async fn batch(
        &self,
        blobs: &[&Blob],
    ) -> std::result::Result<Vec<api::batch_update_blobs_response::Response>, Status> {
        Ok(rpc_deadline(
            RPC_TIMEOUT,
            ContentAddressableStorageClient::new(self.0.clone()).batch_update_blobs(request(
                api::BatchUpdateBlobsRequest {
                    digest_function: 1,
                    requests: blobs
                        .iter()
                        .map(|blob| api::batch_update_blobs_request::Request {
                            digest: Some(blob.digest.clone()),
                            data: blob.bytes.clone(),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                },
            )),
        )
        .await?
        .into_inner()
        .responses)
    }

    pub(super) async fn put(&self, blobs: &[&Blob]) -> Result<()> {
        let replies = self.batch(blobs).await?;
        if replies.len() != blobs.len() {
            return Err("wrong number of CAS write results".into());
        }
        for (reply, blob) in replies.iter().zip(blobs) {
            if reply.digest.as_ref() != Some(&blob.digest)
                || reply.status.as_ref().is_some_and(|status| status.code != 0)
            {
                return Err(format!("unexpected CAS write result: {reply:?}").into());
            }
        }
        Ok(())
    }

    pub(super) async fn verify(&self, present: &[&Blob], absent: &[&Blob]) -> Result<()> {
        let mut client =
            ContentAddressableStorageClient::new(self.0.clone()).max_decoding_message_size(4 << 20);
        let digests: Vec<_> = present
            .iter()
            .chain(absent)
            .map(|blob| blob.digest.clone())
            .collect();
        let missing = rpc_deadline(
            RPC_TIMEOUT,
            client.find_missing_blobs(request(api::FindMissingBlobsRequest {
                digest_function: 1,
                blob_digests: digests,
                ..Default::default()
            })),
        )
        .await?
        .into_inner()
        .missing_blob_digests;
        if !missing.iter().eq(absent.iter().map(|blob| &blob.digest)) {
            return Err(format!("unexpected missing digests: {missing:?}").into());
        }
        self.read(present, absent).await
    }

    pub(super) async fn read(&self, present: &[&Blob], absent: &[&Blob]) -> Result<()> {
        let mut client =
            ContentAddressableStorageClient::new(self.0.clone()).max_decoding_message_size(4 << 20);
        let digests = present
            .iter()
            .chain(absent)
            .map(|blob| blob.digest.clone())
            .collect();
        let replies = rpc_deadline(
            RPC_TIMEOUT,
            client.batch_read_blobs(request(api::BatchReadBlobsRequest {
                digest_function: 1,
                digests,
                ..Default::default()
            })),
        )
        .await?
        .into_inner()
        .responses;
        if replies.len() != present.len() + absent.len() {
            return Err("wrong number of CAS read results".into());
        }
        for (i, (reply, blob)) in replies.iter().zip(present.iter().chain(absent)).enumerate() {
            let (code, bytes) = if i < present.len() {
                (Code::Ok, blob.bytes.as_slice())
            } else {
                (Code::NotFound, &[][..])
            };
            if reply.digest.as_ref() != Some(&blob.digest)
                || reply.compressor != 0
                || reply.status.as_ref().map_or(0, |status| status.code) != code as i32
                || reply.data.as_ref() != bytes
            {
                return Err(format!("wrong CAS read result for {}", blob.digest.hash).into());
            }
        }
        Ok(())
    }

    pub(super) async fn write(&self, blob: &Blob) -> std::result::Result<i64, Status> {
        Ok(rpc_deadline(
            RPC_TIMEOUT,
            ByteStreamClient::new(self.0.clone()).write(request(tokio_stream::iter([
                WriteRequest {
                    resource_name: blob.upload_name("space-test"),
                    data: blob.bytes.clone(),
                    finish_write: true,
                    ..Default::default()
                },
            ]))),
        )
        .await?
        .into_inner()
        .committed_size)
    }

    pub(super) async fn action(
        &self,
        key: &api::Digest,
    ) -> std::result::Result<api::ActionResult, Status> {
        Ok(rpc_deadline(
            RPC_TIMEOUT,
            ActionCacheClient::new(self.0.clone()).get_action_result(request(
                api::GetActionResultRequest {
                    action_digest: Some(key.clone()),
                    digest_function: 1,
                    ..Default::default()
                },
            )),
        )
        .await?
        .into_inner())
    }

    pub(super) async fn update(
        &self,
        key: &api::Digest,
        result: &api::ActionResult,
    ) -> std::result::Result<api::ActionResult, Status> {
        Ok(rpc_deadline(
            RPC_TIMEOUT,
            ActionCacheClient::new(self.0.clone()).update_action_result(request(
                api::UpdateActionResultRequest {
                    action_digest: Some(key.clone()),
                    action_result: Some(result.clone()),
                    digest_function: 1,
                    ..Default::default()
                },
            )),
        )
        .await?
        .into_inner())
    }
}

pub(crate) async fn rpc_deadline<T>(
    limit: Duration,
    call: impl std::future::Future<Output = std::result::Result<T, Status>>,
) -> std::result::Result<T, Status> {
    tokio::time::timeout(limit, call).await.map_err(|_| {
        Status::deadline_exceeded("verifier RPC deadline before body and trailers completed")
    })?
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::StreamBody;
    use hyper::{
        Response,
        body::{Bytes, Frame},
        service::service_fn,
    };
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use std::convert::Infallible;
    use tokio::{io::duplex, time::timeout};
    use tokio_stream::StreamExt;

    #[tokio::test]
    async fn complete_rpc_deadline_includes_data_and_trailers() {
        for data_first in [false, true] {
            let (client_io, server_io) = duplex(4096);
            let server = tokio::spawn(async move {
                hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                    .serve_connection(
                        TokioIo::new(server_io),
                        service_fn(move |_| async move {
                            // A valid empty protobuf response frame may arrive, but
                            // the peer never closes the body or sends grpc-status.
                            let frame = data_first.then(|| {
                                Ok::<_, Infallible>(Frame::data(Bytes::from_static(&[
                                    0, 0, 0, 0, 0,
                                ])))
                            });
                            let body = tokio_stream::iter(frame).chain(tokio_stream::pending());
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .header("content-type", "application/grpc")
                                    .body(StreamBody::new(body))
                                    .unwrap(),
                            )
                        }),
                    )
                    .await
            });
            let slot = std::sync::Mutex::new(Some(client_io));
            let channel = Endpoint::from_static("http://[::1]:1")
                .timeout(Duration::from_millis(100))
                .connect_with_connector(tower::service_fn(move |_| {
                    std::future::ready(Ok::<_, std::io::Error>(TokioIo::new(
                        slot.lock().unwrap().take().unwrap(),
                    )))
                }))
                .await
                .unwrap();
            let mut client = ContentAddressableStorageClient::new(channel);
            let result = timeout(
                Duration::from_secs(1),
                rpc_deadline(
                    Duration::from_millis(150),
                    client.batch_read_blobs(api::BatchReadBlobsRequest::default()),
                ),
            )
            .await
            .expect("headers arrived but the RPC hung");
            assert_eq!(result.unwrap_err().code(), Code::DeadlineExceeded);
            server.abort();
        }
    }
}

use super::{
    Result, api,
    corpus::{BYTES, Record},
    failure,
    wire::google::bytestream::{QueryWriteStatusRequest, byte_stream_client::ByteStreamClient},
};
use api::{
    action_cache_client::ActionCacheClient,
    content_addressable_storage_client::ContentAddressableStorageClient,
};
use std::{future::Future, time::Duration};
use tokio::time::timeout;
use tonic::{
    Request, Response, Status,
    transport::{Channel, Endpoint},
};

const SHA256: i32 = 1;
const CONNECT: Duration = Duration::from_secs(4);
const RPC: Duration = Duration::from_secs(10);
const MESSAGE_LIMIT: usize = BYTES + (16 << 10);

pub(super) struct Router {
    port: u16,
    cas: ContentAddressableStorageClient<Channel>,
    actions: ActionCacheClient<Channel>,
    streams: ByteStreamClient<Channel>,
}

fn request<T>(data: T) -> Request<T> {
    let mut request = Request::new(data);
    request.set_timeout(RPC);
    request
}

async fn rpc<T>(
    port: u16,
    op: &str,
    call: impl Future<Output = std::result::Result<Response<T>, Status>>,
) -> Result<T> {
    match timeout(RPC, call).await {
        Ok(Ok(reply)) => Ok(reply.into_inner()),
        Ok(Err(status)) => Err(failure(format!(
            "router {port} {op}: {:?}: {}",
            status.code(),
            status.message()
        ))
        .into()),
        Err(_) => Err(failure(format!("router {port} {op} exceeded its deadline")).into()),
    }
}

impl Router {
    pub(super) async fn connect(port: u16) -> Result<Self> {
        let endpoint =
            Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?.connect_timeout(CONNECT);
        let channel = timeout(CONNECT, endpoint.connect())
            .await
            .map_err(|_| failure(format!("router {port} connection deadline")))?
            .map_err(|err| failure(format!("router {port} connection failed: {err}")))?;
        Ok(Self {
            port,
            cas: ContentAddressableStorageClient::new(channel.clone())
                .max_decoding_message_size(MESSAGE_LIMIT)
                .max_encoding_message_size(MESSAGE_LIMIT),
            actions: ActionCacheClient::new(channel.clone())
                .max_decoding_message_size(MESSAGE_LIMIT),
            streams: ByteStreamClient::new(channel).max_decoding_message_size(MESSAGE_LIMIT),
        })
    }

    pub(super) async fn require_missing(&mut self, digests: &[api::Digest]) -> Result<()> {
        let reply = rpc(
            self.port,
            "FindMissingBlobs",
            self.cas
                .find_missing_blobs(request(api::FindMissingBlobsRequest {
                    blob_digests: digests.to_vec(),
                    digest_function: SHA256,
                    ..Default::default()
                })),
        )
        .await?;
        let mut actual = reply.missing_blob_digests;
        let mut expected = digests.to_vec();
        let by_digest = |a: &api::Digest, b: &api::Digest| {
            a.hash.cmp(&b.hash).then(a.size_bytes.cmp(&b.size_bytes))
        };
        actual.sort_unstable_by(by_digest);
        expected.sort_unstable_by(by_digest);
        if actual != expected {
            return Err(failure(format!(
                "router {}: expected a fresh blob cohort",
                self.port
            ))
            .into());
        }
        Ok(())
    }

    pub(super) async fn write_blob(&mut self, record: &Record) -> Result<()> {
        let reply = rpc(
            self.port,
            "BatchUpdateBlobs",
            self.cas
                .batch_update_blobs(request(api::BatchUpdateBlobsRequest {
                    digest_function: SHA256,
                    requests: vec![api::batch_update_blobs_request::Request {
                        digest: Some(record.digest.clone()),
                        data: record.data.clone(),
                        compressor: 0,
                    }],
                    ..Default::default()
                })),
        )
        .await?;
        let [row] = reply.responses.as_slice() else {
            return Err(failure(format!(
                "router {} returned the wrong update item count",
                self.port
            ))
            .into());
        };
        if row.digest.as_ref() != Some(&record.digest) {
            return Err(failure(format!(
                "router {} returned the wrong update digest",
                self.port
            ))
            .into());
        }
        check_item(self.port, "BatchUpdateBlobs", row.status.as_ref())
    }

    pub(super) async fn write_action(&mut self, record: &Record) -> Result<()> {
        let result = rpc(
            self.port,
            "UpdateActionResult",
            self.actions
                .update_action_result(request(api::UpdateActionResultRequest {
                    action_digest: Some(record.action.clone()),
                    action_result: Some(record.result.clone()),
                    digest_function: SHA256,
                    ..Default::default()
                })),
        )
        .await?;
        self.check_action("UpdateActionResult", record, result)
    }

    pub(super) async fn verify(&mut self, record: &Record) -> Result<()> {
        let read = rpc(
            self.port,
            "BatchReadBlobs",
            self.cas
                .batch_read_blobs(request(api::BatchReadBlobsRequest {
                    digests: vec![record.digest.clone()],
                    digest_function: SHA256,
                    ..Default::default()
                })),
        )
        .await?;
        verify_read(self.port, record, &read)?;
        let status = rpc(
            self.port,
            "QueryWriteStatus",
            self.streams
                .query_write_status(request(QueryWriteStatusRequest {
                    resource_name: record.upload(),
                })),
        )
        .await?;
        if !status.complete || status.committed_size != record.digest.size_bytes {
            return Err(failure(format!(
                "router {} returned an incomplete or mis-sized upload",
                self.port
            ))
            .into());
        }
        let result = rpc(
            self.port,
            "GetActionResult",
            self.actions
                .get_action_result(request(api::GetActionResultRequest {
                    action_digest: Some(record.action.clone()),
                    digest_function: SHA256,
                    ..Default::default()
                })),
        )
        .await?;
        self.check_action("GetActionResult", record, result)
    }

    fn check_action(&self, op: &str, record: &Record, result: api::ActionResult) -> Result<()> {
        if result != record.result {
            return Err(failure(format!(
                "router {} {op} returned a different action",
                self.port
            ))
            .into());
        }
        Ok(())
    }
}

fn check_item(
    port: u16,
    op: &str,
    status: Option<&super::wire::google::rpc::Status>,
) -> Result<()> {
    if let Some(status) = status.filter(|status| status.code != 0) {
        return Err(failure(format!(
            "router {port} {op} item status {}: {}",
            status.code, status.message
        ))
        .into());
    }
    Ok(())
}

fn verify_read(port: u16, record: &Record, reply: &api::BatchReadBlobsResponse) -> Result<()> {
    let [row] = reply.responses.as_slice() else {
        return Err(failure(format!("router {port} returned the wrong read item count")).into());
    };
    check_item(port, "BatchReadBlobs", row.status.as_ref())?;
    if row.digest.as_ref() != Some(&record.digest)
        || row.compressor != 0
        || row.data.as_ref() != record.data.as_slice()
    {
        return Err(failure(format!("router {port} returned a different blob")).into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_read_requires_one_exact_identity_item() {
        let record = Record::new(42);
        let good = api::batch_read_blobs_response::Response {
            digest: Some(record.digest.clone()),
            data: record.data.clone().into(),
            ..Default::default()
        };
        let check = |responses| verify_read(1, &record, &api::BatchReadBlobsResponse { responses });
        assert!(check(vec![good.clone()]).is_ok());
        assert!(check(vec![good.clone(), good.clone()]).is_err());
        let mut wrong_bytes = good.clone();
        wrong_bytes.data = b"wrong bytes".to_vec().into();
        assert!(check(vec![wrong_bytes]).is_err());
        let mut wrong_digest = good.clone();
        wrong_digest.digest.as_mut().unwrap().size_bytes += 1;
        assert!(check(vec![wrong_digest]).is_err());
        let mut wrong_code = good;
        wrong_code.status = Some(super::super::wire::google::rpc::Status {
            code: 14,
            ..Default::default()
        });
        assert!(check(vec![wrong_code]).is_err());
    }
}

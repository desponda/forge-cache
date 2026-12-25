use crate::wire::{
    build::bazel::remote::execution::v2::{
        ActionResult, BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest,
        FindMissingBlobsRequest, GetActionResultRequest, UpdateActionResultRequest,
        action_cache_client::ActionCacheClient, batch_update_blobs_request,
        content_addressable_storage_client::ContentAddressableStorageClient,
    },
    google::bytestream::{
        QueryWriteStatusRequest, QueryWriteStatusResponse, WriteRequest,
        byte_stream_client::ByteStreamClient,
    },
};
use sha2::{Digest as _, Sha256};
use std::{future::Future, net::SocketAddrV4, time::Duration};
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};

pub(super) const RPC: Duration = Duration::from_secs(9);
const DIRECT_READ: Duration = Duration::from_secs(3);

pub(super) struct Blob {
    pub data: Vec<u8>,
    pub digest: Digest,
}

impl Blob {
    pub(super) fn new(data: impl Into<Vec<u8>>) -> Self {
        let data = data.into();
        let digest = digest(&data);
        Self { data, digest }
    }
}

pub(super) fn digest(data: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len().try_into().expect("synthetic blob length"),
    }
}

pub(super) struct Client(Channel);

fn request<T>(body: T, limit: Duration) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(limit);
    request
}

async fn bounded<T>(limit: Duration, call: impl Future<Output = T>) -> T {
    tokio::time::timeout(limit, call)
        .await
        .expect("fixture client deadline elapsed")
}

impl Client {
    pub(super) async fn connect(address: SocketAddrV4) -> Self {
        let endpoint = Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_timeout(RPC);
        Self(
            bounded(RPC, endpoint.connect())
                .await
                .expect("connect to loopback gRPC service"),
        )
    }

    pub(super) async fn put(&self, item: &Blob, limit: Duration) -> Result<Code, Status> {
        let mut client = ContentAddressableStorageClient::new(self.0.clone());
        let reply = bounded(
            limit,
            client.batch_update_blobs(request(
                BatchUpdateBlobsRequest {
                    requests: vec![batch_update_blobs_request::Request {
                        digest: Some(item.digest.clone()),
                        data: item.data.clone(),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                limit,
            )),
        )
        .await?
        .into_inner();
        let [row] = reply.responses.as_slice() else {
            panic!("expected one batch write result");
        };
        assert_eq!(row.digest.as_ref(), Some(&item.digest));
        Ok(Code::from_i32(
            row.status.as_ref().map_or(0, |status| status.code),
        ))
    }

    pub(super) async fn read(&self, items: &[&Blob]) -> Vec<Code> {
        let mut client = ContentAddressableStorageClient::new(self.0.clone());
        let reply = bounded(
            DIRECT_READ,
            client.batch_read_blobs(request(
                BatchReadBlobsRequest {
                    digests: items.iter().map(|item| item.digest.clone()).collect(),
                    ..Default::default()
                },
                DIRECT_READ,
            )),
        )
        .await
        .expect("read direct owner ledger")
        .into_inner();
        assert_eq!(reply.responses.len(), items.len());
        reply
            .responses
            .iter()
            .zip(items)
            .map(|(row, item)| {
                assert_eq!(row.digest.as_ref(), Some(&item.digest));
                assert_eq!(row.compressor, 0);
                let code = Code::from_i32(row.status.as_ref().map_or(0, |status| status.code));
                match code {
                    Code::Ok => assert_eq!(row.data.as_ref(), item.data, "{}", item.digest.hash),
                    Code::NotFound => assert!(row.data.is_empty()),
                    _ => panic!(
                        "unexpected direct owner status {code:?}: {}",
                        item.digest.hash
                    ),
                }
                code
            })
            .collect()
    }

    pub(super) async fn upload(&self, item: &Blob, name: &str) -> i64 {
        let mut client = ByteStreamClient::new(self.0.clone());
        // One complete application message; HTTP/2 handles framing and flow control.
        let body = tokio_stream::iter([WriteRequest {
            resource_name: name.into(),
            data: item.data.clone(),
            write_offset: 0,
            finish_write: true,
        }]);
        bounded(RPC, client.write(request(body, RPC)))
            .await
            .expect("degraded ByteStream write")
            .into_inner()
            .committed_size
    }

    pub(super) async fn publish(&self, key: &Digest, value: &ActionResult) -> ActionResult {
        let mut client = ActionCacheClient::new(self.0.clone());
        bounded(
            RPC,
            client.update_action_result(request(
                UpdateActionResultRequest {
                    action_digest: Some(key.clone()),
                    action_result: Some(value.clone()),
                    ..Default::default()
                },
                RPC,
            )),
        )
        .await
        .expect("publish degraded action")
        .into_inner()
    }

    pub(super) async fn action(&self, key: &Digest) -> ActionResult {
        let mut client = ActionCacheClient::new(self.0.clone());
        bounded(
            RPC,
            client.get_action_result(request(
                GetActionResultRequest {
                    action_digest: Some(key.clone()),
                    ..Default::default()
                },
                RPC,
            )),
        )
        .await
        .expect("read repaired action")
        .into_inner()
    }

    pub(super) async fn missing(&self, items: &[&Blob]) -> Vec<Digest> {
        let mut client = ContentAddressableStorageClient::new(self.0.clone());
        bounded(
            RPC,
            client.find_missing_blobs(request(
                FindMissingBlobsRequest {
                    blob_digests: items.iter().map(|item| item.digest.clone()).collect(),
                    ..Default::default()
                },
                RPC,
            )),
        )
        .await
        .expect("degraded presence request")
        .into_inner()
        .missing_blob_digests
    }

    pub(super) async fn upload_status(&self, name: &str) -> QueryWriteStatusResponse {
        let mut client = ByteStreamClient::new(self.0.clone());
        bounded(
            RPC,
            client.query_write_status(request(
                QueryWriteStatusRequest {
                    resource_name: name.into(),
                },
                RPC,
            )),
        )
        .await
        .expect("degraded upload status")
        .into_inner()
    }
}

use crate::wire::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest, batch_update_blobs_request,
    content_addressable_storage_client::ContentAddressableStorageClient,
};
use sha2::{Digest as _, Sha256};
use std::{net::SocketAddrV4, time::Duration};
use tonic::{
    Code, Request,
    transport::{Channel, Endpoint},
};

const RPC: Duration = Duration::from_secs(10);
const READ_PAGE: usize = 64;

pub(super) struct Blob {
    pub data: Vec<u8>,
    pub digest: Digest,
}

impl Blob {
    pub(super) fn new(data: impl Into<Vec<u8>>) -> Self {
        let data = data.into();
        let digest = Digest {
            hash: format!("{:x}", Sha256::digest(&data)),
            size_bytes: data.len().try_into().expect("fixture blob size"),
        };
        Self { data, digest }
    }
}

pub(super) struct Cas(ContentAddressableStorageClient<Channel>);

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}

impl Cas {
    pub(super) async fn connect(address: SocketAddrV4) -> Self {
        let endpoint = Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_timeout(RPC)
            .timeout(RPC);
        let channel = tokio::time::timeout(RPC, endpoint.connect())
            .await
            .expect("connect deadline")
            .expect("connect to fixture CAS");
        Self(ContentAddressableStorageClient::new(channel))
    }

    pub(super) async fn put(&self, blobs: &[&Blob]) {
        let mut client = self.0.clone();
        let reply = tokio::time::timeout(
            RPC,
            client.batch_update_blobs(request(BatchUpdateBlobsRequest {
                requests: blobs
                    .iter()
                    .map(|blob| batch_update_blobs_request::Request {
                        digest: Some(blob.digest.clone()),
                        data: blob.data.clone(),
                        ..Default::default()
                    })
                    .collect(),
                digest_function: 1,
                ..Default::default()
            })),
        )
        .await
        .expect("write deadline")
        .expect("write fixture objects")
        .into_inner();
        assert_eq!(reply.responses.len(), blobs.len());
        for (row, blob) in reply.responses.iter().zip(blobs) {
            assert_eq!(row.digest.as_ref(), Some(&blob.digest));
            assert_eq!(
                row.status.as_ref().map_or(0, |status| status.code),
                0,
                "{row:?}"
            );
        }
    }

    pub(super) async fn copies(&self, blobs: &[&Blob]) -> Vec<Code> {
        let mut client = self.0.clone();
        let mut codes = Vec::with_capacity(blobs.len());
        for page in blobs.chunks(READ_PAGE) {
            let reply = tokio::time::timeout(
                RPC,
                client.batch_read_blobs(request(BatchReadBlobsRequest {
                    digests: page.iter().map(|blob| blob.digest.clone()).collect(),
                    digest_function: 1,
                    ..Default::default()
                })),
            )
            .await
            .expect("read deadline")
            .expect("read fixture objects")
            .into_inner();
            assert_eq!(reply.responses.len(), page.len());
            for (row, blob) in reply.responses.iter().zip(page) {
                assert_eq!(row.digest.as_ref(), Some(&blob.digest));
                assert_eq!(row.compressor, 0);
                let code = Code::from_i32(row.status.as_ref().map_or(0, |status| status.code));
                let bytes = if code == Code::Ok {
                    blob.data.as_slice()
                } else {
                    &[]
                };
                assert_eq!(row.data.as_ref(), bytes, "{}", blob.digest.hash);
                codes.push(code);
            }
        }
        codes
    }
}

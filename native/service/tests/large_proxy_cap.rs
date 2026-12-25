//! The single-owner frontend advertises its own upload bound even when the
//! dedicated owner accepts larger uploads directly.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use sha2::{Digest, Sha256};
use std::{process::Command, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tokio_stream::StreamExt;
use tonic::{Code, Request, transport::Channel};
use wire::{
    build::bazel::remote::execution::v2 as api,
    google::bytestream::{
        QueryWriteStatusRequest, WriteRequest, byte_stream_client::ByteStreamClient,
    },
};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(5);
const PROXY_LIMIT: i64 = 16 << 20;
const OWNER_LIMIT: i64 = 128 << 20;
const BATCH_LIMIT: i64 = 3 << 20;

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(RPC);
    request
}

async fn connect(service: &Service) -> Channel {
    Channel::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_timeout(START)
        .connect()
        .await
        .expect("connect to fixture service")
}

async fn capabilities(channel: Channel) -> api::ServerCapabilities {
    api::capabilities_client::CapabilitiesClient::new(channel)
        .get_capabilities(request(api::GetCapabilitiesRequest::default()))
        .await
        .expect("get capabilities")
        .into_inner()
}

fn digest(data: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

fn upload_name(digest: &api::Digest) -> String {
    format!(
        "uploads/proxy-limit/blobs/{}/{}",
        digest.hash, digest.size_bytes
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_owner_does_not_raise_frontend_upload_capabilities() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let mut owner_command = root.owner(&dir, 0);
    owner_command
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_MAX_BYTES", (256 << 20).to_string());
    let mut owner = root
        .start(owner_command, START)
        .expect("start dedicated owner");
    let mut frontend_command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    frontend_command
        .env_clear()
        .args(["frontend", &owner.ready.address.port().to_string(), "0"]);
    let mut frontend = root
        .start(frontend_command, START)
        .expect("start standard frontend");

    let owner_channel = connect(&owner).await;
    let proxy_channel = connect(&frontend).await;
    let mut expected = capabilities(owner_channel.clone()).await;
    let owner_cache = expected
        .cache_capabilities
        .as_mut()
        .expect("owner CAS capabilities");
    assert_eq!(owner_cache.max_cas_blob_size_bytes, OWNER_LIMIT);
    assert_eq!(owner_cache.max_batch_total_size_bytes, BATCH_LIMIT);
    owner_cache.max_cas_blob_size_bytes = PROXY_LIMIT;
    assert_eq!(capabilities(proxy_channel.clone()).await, expected);

    let small_bytes = b"proxy write";
    let small = digest(small_bytes);
    let large = api::Digest {
        size_bytes: PROXY_LIMIT + 1,
        ..digest(b"unpublished")
    };
    let rejected_upload = upload_name(&large);
    let mut stream = ByteStreamClient::new(proxy_channel.clone());
    let first_frame = WriteRequest {
        resource_name: rejected_upload.clone(),
        data: vec![1],
        ..Default::default()
    };
    let held = tokio_stream::once(first_frame).chain(tokio_stream::pending());
    let error = timeout(RPC, stream.write(Request::new(held)))
        .await
        .expect("reject oversize before the streaming body ends")
        .unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    let error = ByteStreamClient::new(owner_channel.clone())
        .query_write_status(request(QueryWriteStatusRequest {
            resource_name: rejected_upload,
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::NotFound);

    let mut proxy_cas =
        api::content_addressable_storage_client::ContentAddressableStorageClient::new(
            proxy_channel,
        );
    let mut owner_cas =
        api::content_addressable_storage_client::ContentAddressableStorageClient::new(
            owner_channel,
        );
    let update = |digest, data| {
        request(api::BatchUpdateBlobsRequest {
            requests: vec![api::batch_update_blobs_request::Request {
                digest: Some(digest),
                data,
                ..Default::default()
            }],
            ..Default::default()
        })
    };
    let over_batch = api::Digest {
        size_bytes: BATCH_LIMIT + 1,
        ..large.clone()
    };
    let error = proxy_cas
        .batch_update_blobs(update(over_batch, vec![]))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(error.message(), "batch exceeds 3 MiB");
    let response = proxy_cas
        .batch_update_blobs(update(small.clone(), small_bytes.to_vec()))
        .await
        .unwrap()
        .into_inner();
    let [written] = response.responses.as_slice() else {
        panic!("expected one batch result")
    };
    assert_eq!(written.digest.as_ref(), Some(&small));
    assert_eq!(written.status.as_ref().unwrap().code, 0);

    let presence = || {
        request(api::FindMissingBlobsRequest {
            blob_digests: vec![small.clone(), large.clone(), digest(&[])],
            ..Default::default()
        })
    };
    let response = proxy_cas
        .find_missing_blobs(presence())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        response.missing_blob_digests.as_slice(),
        std::slice::from_ref(&large)
    );
    assert_eq!(
        owner_cas
            .find_missing_blobs(presence())
            .await
            .unwrap()
            .into_inner(),
        response
    );

    let streamed = b"another proxy write";
    let streamed_digest = digest(streamed);
    let streamed_upload = upload_name(&streamed_digest);
    let reply = stream
        .write(request(tokio_stream::once(WriteRequest {
            resource_name: streamed_upload.clone(),
            data: streamed.to_vec(),
            finish_write: true,
            ..Default::default()
        })))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.committed_size, streamed_digest.size_bytes);
    let reply = stream
        .query_write_status(request(QueryWriteStatusRequest {
            resource_name: streamed_upload,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        (reply.committed_size, reply.complete),
        (streamed_digest.size_bytes, true)
    );

    drop((proxy_cas, owner_cas, stream));
    for service in [&mut frontend, &mut owner] {
        let exit = service.terminate(START).expect("stop fixture service");
        assert!(exit.status.success(), "{exit:?}");
    }
}

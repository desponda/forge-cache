//! Process-level durability checks with a private filesystem fixture.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;

#[path = "durable_append_faults/crash.rs"]
mod crash;
#[path = "durable_append_faults/fsize.rs"]
mod fsize;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use sha2::{Digest as _, Sha256};
use std::{net::SocketAddrV4, path::Path, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{Code, Request, Status, transport::Channel};
use wire::build::bazel::remote::execution::v2 as api;

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(10);
const STOP: Duration = Duration::from_secs(5);
const SHA256: i32 = api::digest_function::Value::Sha256 as i32;

// A connection reset or broken pipe after the forced process exit can
// arrive before the server sends a status. Tonic wraps a local transport
// failure in UNKNOWN. A server-supplied UNKNOWN has no local source.
fn disconnected(status: &Status) -> bool {
    use std::error::Error;
    if status.code() != Code::Unknown {
        return status.code() == Code::Unavailable;
    }
    let Some(source) = status.source() else {
        return false;
    };
    // After the headers arrive, a killed owner can interrupt the body
    // directly in Hyper. h2 exposes its I/O cause through get_io(), not
    // Error::source(). Never infer a disconnect from wire status text.
    source.is::<tonic::transport::Error>()
        || source
            .downcast_ref::<hyper::Error>()
            .and_then(Error::source)
            .and_then(|cause| cause.downcast_ref::<h2::Error>())
            .and_then(h2::Error::get_io)
            .is_some_and(|io| {
                matches!(
                    io.kind(),
                    std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
                )
            })
}

#[test]
fn a_wire_unknown_is_not_a_disconnected_client() {
    assert!(!disconnected(&Status::unknown("transport error")));
    let mut error = Status::unknown("h2 protocol error: error reading a body from connection");
    assert!(!disconnected(&error));
    error.set_source(std::sync::Arc::new(h2::Error::from(
        h2::Reason::INTERNAL_ERROR,
    )));
    assert!(!disconnected(&error));
    assert!(!disconnected(&Status::data_loss("broken pipe")));
}

struct Blob {
    digest: api::Digest,
    data: Vec<u8>,
}

impl Blob {
    fn new(data: Vec<u8>) -> Self {
        let digest = api::Digest {
            hash: format!("{:x}", Sha256::digest(&data)),
            size_bytes: data.len() as i64,
        };
        Self { digest, data }
    }
}

#[derive(Clone)]
struct Client(Channel);

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}

impl Client {
    async fn connect(address: SocketAddrV4) -> Self {
        Self(
            timeout(
                RPC,
                Channel::from_shared(format!("http://{address}"))
                    .unwrap()
                    .connect(),
            )
            .await
            .expect("fixture connection deadline")
            .expect("connect to loopback owner"),
        )
    }

    async fn put(&self, blobs: &[&Blob], expected: Code) -> Result<(), Status> {
        let mut cas = api::content_addressable_storage_client::ContentAddressableStorageClient::new(
            self.0.clone(),
        );
        let response = timeout(
            RPC,
            cas.batch_update_blobs(request(api::BatchUpdateBlobsRequest {
                digest_function: SHA256,
                requests: blobs
                    .iter()
                    .map(|blob| api::batch_update_blobs_request::Request {
                        digest: Some(blob.digest.clone()),
                        data: blob.data.clone(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })),
        )
        .await
        .expect("batch update deadline")?
        .into_inner();
        assert_eq!(response.responses.len(), blobs.len());
        for (reply, blob) in response.responses.iter().zip(blobs) {
            assert_eq!(reply.digest.as_ref(), Some(&blob.digest));
            assert_eq!(
                item_status(reply.status.as_ref()),
                expected as i32,
                "{reply:?}"
            );
        }
        Ok(())
    }

    async fn observed(&self, blobs: &[&Blob]) -> Vec<bool> {
        let mut cas = api::content_addressable_storage_client::ContentAddressableStorageClient::new(
            self.0.clone(),
        );
        let digests = || blobs.iter().map(|blob| blob.digest.clone()).collect();
        let missing = timeout(
            RPC,
            cas.find_missing_blobs(request(api::FindMissingBlobsRequest {
                digest_function: SHA256,
                blob_digests: digests(),
                ..Default::default()
            })),
        )
        .await
        .expect("presence deadline")
        .expect("find missing blobs")
        .into_inner();
        let response = timeout(
            RPC,
            cas.batch_read_blobs(request(api::BatchReadBlobsRequest {
                digest_function: SHA256,
                digests: digests(),
                ..Default::default()
            })),
        )
        .await
        .expect("batch read deadline")
        .expect("read exact fixture bytes")
        .into_inner();
        assert_eq!(response.responses.len(), blobs.len());
        let mut not_found = Vec::new();
        let present = response
            .responses
            .into_iter()
            .zip(blobs)
            .map(|(reply, blob)| {
                assert_eq!(reply.digest.as_ref(), Some(&blob.digest));
                assert_eq!(reply.compressor, api::compressor::Value::Identity as i32);
                match item_status(reply.status.as_ref()) {
                    status if status == Code::NotFound as i32 => {
                        assert!(reply.data.is_empty());
                        not_found.push(blob.digest.clone());
                        false
                    }
                    status => {
                        assert_eq!(status, Code::Ok as i32, "{reply:?}");
                        assert_eq!(reply.data.as_ref(), blob.data);
                        true
                    }
                }
            })
            .collect();
        assert_eq!(missing.missing_blob_digests, not_found);
        present
    }

    async fn verify(&self, hits: &[&Blob], misses: &[&Blob]) {
        let blobs = [hits, misses].concat();
        let expected = [&vec![true; hits.len()][..], &vec![false; misses.len()][..]].concat();
        assert_eq!(self.observed(&blobs).await, expected);
    }

    async fn group(&self, blobs: &[&Blob], expected: Option<bool>) -> bool {
        let observed = self.observed(blobs).await;
        let first = observed[0];
        assert!(
            observed.iter().all(|&item| item == first),
            "partially published CAS group"
        );
        if let Some(expected) = expected {
            assert_eq!(
                first, expected,
                "group differed from the acknowledged ledger"
            );
        }
        first
    }

    async fn update_action(&self, key: &Blob, output: &Blob, code: i32) -> Result<i32, Status> {
        let mut actions = api::action_cache_client::ActionCacheClient::new(self.0.clone());
        Ok(timeout(
            RPC,
            actions.update_action_result(request(api::UpdateActionResultRequest {
                digest_function: SHA256,
                action_digest: Some(key.digest.clone()),
                action_result: Some(api::ActionResult {
                    exit_code: code,
                    stdout_digest: Some(output.digest.clone()),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .await
        .expect("action update deadline")?
        .into_inner()
        .exit_code)
    }

    async fn verify_action(&self, key: &Blob, output: &Blob, code: i32) {
        let mut actions = api::action_cache_client::ActionCacheClient::new(self.0.clone());
        let result = timeout(
            RPC,
            actions.get_action_result(request(api::GetActionResultRequest {
                digest_function: SHA256,
                action_digest: Some(key.digest.clone()),
                ..Default::default()
            })),
        )
        .await
        .expect("action lookup deadline")
        .expect("read previous action revision")
        .into_inner();
        assert_eq!(result.exit_code, code);
        assert_eq!(result.stdout_digest.as_ref(), Some(&output.digest));
    }
}

fn item_status(status: Option<&wire::google::rpc::Status>) -> i32 {
    status.map_or(Code::Ok as i32, |status| status.code)
}

async fn owner(root: &TestRoot, dir: &Path) -> (Service, Client) {
    let service = root.start(root.owner(dir, 0), START).expect("start owner");
    let client = Client::connect(service.ready.address).await;
    (service, client)
}

fn stop(mut service: Service) {
    let exit = service.terminate(STOP).expect("stop owner");
    assert!(exit.status.success(), "{exit:?}");
}

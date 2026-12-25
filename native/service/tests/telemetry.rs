#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
// The existing process supervisors each import their fixture directory type.
#![allow(clippy::duplicate_mod)]
//! Reconcile real operator telemetry with independent wire and storage fixtures.

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;
#[path = "support/growth_process.rs"]
#[allow(dead_code)]
mod growth_process;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[path = "telemetry/http.rs"]
mod http;
#[path = "telemetry/mirror.rs"]
mod mirror;
#[path = "telemetry/ram.rs"]
mod ram;

use rustix::process::{Pid, PidfdFlags, pidfd_open};
use sha2::{Digest as _, Sha256};
use std::{fs, net::SocketAddrV4, os::fd::OwnedFd, path::Path, process::Command, time::Duration};
use tokio::time::timeout;
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2::{
        self as api, content_addressable_storage_client::ContentAddressableStorageClient,
    },
    google::bytestream::{ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient},
};

const RPC: Duration = Duration::from_secs(12);
const START: Duration = Duration::from_secs(10);
const EXIT: Duration = Duration::from_secs(5);
const FRAME: usize = 65_536;

// The shell writes its own PID and then execs the service. Both existing
// supervisors therefore retain ownership of the same direct child.
fn command_recording_pid(path: &Path) -> Command {
    let mut command = Command::new("/bin/sh");
    command
        .env_clear()
        .args([
            "-c",
            r#"printf '%s\n' "$$" > "$1"; shift; exec "$@""#,
            "telemetry-service",
        ])
        .arg(path)
        .arg(env!("CARGO_BIN_EXE_forge-service"));
    command
}

fn owned_pid(path: &Path) -> (i32, OwnedFd) {
    let id = fs::read_to_string(path).unwrap().trim().parse().unwrap();
    let file = pidfd_open(Pid::from_raw(id).unwrap(), PidfdFlags::empty()).unwrap();
    (id, file)
}

struct Blob {
    bytes: Vec<u8>,
    digest: api::Digest,
}

impl Blob {
    fn new(bytes: impl Into<Vec<u8>>) -> Self {
        let bytes = bytes.into();
        let digest = api::Digest {
            hash: format!("{:x}", Sha256::digest(&bytes)),
            size_bytes: bytes.len() as i64,
        };
        Self { bytes, digest }
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes)
    }
}

#[derive(Clone)]
struct Client(Channel);

impl Client {
    async fn connect(address: SocketAddrV4) -> Self {
        let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
        Self(
            timeout(EXIT, endpoint.connect())
                .await
                .expect("connect deadline")
                .unwrap(),
        )
    }

    async fn put(&self, items: &[(&Blob, &[u8], Code)]) {
        let mut cas = ContentAddressableStorageClient::new(self.0.clone());
        let replies = timeout(
            RPC,
            cas.batch_update_blobs(api::BatchUpdateBlobsRequest {
                digest_function: 1,
                requests: items
                    .iter()
                    .map(
                        |(blob, bytes, _)| api::batch_update_blobs_request::Request {
                            digest: Some(blob.digest.clone()),
                            data: bytes.to_vec(),
                            ..Default::default()
                        },
                    )
                    .collect(),
                ..Default::default()
            }),
        )
        .await
        .expect("batch update deadline")
        .unwrap()
        .into_inner()
        .responses;
        assert_eq!(replies.len(), items.len());
        for (reply, (blob, _, code)) in replies.iter().zip(items) {
            assert_eq!(reply.digest.as_ref(), Some(&blob.digest));
            assert_eq!(reply.status.as_ref().map_or(0, |s| s.code), *code as i32);
        }
    }

    async fn verify(&self, items: &[&Blob]) {
        let mut cas = ContentAddressableStorageClient::new(self.0.clone());
        let replies = timeout(
            RPC,
            cas.batch_read_blobs(api::BatchReadBlobsRequest {
                digest_function: 1,
                digests: items.iter().map(|blob| blob.digest.clone()).collect(),
                ..Default::default()
            }),
        )
        .await
        .expect("batch read deadline")
        .unwrap()
        .into_inner()
        .responses;
        assert_eq!(replies.len(), items.len());
        for (reply, blob) in replies.iter().zip(items) {
            assert_eq!(reply.digest.as_ref(), Some(&blob.digest));
            assert_eq!(reply.status.as_ref().map_or(0, |s| s.code), 0);
            assert_eq!(reply.compressor, 0);
            assert_eq!(reply.data.as_ref(), blob.bytes);
        }
    }

    async fn write(&self, blob: &Blob) {
        let mut stream = ByteStreamClient::new(self.0.clone());
        let reply = timeout(
            RPC,
            stream.write(tokio_stream::iter([WriteRequest {
                resource_name: format!("uploads/mirror-metrics/{}", blob.resource()),
                data: blob.bytes.clone(),
                finish_write: true,
                ..Default::default()
            }])),
        )
        .await
        .expect("stream write deadline")
        .unwrap()
        .into_inner();
        assert_eq!(reply.committed_size, blob.digest.size_bytes);
    }

    async fn read(
        &self,
        resource: String,
        limit: usize,
        expected: &[u8],
        deadline: Duration,
    ) -> Code {
        let mut client = ByteStreamClient::new(self.0.clone());
        let mut request = Request::new(ReadRequest {
            resource_name: resource,
            read_limit: limit as i64,
            ..Default::default()
        });
        request.set_timeout(deadline);
        let result = timeout(deadline, async {
            let mut stream = client.read(request).await?.into_inner();
            let mut offset = 0;
            loop {
                match stream.message().await {
                    Ok(Some(frame)) => {
                        assert!(!frame.data.is_empty() && frame.data.len() <= FRAME);
                        let end = offset + frame.data.len();
                        assert_eq!(Some(frame.data.as_ref()), expected.get(offset..end));
                        offset = end;
                    }
                    Ok(None) => {
                        assert_eq!(offset, expected.len());
                        return Ok::<_, Status>(());
                    }
                    Err(status) => {
                        assert_eq!(offset, 0, "failed read exposed payload frames");
                        return Err(status);
                    }
                }
            }
        })
        .await
        .expect("complete stream deadline");
        result.map_or_else(|status| status.code(), |()| Code::Ok)
    }
}

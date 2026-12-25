#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

//! Real single-owner frontend wire contract on synthetic loopback fixtures.

#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[path = "frontend_contract/frames.rs"]
mod frames;
#[path = "frontend_contract/owner.rs"]
mod owner;
#[path = "frontend_contract/pressure.rs"]
mod pressure;
#[path = "frontend_contract/scripted.rs"]
mod scripted;

use sha2::{Digest as _, Sha256};
use std::{
    fs,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    os::unix::process::ExitStatusExt,
    path::Path,
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{net::TcpListener, time::timeout};
use tonic::{
    Request, Status,
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2::{
        self as api, action_cache_client::ActionCacheClient as Action,
        capabilities_client::CapabilitiesClient as Capabilities,
        content_addressable_storage_client::ContentAddressableStorageClient as Cas,
    },
    google::bytestream::{
        ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient as Stream,
    },
};

const RPC: Duration = Duration::from_secs(5);
const START: Duration = Duration::from_secs(10);
const STOP: Duration = Duration::from_secs(3);
const FRAME: usize = 65_536;
const READ_PATH: &str = "/google.bytestream.ByteStream/Read";
const WRITE_PATH: &str = "/google.bytestream.ByteStream/Write";
const PUT_PATH: &str =
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs";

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

    fn large() -> Self {
        let mut bytes = vec![1; FRAME];
        bytes.resize(2 * FRAME, 2);
        bytes.extend_from_slice(b"end");
        Self::new(bytes)
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes)
    }

    fn upload(&self, id: &str) -> String {
        format!("uploads/{id}/{}", self.resource())
    }

    fn read(&self, offset: i64, limit: i64) -> ReadRequest {
        ReadRequest {
            resource_name: self.resource(),
            read_offset: offset,
            read_limit: limit,
        }
    }

    fn put(&self) -> api::batch_update_blobs_request::Request {
        api::batch_update_blobs_request::Request {
            digest: Some(self.digest.clone()),
            data: self.bytes.clone(),
            ..Default::default()
        }
    }
}

fn service(root: &TestRoot, cwd: &Path, args: &[&str]) -> Service {
    // TestRoot sets the supervisor working directory itself. The shell
    // enters the case-specific directory, then execs the same supervised child.
    let mut command = Command::new("/bin/sh");
    command
        .env_clear()
        .args([
            "-c",
            r#"cd "$1" && shift && exec "$@""#,
            "frontend-contract",
        ])
        .arg(cwd)
        .arg(env!("CARGO_BIN_EXE_forge-service"));
    if args[0] == "frontend" {
        command.env("FORGE_SHARE_READS", "1");
    }
    command.args(args);
    let service = root
        .start(command, START)
        .expect("start real forge-service");
    assert!(service.ready.inventory.is_none());
    service
}

fn frontend(root: &TestRoot, work: &Path, port: u16) -> Service {
    service(root, work, &["frontend", &port.to_string(), "0"])
}

fn storage(root: &TestRoot, dir: &Path, port: u16) -> Service {
    service(root, dir, &[dir.to_str().unwrap(), &port.to_string()])
}

fn stop(mut service: Service) {
    let exit = service.terminate(STOP).expect("service graceful exit");
    assert!(
        exit.status.success() || exit.status.signal() == Some(15),
        "{exit:?}"
    );
}

async fn listen() -> (TcpListener, SocketAddrV4) {
    let listener = timeout(STOP, TcpListener::bind((Ipv4Addr::LOCALHOST, 0)))
        .await
        .expect("fixture listen deadline")
        .unwrap();
    let SocketAddr::V4(address) = listener.local_addr().unwrap() else {
        unreachable!()
    };
    (listener, address)
}

async fn connect(address: SocketAddrV4) -> Channel {
    timeout(
        RPC,
        Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect(),
    )
    .await
    .expect("client connection deadline")
    .unwrap()
}

fn request<T>(value: T) -> Request<T> {
    let mut request = Request::new(value);
    request.set_timeout(RPC);
    request
}

async fn rpc<T>(
    call: impl Future<Output = Result<tonic::Response<T>, Status>>,
) -> Result<T, Status> {
    timeout(RPC, call)
        .await
        .expect("gRPC deadline")
        .map(tonic::Response::into_inner)
}

async fn read_exact(channel: &Channel, read: ReadRequest, expected: &[u8]) -> Result<(), Status> {
    timeout(RPC, async {
        let mut stream = Stream::new(channel.clone())
            .read(request(read))
            .await?
            .into_inner();
        let mut checked = 0;
        while let Some(frame) = stream.message().await? {
            let end = checked + frame.data.len();
            assert!(!frame.data.is_empty() && frame.data.len() <= FRAME);
            assert_eq!(expected.get(checked..end), Some(frame.data.as_ref()));
            checked = end;
        }
        assert_eq!(checked, expected.len());
        Ok(())
    })
    .await
    .expect("ByteStream Read deadline")
}

async fn upload(channel: &Channel, item: &Blob, id: &str, trailing: bool) -> Result<(), Status> {
    let mut parts = vec![
        WriteRequest {
            resource_name: item.upload(id),
            data: item.bytes[..1].to_vec(),
            ..Default::default()
        },
        WriteRequest {
            write_offset: 1,
            data: item.bytes[1..].to_vec(),
            finish_write: true,
            ..Default::default()
        },
    ];
    if trailing {
        parts.push(WriteRequest {
            write_offset: item.digest.size_bytes,
            finish_write: true,
            ..Default::default()
        });
    }
    let response =
        rpc(Stream::new(channel.clone()).write(request(tokio_stream::iter(parts)))).await?;
    assert_eq!(response.committed_size, item.digest.size_bytes);
    Ok(())
}

fn empty_work(work: &Path) {
    assert!(
        fs::read_dir(work).unwrap().next().is_none(),
        "frontend wrote to its stateless working directory"
    );
}

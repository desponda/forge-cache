#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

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
#[allow(dead_code)]
mod http;
#[path = "ram_admission/real.rs"]
mod real;
#[path = "ram_admission/scripted.rs"]
mod scripted;
#[path = "ram_admission/stall.rs"]
mod stall;

use sha2::{Digest as _, Sha256};
use std::{net::SocketAddrV4, os::unix::process::ExitStatusExt, process::Command, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2 as api,
    google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient},
};

const FRAME: usize = 65_536;
const RAM: usize = 2 << 20;
const START: Duration = Duration::from_secs(10);
const STOP: Duration = Duration::from_secs(3);
const READ: Duration = Duration::from_secs(8);
const ADMISSION_READ: Duration = Duration::from_secs(5);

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

    fn request(&self, offset: i64, limit: i64) -> ReadRequest {
        ReadRequest {
            resource_name: format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes),
            read_offset: offset,
            read_limit: limit,
        }
    }
}

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear();
    command
}

fn frontend(root: &TestRoot, port: u16, budget: Option<usize>, policy: Option<&str>) -> Service {
    let mut command = command();
    command.args(["frontend", &port.to_string(), "0"]);
    if let Some(bytes) = budget {
        command.env("FORGE_FRONTEND_RAM_BYTES", bytes.to_string());
    }
    if let Some(policy) = policy {
        command.env("FORGE_FRONTEND_RAM_ADMISSION", policy);
    }
    root.start(command, START).unwrap()
}

fn stop(mut service: Service) {
    let exit = service.terminate(STOP).unwrap();
    assert!(
        exit.status.success() || exit.status.signal() == Some(15),
        "{exit:?}"
    );
}

async fn connect(address: SocketAddrV4) -> Channel {
    timeout(
        ADMISSION_READ,
        Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect(),
    )
    .await
    .expect("gRPC connect deadline")
    .unwrap()
}

async fn read(channel: &Channel, request: ReadRequest, expected: &[u8], limit: Duration) -> Code {
    let result = timeout(limit, async {
        let mut request = Request::new(request);
        request.set_timeout(limit);
        let mut stream = ByteStreamClient::new(channel.clone())
            .read(request)
            .await?
            .into_inner();
        let mut bytes = 0;
        loop {
            match stream.message().await {
                Ok(Some(frame)) => {
                    assert!(!frame.data.is_empty() && frame.data.len() <= FRAME);
                    let end = bytes + frame.data.len();
                    assert_eq!(expected.get(bytes..end), Some(frame.data.as_ref()));
                    bytes = end;
                }
                Ok(None) => {
                    assert_eq!(bytes, expected.len());
                    return Ok(());
                }
                Err(status) => {
                    assert_eq!(bytes, 0, "failed read exposed payload");
                    return Err(status);
                }
            }
        }
    })
    .await
    .expect("complete ByteStream deadline");
    result.map_or_else(|status: Status| status.code(), |()| Code::Ok)
}

async fn exact(channel: &Channel, blob: &Blob, offset: usize, length: usize, limit: Duration) {
    let end = if length == 0 {
        blob.bytes.len()
    } else {
        offset + length
    };
    assert_eq!(
        read(
            channel,
            blob.request(offset as i64, length as i64),
            &blob.bytes[offset..end],
            limit
        )
        .await,
        Code::Ok
    );
}

#[test]
fn invalid_ram_settings_exit_before_listening() {
    let root = TestRoot::new().unwrap();
    for (key, value, deadline) in [
        ("FORGE_FRONTEND_RAM_BYTES", "-1", STOP),
        ("FORGE_FRONTEND_RAM_BYTES", "bad", STOP),
        ("FORGE_FRONTEND_RAM_BYTES", "268435457", STOP),
        (
            "FORGE_FRONTEND_RAM_ADMISSION",
            "unsupported",
            ADMISSION_READ,
        ),
    ] {
        let mut command = command();
        command.args(["frontend", "1", "0"]).env(key, value);
        let Err(error) = root.start(command, deadline) else {
            panic!("{key}={value} acquired a listener");
        };
        let exit = error
            .exit
            .expect("invalid configuration must exit promptly");
        assert_eq!(exit.status.code(), Some(1), "{key}={value}: {exit:?}");
        assert!(exit.stdout.is_empty(), "{exit:?}");
        if key == "FORGE_FRONTEND_RAM_ADMISSION" {
            assert!(
                exit.stderr
                    .contains("FORGE_FRONTEND_RAM_ADMISSION must be first-hit or second-hit"),
                "{exit:?}"
            );
        }
    }
}

#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
//! Loopback parity for the historical native owner retention driver.
//!
//! Four policy/transport combinations preserve the deciding read before
//! pressure. Mixed batches check every per-item reply and exact live counters.
//! Separate fixtures cover action charges, two frontends in each singleton
//! read sharing mode, and a failed victim verification with independently
//! observed segment bytes and process exit.

#[path = "telemetry/http.rs"]
#[allow(dead_code)]
mod http;
#[path = "../examples/forge-verify/operator/rpc.rs"]
#[allow(dead_code)]
mod rpc;
#[path = "retention_contract/scenarios.rs"]
mod scenarios;
#[allow(dead_code)]
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use rpc::{Blob, Client, rpc_deadline};
use std::{fs::File, io::Read, path::Path, process::Command, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{Code, Request, Status, transport::Channel};
use wire::google::bytestream::{ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Stream = ByteStreamClient<Channel>;
const BLOCK: usize = 4096;
const START: Duration = Duration::from_secs(10);
const STREAM: Duration = Duration::from_secs(10);
const STOP: Duration = Duration::from_secs(3);
const FENCE: Duration = Duration::from_secs(5);

fn blobs() -> [Blob; 5] {
    [1, 2, 3, 4, 5].map(|byte| Blob::new(vec![byte; BLOCK]))
}

fn owner_command(
    root: &TestRoot,
    dir: &Path,
    policy: Option<&str>,
    capacity: usize,
    metrics: bool,
) -> Command {
    let mut command = root.owner(dir, 0);
    command
        .env("FORGE_MAX_BYTES", capacity.to_string())
        .env("FORGE_MAX_OBJECTS", "16")
        .env("FORGE_MAX_PARTS", "16");
    if let Some(policy) = policy {
        command.env("FORGE_RETENTION", policy);
    }
    if metrics {
        command.env("FORGE_INVENTORY_PORT", "0");
    }
    command
}

async fn start(root: &TestRoot, command: Command, metrics: bool) -> (Service, Client) {
    let service = root.start(command, START).expect("start retention fixture");
    assert_eq!(service.ready.inventory.is_some(), metrics);
    let client = Client::connect(&service).await.expect("connect to fixture");
    (service, client)
}

fn frontend(owner: &Service, share_reads: bool) -> Command {
    // Frontends take an upstream owner port and an ephemeral listen port.
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("FORGE_SHARE_READS", if share_reads { "1" } else { "0" })
        .args(["frontend", &owner.ready.address.port().to_string(), "0"]);
    command
}

async fn stop(mut service: Service, client: Client) {
    drop(client);
    // The single-thread runtime must drive HTTP/2 shutdown while the
    // synchronous child waiter observes the exit and drains its pipes.
    let exit = tokio::task::spawn_blocking(move || service.terminate(STOP))
        .await
        .expect("join retention fixture waiter")
        .expect("stop retention fixture");
    assert!(exit.status.success(), "{exit:?}");
}

fn segment(dir: &Path, expected: &[&Blob]) {
    let expected: Vec<_> = expected
        .iter()
        .flat_map(|item| item.bytes.iter().copied())
        .collect();
    let mut actual = Vec::new();
    File::open(dir.join("payload.v1.seg"))
        .unwrap()
        .take((expected.len() + 1) as u64)
        .read_to_end(&mut actual)
        .unwrap();
    assert_eq!(actual.len(), expected.len(), "segment length");
    assert!(
        actual == expected,
        "segment content differs from the fixed extent order"
    );
}

async fn batch(client: &Client, items: &[(&Blob, Code)]) {
    let blobs: Vec<_> = items.iter().map(|(blob, _)| *blob).collect();
    let responses = client.batch(&blobs).await.unwrap();
    assert_eq!(responses.len(), items.len());
    for (response, (blob, code)) in responses.iter().zip(items) {
        assert_eq!(response.digest.as_ref(), Some(&blob.digest));
        assert_eq!(
            response.status.as_ref().map_or(0, |status| status.code),
            *code as i32
        );
    }
}

async fn stream(service: &Service) -> Stream {
    timeout(
        STREAM,
        Stream::connect(format!("http://{}", service.ready.address)),
    )
    .await
    .expect("ByteStream connect deadline")
    .unwrap()
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(STREAM);
    request
}

async fn stream_read(stream: &mut Stream, blob: &Blob) -> std::result::Result<(), Status> {
    rpc_deadline(STREAM, async {
        let mut body = stream
            .read(request(ReadRequest {
                resource_name: format!("blobs/{}/{}", blob.digest.hash, blob.digest.size_bytes),
                ..Default::default()
            }))
            .await?
            .into_inner();
        let mut remaining = blob.bytes.as_slice();
        while let Some(frame) = body.message().await? {
            assert!(!frame.data.is_empty(), "empty ByteStream frame");
            remaining = remaining
                .strip_prefix(frame.data.as_ref())
                .expect("incorrect ByteStream bytes");
        }
        assert!(remaining.is_empty(), "short ByteStream response");
        Ok(())
    })
    .await
}

async fn stream_write(stream: &mut Stream, blob: &Blob) -> std::result::Result<(), Status> {
    let reply = rpc_deadline(
        STREAM,
        stream.write(request(tokio_stream::once(WriteRequest {
            resource_name: blob.upload_name("retention-contract"),
            finish_write: true,
            data: blob.bytes.clone(),
            ..Default::default()
        }))),
    )
    .await?
    .into_inner();
    assert_eq!(reply.committed_size, blob.digest.size_bytes);
    Ok(())
}

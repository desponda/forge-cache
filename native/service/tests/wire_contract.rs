#![cfg(target_os = "linux")]
//! Cross-process REAPI and ByteStream checks using a handwritten wire client.
// Other integration targets use the router and graceful-shutdown helpers.
#[path = "wire_contract/reopen.rs"]
mod reopen;
#[allow(dead_code)]
mod support;

use prost::{
    Message,
    bytes::{Buf, BufMut},
    encoding::{WireType, encode_key, encode_varint},
};
use std::{
    fs, future::Future, net::SocketAddr, os::unix::process::ExitStatusExt, path::Path,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    sync::oneshot,
    task::JoinSet,
    time::{Instant, sleep, sleep_until, timeout},
};
use tokio_stream::{Stream, StreamExt};
use tonic::{
    Code, Request, Status, Streaming,
    client::Grpc,
    codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder},
    codegen::http::uri::PathAndQuery,
    transport::{Channel, Endpoint},
};

const RPC_TIMEOUT: Duration = Duration::from_secs(4);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(10);
const SIGKILL: i32 = 9;
const ABC: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
const HELLO: &str = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824";
const ABCDEF: &str = "bef57ec7f53a6d40beb640a780a639c83bc29ac8a9816f1fc6c5c6dcd93c4721";
const EMPTY: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const X: &str = "2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881";
const Z: &str = "594e519ae499312b29433b7dd8a97ff068defcba9755b6d5d00e84c524d67b06";

const BATCH_UPDATE: &str =
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs";
const BATCH_READ: &str =
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";
const FIND_MISSING: &str =
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs";
const GET_ACTION: &str = "/build.bazel.remote.execution.v2.ActionCache/GetActionResult";
const UPDATE_ACTION: &str = "/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult";
const STREAM_READ: &str = "/google.bytestream.ByteStream/Read";
const STREAM_WRITE: &str = "/google.bytestream.ByteStream/Write";
const QUERY_WRITE: &str = "/google.bytestream.ByteStream/QueryWriteStatus";

async fn start_owner(root: &TestRoot, dir: &Path, max_objects: u64) -> (Service, WireClient) {
    let mut command = root.owner(dir, 0);
    command.env("FORGE_MAX_OBJECTS", max_objects.to_string());
    let service = root
        .start(command, STARTUP_TIMEOUT)
        .expect("start forge-service");
    assert!(service.ready.inventory.is_none());
    let client = WireClient::connect(service.ready.address.into(), None).await;
    (service, client)
}

fn crash(service: &mut Service) {
    let exit = service
        .crash(RPC_TIMEOUT)
        .expect("reap killed forge-service");
    assert_eq!(exit.status.signal(), Some(SIGKILL), "{exit:?}");
}

// Tonic handles HTTP/2 framing and trailers. This codec forwards protobuf
// bytes verbatim, so there is no shared generated client or request schema.
struct RawProtobuf;

impl Codec for RawProtobuf {
    type Encode = Vec<u8>;
    type Decode = Vec<u8>;
    type Encoder = Self;
    type Decoder = Self;

    fn encoder(&mut self) -> Self {
        Self
    }
    fn decoder(&mut self) -> Self {
        Self
    }
}

impl Encoder for RawProtobuf {
    type Item = Vec<u8>;
    type Error = Status;

    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        dst.put_slice(&item);
        Ok(())
    }
}

impl Decoder for RawProtobuf {
    type Item = Vec<u8>;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Status> {
        let mut message = vec![0; src.remaining()];
        src.copy_to_slice(&mut message);
        Ok(Some(message))
    }
}

#[derive(Clone)]
struct WireClient {
    grpc: Grpc<Channel>,
    address: SocketAddr,
}

async fn bounded<T>(call: impl Future<Output = Result<T, Status>>) -> Result<T, Status> {
    timeout(RPC_TIMEOUT, call)
        .await
        .expect("wire fixture RPC timed out")
}

fn request<T>(body: T) -> Request<T> {
    timed_request(body, RPC_TIMEOUT)
}

fn timed_request<T>(body: T, deadline: Duration) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(deadline);
    request
}

impl WireClient {
    async fn connect(address: SocketAddr, stream_window: Option<u32>) -> Self {
        let endpoint = Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_timeout(RPC_TIMEOUT);
        let endpoint = if let Some(window) = stream_window {
            endpoint
                .initial_stream_window_size(window)
                .http2_adaptive_window(false)
        } else {
            endpoint
        };
        let channel = timeout(RPC_TIMEOUT, endpoint.connect())
            .await
            .expect("fixture connection timed out")
            .expect("connect to forge-service");
        Self {
            grpc: Grpc::new(channel).max_decoding_message_size(64 << 10),
            address,
        }
    }

    async fn unary(&mut self, path: &'static str, body: Vec<u8>) -> Result<Vec<u8>, Status> {
        self.unary_with_deadline(path, body, RPC_TIMEOUT).await
    }

    async fn unary_with_deadline(
        &mut self,
        path: &'static str,
        body: Vec<u8>,
        limit: Duration,
    ) -> Result<Vec<u8>, Status> {
        timeout(limit, async {
            self.grpc
                .ready()
                .await
                .expect("native service channel ready");
            let reply = self
                .grpc
                .unary(
                    timed_request(body, limit),
                    PathAndQuery::from_static(path),
                    RawProtobuf,
                )
                .await?;
            Ok(reply.into_inner())
        })
        .await
        .expect("wire fixture RPC timed out")
    }

    async fn write(&mut self, frames: Vec<Vec<u8>>) -> Result<Vec<u8>, Status> {
        bounded(self.write_request(request(tokio_stream::iter(frames)))).await
    }

    async fn write_request(
        &mut self,
        request: Request<impl Stream<Item = Vec<u8>> + Send + 'static>,
    ) -> Result<Vec<u8>, Status> {
        self.grpc
            .ready()
            .await
            .expect("native service channel ready");
        Ok(self
            .grpc
            .client_streaming(
                request,
                PathAndQuery::from_static(STREAM_WRITE),
                RawProtobuf,
            )
            .await?
            .into_inner())
    }

    async fn read_response(
        &mut self,
        request: Request<Vec<u8>>,
    ) -> Result<Streaming<Vec<u8>>, Status> {
        self.grpc
            .ready()
            .await
            .expect("native service channel ready");
        Ok(self
            .grpc
            .server_streaming(request, PathAndQuery::from_static(STREAM_READ), RawProtobuf)
            .await?
            .into_inner())
    }

    async fn read(&mut self, name: &str, offset: i64, limit: i64) -> Result<Vec<Vec<u8>>, Status> {
        bounded(async {
            let mut stream = self
                .read_response(request(read_request(name, offset, limit)))
                .await?;
            let mut frames = Vec::new();
            loop {
                match stream.message().await {
                    Ok(Some(frame)) => {
                        assert!(frames.len() < 4, "unexpected number of response frames");
                        frames.push(frame);
                    }
                    Ok(None) => return Ok(frames),
                    Err(error) => {
                        assert!(frames.is_empty(), "failed read leaked response frames");
                        return Err(error);
                    }
                }
            }
        })
        .await
    }
}

fn resource_request(name: &str) -> Vec<u8> {
    let mut body = Vec::new();
    bytes(&mut body, 1, name.as_bytes());
    body
}

fn read_request(name: &str, offset: i64, limit: i64) -> Vec<u8> {
    let mut body = resource_request(name);
    scalar(&mut body, 2, offset);
    scalar(&mut body, 3, limit);
    body
}

fn bytes(dst: &mut Vec<u8>, field: u32, value: &[u8]) {
    encode_key(field, WireType::LengthDelimited, dst);
    encode_varint(value.len() as u64, dst);
    dst.extend_from_slice(value);
}

fn scalar(dst: &mut Vec<u8>, field: u32, value: i64) {
    if value != 0 {
        encode_key(field, WireType::Varint, dst);
        encode_varint(value as u64, dst);
    }
}

// Minimal independent response decoders. Tag numbers are pinned from the
// vendored REAPI schema. Error checks use status codes, not diagnostic text.
#[derive(Clone, PartialEq, Message)]
struct Digest {
    #[prost(string, tag = "1")]
    hash: String,
    #[prost(int64, tag = "2")]
    size: i64,
}

impl Digest {
    fn new(hash: &str, size: i64) -> Self {
        Self {
            hash: hash.to_owned(),
            size,
        }
    }
}

#[derive(Clone, PartialEq, Message)]
struct ItemStatus {
    #[prost(int32, tag = "1")]
    code: i32,
}

#[derive(Clone, PartialEq, Message)]
struct Written {
    #[prost(message, optional, tag = "1")]
    digest: Option<Digest>,
    #[prost(message, optional, tag = "2")]
    status: Option<ItemStatus>,
}

#[derive(Clone, PartialEq, Message)]
struct WriteBatch {
    #[prost(message, repeated, tag = "1")]
    items: Vec<Written>,
}

#[derive(Clone, PartialEq, Message)]
struct Loaded {
    #[prost(message, optional, tag = "1")]
    digest: Option<Digest>,
    #[prost(bytes = "vec", tag = "2")]
    data: Vec<u8>,
    #[prost(message, optional, tag = "3")]
    status: Option<ItemStatus>,
    #[prost(int32, tag = "4")]
    compressor: i32,
}

#[derive(Clone, PartialEq, Message)]
struct ReadBatch {
    #[prost(message, repeated, tag = "1")]
    items: Vec<Loaded>,
}

#[derive(Clone, PartialEq, Message)]
struct Missing {
    #[prost(message, repeated, tag = "2")]
    digests: Vec<Digest>,
}

fn digest_field(dst: &mut Vec<u8>, field: u32, digest: &Digest) {
    let mut body = Vec::new();
    if !digest.hash.is_empty() {
        bytes(&mut body, 1, digest.hash.as_bytes());
    }
    scalar(&mut body, 2, digest.size);
    bytes(dst, field, &body);
}

fn updates(instance: &str, function: i64, items: &[(&Digest, &[u8], i64)]) -> Vec<u8> {
    let mut request = Vec::new();
    if !instance.is_empty() {
        bytes(&mut request, 1, instance.as_bytes());
    }
    for &(digest, data, compressor) in items {
        let mut item = Vec::new();
        digest_field(&mut item, 1, digest);
        if !data.is_empty() {
            bytes(&mut item, 2, data);
        }
        scalar(&mut item, 3, compressor);
        bytes(&mut request, 2, &item);
    }
    scalar(&mut request, 5, function);
    request
}

fn digests(items: &[&Digest], function_field: u32) -> Vec<u8> {
    let mut request = Vec::new();
    for &digest in items {
        digest_field(&mut request, 2, digest);
    }
    scalar(&mut request, function_field, 1);
    request
}

fn wire_status(status: Option<ItemStatus>) -> i32 {
    status.map_or(0, |status| status.code)
}

fn expect_error<T: std::fmt::Debug>(reply: Result<T, Status>, expected: Code) {
    let error = reply.expect_err("RPC unexpectedly succeeded");
    assert_eq!(error.code(), expected, "{error}");
}

#[tokio::test]
async fn batch_wire_distinguishes_item_errors_and_request_failures() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let (_service, mut client) = start_owner(&root, &dir, 2).await;
    let abc = Digest::new(ABC, 3);
    let hello = Digest::new(HELLO, 5);
    let empty = Digest::new(EMPTY, 0);
    let x = Digest::new(X, 1);
    let z = Digest::new(Z, 1);
    let wrong_length = Digest::new(ABC, 4);
    let negative = Digest::new(ABC, -1);
    let malformed = Digest::new("short", 1);
    let oversized = Digest::new(ABC, (3 << 20) + 1);

    expect_error(
        client
            .unary(
                BATCH_UPDATE,
                updates("", 1, &[(&z, b"z", 0), (&oversized, b"abc", 0)]),
            )
            .await,
        Code::InvalidArgument,
    );

    let seed = client
        .unary(BATCH_UPDATE, updates("", 0, &[(&abc, b"abc", 0)]))
        .await
        .unwrap();
    // A successful item echoes the 68-byte digest and omits the status field.
    let expected = [
        b"\x0a\x46\x0a\x44\x0a\x40".as_slice(),
        ABC.as_bytes(),
        b"\x10\x03",
    ]
    .concat();
    assert_eq!(seed, expected);
    let mixed: &[(&Digest, &[u8], i64, Code)] = &[
        (&malformed, b"x", 0, Code::InvalidArgument),
        (&wrong_length, b"abc", 0, Code::InvalidArgument),
        (&negative, b"abc", 0, Code::InvalidArgument),
        (&x, b"z", 0, Code::InvalidArgument),
        (&empty, b"", 0, Code::Ok),
        (&z, b"z", 1, Code::InvalidArgument),
        (&hello, b"hello", 0, Code::Ok),
    ];
    let inputs = mixed
        .iter()
        .map(|&(digest, data, compressor, _)| (digest, data, compressor))
        .collect::<Vec<_>>();
    let wire = client
        .unary(BATCH_UPDATE, updates("", 1, &inputs))
        .await
        .unwrap();
    let items = WriteBatch::decode(wire.as_slice()).unwrap().items;
    assert_eq!(items.len(), mixed.len());
    for (result, &(digest, _, _, code)) in items.into_iter().zip(mixed) {
        assert_eq!(result.digest.as_ref(), Some(digest));
        assert_eq!(result.status.is_none(), code == Code::Ok);
        assert_eq!(wire_status(result.status), code as i32);
    }

    // Empty and duplicate are still successful after both object slots fill.
    let full = client
        .unary(
            BATCH_UPDATE,
            updates("", 1, &[(&x, b"x", 0), (&empty, b"", 0), (&abc, b"abc", 0)]),
        )
        .await
        .unwrap();
    let results = WriteBatch::decode(full.as_slice()).unwrap().items;
    assert_eq!(
        results
            .iter()
            .map(|item| item.digest.as_ref().unwrap())
            .collect::<Vec<_>>(),
        [&x, &empty, &abc]
    );
    assert_eq!(
        results
            .into_iter()
            .map(|item| wire_status(item.status))
            .collect::<Vec<_>>(),
        [8, 0, 0]
    );

    let reads: &[(&Digest, &[u8], Code)] = &[
        (&x, b"", Code::NotFound),
        (&abc, b"abc", Code::Ok),
        (&negative, b"", Code::InvalidArgument),
        (&empty, b"", Code::Ok),
        (&wrong_length, b"", Code::NotFound),
        (&hello, b"hello", Code::Ok),
        (&z, b"", Code::NotFound),
        (&abc, b"abc", Code::Ok),
    ];
    let wire = client
        .unary(
            BATCH_READ,
            digests(&reads.iter().map(|entry| entry.0).collect::<Vec<_>>(), 4),
        )
        .await
        .unwrap();
    let items = ReadBatch::decode(wire.as_slice()).unwrap().items;
    assert_eq!(items.len(), reads.len());
    for (result, &(digest, data, code)) in items.into_iter().zip(reads) {
        assert_eq!(result.digest.as_ref(), Some(digest));
        assert_eq!(result.data, data);
        assert_eq!(result.compressor, 0);
        assert_eq!(wire_status(result.status), code as i32);
    }

    let reply = client
        .unary(
            FIND_MISSING,
            digests(&[&empty, &wrong_length, &hello, &x], 3),
        )
        .await
        .unwrap();
    assert_eq!(
        Missing::decode(reply.as_slice()).unwrap().digests,
        [wrong_length, x]
    );
    expect_error(
        client
            .unary(BATCH_READ, digests(&[&oversized, &abc], 4))
            .await,
        Code::InvalidArgument,
    );
    expect_error(
        client.unary(BATCH_UPDATE, updates("custom", 1, &[])).await,
        Code::InvalidArgument,
    );
    expect_error(
        client.unary(BATCH_UPDATE, updates("", 2, &[])).await,
        Code::InvalidArgument,
    );
}

fn write_frame(name: &str, offset: i64, finish: bool, data: &[u8]) -> Vec<u8> {
    let mut frame = Vec::new();
    if !name.is_empty() {
        bytes(&mut frame, 1, name.as_bytes());
    }
    scalar(&mut frame, 2, offset);
    scalar(&mut frame, 3, i64::from(finish));
    if !data.is_empty() {
        bytes(&mut frame, 10, data);
    }
    frame
}

fn idle_upload(
    frame: Option<Vec<u8>>,
    deadline: Duration,
) -> (
    Request<impl Stream<Item = Vec<u8>> + Send + 'static>,
    oneshot::Receiver<()>,
) {
    let (send, polled) = oneshot::channel();
    let mut send = Some(send);
    let frames = tokio_stream::iter(frame)
        .chain(tokio_stream::once(()).filter_map(move |()| {
            let _ = send.take().unwrap().send(());
            None::<Vec<u8>>
        }))
        .chain(tokio_stream::pending());
    let mut request = Request::new(frames);
    request.set_timeout(deadline);
    (request, polled)
}

async fn unpublished(client: &mut WireClient, upload: &str, resource: &str) {
    expect_error(
        client.unary(QUERY_WRITE, resource_request(upload)).await,
        Code::NotFound,
    );
    expect_error(client.read(resource, 0, 0).await, Code::NotFound);
}

async fn wait_for_transfer_pressure(client: &mut WireClient) {
    timeout(RPC_TIMEOUT + Duration::from_secs(2), async {
        let empty = format!("blobs/{EMPTY}/0");
        loop {
            match client.read(&empty, 0, 0).await {
                Err(error) if error.code() == Code::ResourceExhausted => {
                    assert_eq!(error.message(), "transfer capacity exhausted");
                    return;
                }
                Ok(frames) => assert!(frames.is_empty()),
                Err(error) => panic!("unexpected transfer probe error: {error}"),
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("held streams did not occupy all transfer slots");
}

#[tokio::test]
async fn interrupted_uploads_require_clean_eof_and_retry_from_zero() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let (mut service, mut client) = start_owner(&root, &dir, 16).await;
    let resource = format!("blobs/{ABCDEF}/6");
    let upload = format!("uploads/interrupted/{resource}");
    let prefix = write_frame(&upload, 0, false, b"abc");
    let finished = write_frame(&upload, 0, true, b"abcdef");

    expect_error(
        client.write(vec![prefix.clone()]).await,
        Code::InvalidArgument,
    );
    unpublished(&mut client, &upload, &resource).await;
    expect_error(
        client
            .write(vec![finished.clone(), write_frame("", 6, false, b"")])
            .await,
        Code::InvalidArgument,
    );
    unpublished(&mut client, &upload, &resource).await;

    let mut held = JoinSet::new();
    let mut handles = Vec::new();
    let mut polled = Vec::new();
    for frame in [
        None,
        Some(prefix.clone()),
        Some(finished.clone()),
        Some(prefix),
    ] {
        let (mut request, observed) = idle_upload(frame, Duration::from_secs(20));
        handles.push(request.cancellation_handle());
        polled.push(observed);
        let mut writer = client.clone();
        held.spawn(async move { writer.write_request(request).await });
    }
    timeout(RPC_TIMEOUT, async {
        for observed in polled {
            observed.await.unwrap();
        }
    })
    .await
    .expect("held uploads never reached their idle request bodies");
    wait_for_transfer_pressure(&mut client).await;
    expect_error(
        client.unary(QUERY_WRITE, resource_request(&upload)).await,
        Code::NotFound,
    );
    for handle in handles {
        handle.cancel();
    }
    timeout(RPC_TIMEOUT, async {
        while let Some(reply) = held.join_next().await {
            let error = reply.unwrap().expect_err("reset upload published data");
            assert!(
                matches!(error.code(), Code::Cancelled | Code::Aborted),
                "{error}"
            );
        }
    })
    .await
    .expect("cancelled uploads did not terminate");
    unpublished(&mut client, &upload, &resource).await;

    let deadline = Duration::from_millis(250);
    let (request, polled) = idle_upload(Some(finished), deadline);
    let began = Instant::now();
    // Locked Tonic maps the server's request TimeoutExpired to CANCELLED.
    expect_error(
        bounded(client.write_request(request)).await,
        Code::Cancelled,
    );
    assert!(began.elapsed() >= deadline);
    timeout(RPC_TIMEOUT, polled)
        .await
        .expect("idle body was not released after the deadline")
        .expect("deadline test did not reach the idle request body");
    unpublished(&mut client, &upload, &resource).await;

    drop(client);
    crash(&mut service);
    assert_eq!(fs::metadata(dir.join("payload.v1.seg")).unwrap().len(), 0);
    let (mut service, mut client) = start_owner(&root, &dir, 16).await;
    unpublished(&mut client, &upload, &resource).await;
    expect_error(
        client
            .write(vec![write_frame(&upload, 3, true, b"def")])
            .await,
        Code::OutOfRange,
    );
    unpublished(&mut client, &upload, &resource).await;

    let replay = vec![
        write_frame(&upload, 0, false, b"abc"),
        write_frame("", 3, true, b"def"),
    ];
    assert_eq!(client.write(replay).await.unwrap(), b"\x08\x06");
    drop(client);
    crash(&mut service);
    assert_eq!(fs::read(dir.join("payload.v1.seg")).unwrap(), b"abcdef");
    let (_service, mut client) = start_owner(&root, &dir, 16).await;
    assert_eq!(
        client
            .unary(QUERY_WRITE, resource_request(&upload))
            .await
            .unwrap(),
        b"\x08\x06\x10\x01"
    );
    assert_eq!(
        client.read(&resource, 0, 0).await.unwrap(),
        [b"\x52\x06abcdef".to_vec()]
    );
}

async fn hold_reads(client: &mut WireClient, resource: &str) -> Vec<Streaming<Vec<u8>>> {
    bounded(async {
        let mut held = Vec::new();
        for _ in 0..4 {
            // Leave grpc-timeout unset and keep the zero-window bodies unpolled.
            held.push(
                client
                    .read_response(Request::new(read_request(resource, 0, 0)))
                    .await?,
            );
        }
        Ok(held)
    })
    .await
    .expect("could not acquire all four read transfers")
}

#[tokio::test]
async fn idle_readers_release_all_transfer_slots_on_cancel_and_deadline() {
    const SIZE: usize = 128 << 10;
    const HASH: &str = "98f1fbc939e984e284eb0ded19be61bb16923c9d1d5d3311ebb84e4db9a70d81";
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let (_service, mut probe) = start_owner(&root, &dir, 16).await;
    let resource = format!("blobs/{HASH}/{SIZE}");
    let upload = format!("uploads/stalled-read/{resource}");
    probe
        .write(vec![write_frame(&upload, 0, true, &vec![b'R'; SIZE])])
        .await
        .unwrap();

    let mut stalled = WireClient::connect(probe.address, Some(0)).await;
    let first = hold_reads(&mut stalled, &resource).await;
    expect_error(probe.read(&resource, 0, 2).await, Code::ResourceExhausted);
    drop(first);
    // All four must be available again within the four-second fixture bound.
    // The owner's independent 30-second body watchdog cannot satisfy this step.
    let parked = hold_reads(&mut stalled, &resource).await;
    let parked_at = Instant::now();
    expect_error(probe.read(&resource, 0, 2).await, Code::ResourceExhausted);

    // Let the owner watchdog recover capacity with no further credit or
    // cancellation from the original client. This precedes peer retirement.
    sleep_until(parked_at + Duration::from_secs(31)).await;
    let replacement = hold_reads(&mut stalled, &resource).await;
    assert_eq!(parked.len(), 4);
    assert_eq!(replacement.len(), 4);
    drop((parked, replacement));
    // Dropping the eight bodies only schedules resets on the stalled
    // connection. A probe on a different connection may beat those resets.
    // Require the exact read within the same bound as the first refill,
    // well before a replacement can expire on its own.
    timeout(Duration::from_secs(4), async {
        loop {
            match probe.read(&resource, 0, 2).await {
                Err(error)
                    if error.code() == Code::ResourceExhausted
                        && matches!(
                            error.message(),
                            "RPC capacity exhausted" | "transfer capacity exhausted"
                        ) =>
                {
                    sleep(Duration::from_millis(20)).await;
                }
                Ok(frames) => {
                    assert_eq!(frames, [b"\x52\x02RR".to_vec()]);
                    return;
                }
                Err(error) => panic!("unexpected post-cancellation read: {error}"),
            }
        }
    })
    .await
    .expect("read capacity did not return after cancelling the stalled responses");
}

fn action_result(output: &Digest, empty: &Digest, exit_code: i64) -> Vec<u8> {
    let mut file = Vec::new();
    bytes(&mut file, 1, b"out");
    digest_field(&mut file, 2, output);
    let mut action = Vec::new();
    bytes(&mut action, 2, &file);
    scalar(&mut action, 4, exit_code);
    digest_field(&mut action, 6, empty);
    action
}

#[tokio::test]
async fn stream_wire_and_action_dependencies_follow_verified_cas() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let (mut service, mut client) = start_owner(&root, &dir, 16).await;
    let empty = Digest::new(EMPTY, 0);
    let output = Digest::new(ABCDEF, 6);
    let action = Digest::new(ABC, 3);
    let resource = format!("blobs/{ABCDEF}/6");
    let upload = format!("uploads/fixture/{resource}");
    let mut query = Vec::new();
    bytes(&mut query, 1, upload.as_bytes());

    let mut get = Vec::new();
    digest_field(&mut get, 2, &action);
    scalar(&mut get, 6, 1);
    let update = |result: &[u8]| {
        let mut request = Vec::new();
        digest_field(&mut request, 2, &action);
        bytes(&mut request, 3, result);
        scalar(&mut request, 5, 1);
        request
    };
    let result = action_result(&output, &empty, 7);
    expect_error(
        client.unary(UPDATE_ACTION, update(&result)).await,
        Code::FailedPrecondition,
    );
    expect_error(client.unary(GET_ACTION, get.clone()).await, Code::NotFound);
    assert!(
        client
            .read(&format!("blobs/{EMPTY}/0"), 0, 0)
            .await
            .unwrap()
            .is_empty()
    );

    expect_error(
        client
            .write(vec![
                write_frame(&upload, 0, false, b"abc"),
                write_frame("", 2, true, b"def"),
            ])
            .await,
        Code::OutOfRange,
    );
    expect_error(
        client.unary(QUERY_WRITE, query.clone()).await,
        Code::NotFound,
    );
    expect_error(client.read(&resource, 0, 0).await, Code::NotFound);
    let written = client
        .write(vec![
            write_frame(&upload, 0, false, b"abc"),
            write_frame("", 3, true, b"def"),
        ])
        .await
        .unwrap();
    assert_eq!(written, b"\x08\x06");
    assert_eq!(
        client.unary(QUERY_WRITE, query).await.unwrap(),
        b"\x08\x06\x10\x01"
    );
    assert_eq!(
        client.read(&resource, 1, 3).await.unwrap(),
        [b"\x52\x03bcd".to_vec()]
    );
    assert!(client.read(&resource, 6, 0).await.unwrap().is_empty());
    expect_error(client.read(&resource, 7, 0).await, Code::OutOfRange);
    expect_error(client.read(&resource, 0, -1).await, Code::InvalidArgument);

    assert_eq!(
        client.unary(UPDATE_ACTION, update(&result)).await.unwrap(),
        result
    );
    let wrong_size = action_result(&Digest::new(ABCDEF, 7), &empty, 9);
    expect_error(
        client.unary(UPDATE_ACTION, update(&wrong_size)).await,
        Code::FailedPrecondition,
    );
    assert_eq!(client.unary(GET_ACTION, get.clone()).await.unwrap(), result);

    drop(client);
    crash(&mut service);
    // Damage only the suffix, beyond the range requested after reopening.
    // Even that range and the dependent action must fail before serving bytes.
    let segment = dir.join("payload.v1.seg");
    assert_eq!(fs::read(&segment).unwrap(), b"abcdef");
    fs::write(&segment, b"abcdeX").unwrap();
    let (_service, mut client) = start_owner(&root, &dir, 16).await;
    expect_error(client.read(&resource, 0, 2).await, Code::DataLoss);
    expect_error(client.unary(GET_ACTION, get).await, Code::DataLoss);
    let wire = client
        .unary(BATCH_READ, digests(&[&output, &empty], 4))
        .await
        .unwrap();
    let items = ReadBatch::decode(wire.as_slice()).unwrap().items;
    assert_eq!(items.len(), 2);
    for (reply, (digest, code)) in items
        .into_iter()
        .zip([(output, Code::DataLoss), (empty, Code::Ok)])
    {
        assert_eq!(reply.digest, Some(digest));
        assert!(reply.data.is_empty());
        assert_eq!(wire_status(reply.status), code as i32);
    }
}

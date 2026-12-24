#![cfg(target_os = "linux")]
//! Cross-process REAPI and ByteStream checks using a handwritten wire client.
#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

use cas_dir::Dir;
use prost::{
    Message,
    bytes::{Buf, BufMut},
    encoding::{WireType, encode_key, encode_varint},
};
use std::{
    fs,
    future::Future,
    io::{self, BufRead, BufReader, Read},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    os::unix::fs::PermissionsExt,
    process::{Child, Command, ExitStatus, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};
use tokio::{sync::oneshot, time::timeout};
use tonic::{
    Code, Request, Status,
    client::Grpc,
    codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder},
    codegen::http::uri::PathAndQuery,
    transport::{Channel, Endpoint},
};

const RPC_TIMEOUT: Duration = Duration::from_secs(4);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(10);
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

struct Service(Option<Child>);

impl Service {
    async fn start(dir: &Dir, max_objects: u64) -> (Self, WireClient) {
        fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o700)).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_forge-service"))
            .env_clear()
            .env("FORGE_MAX_OBJECTS", max_objects.to_string())
            .arg(&dir.0)
            .arg("0")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .expect("start forge-service");
        let mut service = Self(Some(child));
        let stdout = service.0.as_mut().unwrap().stdout.take().unwrap();
        let (send, line) = oneshot::channel();
        thread::spawn(move || {
            let mut line = Vec::new();
            let read = BufReader::new(stdout.take(128)).read_until(b'\n', &mut line);
            let _ = send.send(read.map(|_| line));
        });
        let line = timeout(STARTUP_TIMEOUT, line)
            .await
            .expect("forge-service startup timed out")
            .unwrap()
            .unwrap();
        let address: SocketAddr =
            std::str::from_utf8(line.strip_suffix(b"\n").expect("missing startup line"))
                .unwrap()
                .parse()
                .expect("parse native service address");
        assert_eq!(address.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_ne!(address.port(), 0);
        let endpoint = Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_timeout(RPC_TIMEOUT);
        let channel = timeout(RPC_TIMEOUT, endpoint.connect())
            .await
            .expect("fixture connection timed out")
            .expect("connect to forge-service");
        (
            service,
            WireClient(Grpc::new(channel).max_decoding_message_size(64 << 10)),
        )
    }

    fn stop(&mut self) -> io::Result<ExitStatus> {
        let mut child = self.0.take().expect("service already stopped");
        let _ = child.kill();
        let (send, result) = mpsc::channel();
        thread::spawn(move || {
            let _ = send.send(child.wait());
        });
        result.recv_timeout(RPC_TIMEOUT).map_err(io::Error::other)?
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        if self.0.is_some() {
            let _ = self.stop();
        }
    }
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

struct WireClient(Grpc<Channel>);

async fn bounded<T>(call: impl Future<Output = Result<T, Status>>) -> Result<T, Status> {
    timeout(RPC_TIMEOUT, call)
        .await
        .expect("wire fixture RPC timed out")
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC_TIMEOUT);
    request
}

impl WireClient {
    async fn unary(&mut self, path: &'static str, body: Vec<u8>) -> Result<Vec<u8>, Status> {
        bounded(async {
            self.0.ready().await.expect("native service channel ready");
            let reply = self
                .0
                .unary(request(body), PathAndQuery::from_static(path), RawProtobuf)
                .await?;
            Ok(reply.into_inner())
        })
        .await
    }

    async fn write(&mut self, frames: Vec<Vec<u8>>) -> Result<Vec<u8>, Status> {
        bounded(async {
            self.0.ready().await.expect("native service channel ready");
            let reply = self
                .0
                .client_streaming(
                    request(tokio_stream::iter(frames)),
                    PathAndQuery::from_static(STREAM_WRITE),
                    RawProtobuf,
                )
                .await?;
            Ok(reply.into_inner())
        })
        .await
    }

    async fn read(&mut self, name: &str, offset: i64, limit: i64) -> Result<Vec<Vec<u8>>, Status> {
        bounded(async {
            let mut body = Vec::new();
            bytes(&mut body, 1, name.as_bytes());
            scalar(&mut body, 2, offset);
            scalar(&mut body, 3, limit);
            self.0.ready().await.expect("native service channel ready");
            let mut stream = self
                .0
                .server_streaming(
                    request(body),
                    PathAndQuery::from_static(STREAM_READ),
                    RawProtobuf,
                )
                .await?
                .into_inner();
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
    let dir = Dir::new();
    let (_service, mut client) = Service::start(&dir, 2).await;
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
    let dir = Dir::new();
    let (mut service, mut client) = Service::start(&dir, 16).await;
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
    service.stop().unwrap();
    // Damage only the suffix, beyond the range requested after reopening.
    // Even that range and the dependent action must fail before serving bytes.
    let segment = dir.0.join("payload.v1.seg");
    assert_eq!(fs::read(&segment).unwrap(), b"abcdef");
    fs::write(&segment, b"abcdeX").unwrap();
    let (_service, mut client) = Service::start(&dir, 16).await;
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

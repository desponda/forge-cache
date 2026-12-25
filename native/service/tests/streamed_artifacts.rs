//! The large-object case is a regression witness for streamed owner ingest.
//! Per case, the client computes both digests in one pass, schedules four
//! object-length bodies (initial, duplicate, failed hash, and valid retry),
//! and verifies two full reads plus a middle range and a clipped tail.
//! The interrupted connection forwards 256 KiB of wire data. Short and
//! wrong-offset requests contain a single small frame each.
//!
//! Payload scratch is independent of object length. Hashing uses 64 KiB,
//! upload generation works one frame at a time (under 64 KiB per frame),
//! and read validation holds one frame plus 64 KiB of expected bytes.
//! The cancellation relay uses an explicit 16 KiB buffer outbound plus
//! Tokio's copy buffer inbound. Codec, HTTP/2, and socket buffers are
//! additional. RSS and physical device costs require separate measurements.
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
use std::{io, net::SocketAddrV4, os::unix::process::ExitStatusExt, path::Path, time::Duration};
use support::{Service, TestRoot};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_stream::{Stream, StreamExt};
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use wire::google::bytestream::{
    QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
};

const SMALL: usize = (2 << 20) + 37;
const LARGE: usize = (64 << 20) + 37;
const FRAME: usize = 64 << 10;
const FRAGMENTS: [usize; 3] = [23 * 1024 + 5, 61 * 1024 - 11, 8197];
const CUTOFF: usize = 256 << 10;
const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(35);

type Client = ByteStreamClient<Channel>;

// Generate arbitrary slices without replaying an earlier prefix. The bytes
// vary at byte, frame and part boundaries independently of the server's CDC.
fn fill(mut at: usize, mut output: &mut [u8]) {
    while !output.is_empty() {
        let block = at as u64 / 8;
        let mut word = block
            .wrapping_add(0x9e37_79b9_7f4a_7c15)
            .wrapping_mul(0xbf58_476d_1ce4_e5b9);
        word = (word ^ (word >> 30)).wrapping_mul(0x94d0_49bb_1331_11eb);
        let word = (word ^ (word >> 31)).to_le_bytes();
        let offset = at % word.len();
        let take = output.len().min(word.len() - offset);
        output[..take].copy_from_slice(&word[offset..offset + take]);
        output = &mut output[take..];
        at += take;
    }
}

fn fill_payload(at: usize, output: &mut [u8], flip_at: Option<usize>) {
    fill(at, output);
    if let Some(index) = flip_at.and_then(|offset| offset.checked_sub(at))
        && let Some(byte) = output.get_mut(index)
    {
        *byte ^= 1;
    }
}

fn names(size: usize) -> (String, String) {
    let mut hash = Sha256::new();
    let mut buffer = [0; FRAME];
    for at in (0..size - 1).step_by(FRAME) {
        let take = (size - 1 - at).min(FRAME);
        fill(at, &mut buffer[..take]);
        hash.update(&buffer[..take]);
    }
    // A second valid resource differs at the final byte. Its prefix can
    // exercise cancellation without sending or hashing another full object.
    fill(size - 1, &mut buffer[..1]);
    let original = hash.clone().chain_update(&buffer[..1]).finalize();
    let alternate = hash.chain_update([buffer[0] ^ 1]).finalize();
    (
        format!("blobs/{original:x}/{size}"),
        format!("blobs/{alternate:x}/{size}"),
    )
}

fn write_name(session: &str, name: &str) -> String {
    format!("uploads/{session}/{name}")
}

fn frames(
    name: String,
    size: usize,
    finish: bool,
    flip_at: Option<usize>,
) -> impl Stream<Item = WriteRequest> + Send + 'static {
    let mut name = name;
    let mut at = 0;
    let mut index = 0;
    tokio_stream::iter(std::iter::from_fn(move || {
        if at == size {
            return None;
        }
        let len = (size - at).min(FRAGMENTS[index % FRAGMENTS.len()]);
        let mut data = vec![0; len];
        fill_payload(at, &mut data, flip_at);
        let request = WriteRequest {
            resource_name: std::mem::take(&mut name),
            write_offset: at as i64,
            finish_write: finish && at + len == size,
            data,
        };
        at += len;
        index += 1;
        Some(request)
    }))
}

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(RPC);
    request
}

async fn connect(address: SocketAddrV4) -> Client {
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(START)
        .connect()
        .await
        .expect("connect to fixture owner");
    ByteStreamClient::new(channel)
        .max_decoding_message_size(FRAME + 16)
        .max_encoding_message_size(FRAME + 256)
}

fn owner(root: &TestRoot, dir: &Path, existing: bool) -> Service {
    let mut command = root.owner(dir, 0);
    command
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_MAX_BYTES", (256 << 20).to_string())
        .env("FORGE_MAX_PARTS", "8192");
    if existing {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START).expect("start fixture owner")
}

async fn upload(
    client: &mut Client,
    name: String,
    bytes: usize,
    flip_at: Option<usize>,
) -> Result<i64, Status> {
    let reply = client
        .write(request(frames(name, bytes, true, flip_at)))
        .await?;
    Ok(reply.into_inner().committed_size)
}

async fn query(client: &mut Client, session: &str, name: &str, expected: Option<usize>) {
    let result = client
        .query_write_status(request(QueryWriteStatusRequest {
            resource_name: write_name(session, name),
        }))
        .await;
    if let Some(size) = expected {
        let reply = result.expect("published write status").into_inner();
        assert!(reply.complete, "{reply:?}");
        assert_eq!(reply.committed_size, size as i64);
    } else {
        assert_eq!(
            result.expect_err("unpublished write status").code(),
            Code::NotFound
        );
    }
}

async fn absent(client: &mut Client, name: &str) {
    let result = client
        .read(request(ReadRequest {
            resource_name: name.to_owned(),
            ..Default::default()
        }))
        .await;
    assert_eq!(
        result.expect_err("unpublished blob readable").code(),
        Code::NotFound
    );
}

async fn read_exact(
    client: &mut Client,
    name: &str,
    start: usize,
    limit: i64,
    end: usize,
    flip_at: Option<usize>,
) {
    let mut reply = client
        .read(request(ReadRequest {
            resource_name: name.to_owned(),
            read_offset: start as i64,
            read_limit: limit,
        }))
        .await
        .expect("open artifact read")
        .into_inner();
    let mut at = start;
    let mut expected = [0; FRAME];
    while let Some(frame) = reply
        .message()
        .await
        .expect("read must end with OK trailers")
    {
        let len = frame.data.len();
        assert!(
            len > 0 && len <= FRAME && len <= end - at,
            "invalid read frame at {at}: {len}"
        );
        fill_payload(at, &mut expected[..len], flip_at);
        assert!(
            frame.data.as_ref() == &expected[..len],
            "wrong bytes at offset {at}"
        );
        at += len;
    }
    assert_eq!(at, end, "incorrect read length");
}

// Relay at least CUTOFF wire bytes to the owner and drop both TCP sockets
// before sending finish_write or EOF. Use a separate channel for queries.
async fn sever_connection(listener: TcpListener, owner: SocketAddrV4) -> io::Result<()> {
    let (mut client, _) = listener.accept().await?;
    let mut owner = TcpStream::connect(owner).await?;
    let (mut client_read, mut client_write) = client.split();
    let (mut owner_read, mut owner_write) = owner.split();
    let prefix = async {
        let mut remaining = CUTOFF;
        let mut buffer = [0; 16 << 10];
        while remaining != 0 {
            let len = remaining.min(buffer.len());
            let read = client_read.read(&mut buffer[..len]).await?;
            if read == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "upload connection closed before the cutoff",
                ));
            }
            owner_write.write_all(&buffer[..read]).await?;
            remaining -= read;
        }
        Ok(())
    };
    tokio::select! {
        result = prefix => result,
        result = tokio::io::copy(&mut owner_read, &mut client_write) => {
            result?;
            Err(io::Error::other("owner closed before the upload prefix arrived"))
        }
    }
}

async fn cancel_upload(owner: SocketAddrV4, name: &str) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = match listener.local_addr().unwrap() {
        std::net::SocketAddr::V4(address) => address,
        _ => unreachable!("IPv4 loopback fixture"),
    };
    let write = async {
        let mut client = connect(address).await;
        let prefix = frames(write_name("cancelled", name), 1 << 20, false, None);
        client
            .write(request(prefix.chain(tokio_stream::pending())))
            .await
    };
    tokio::pin!(write);
    tokio::select! {
        biased;
        disconnected = sever_connection(listener, owner) => {
            disconnected.expect("relay delivered the interrupted upload prefix");
        }
        reply = &mut write => panic!("write completed before the connection was cut: {reply:?}"),
    }
    assert!(write.await.is_err(), "disconnected write must fail");
}

async fn reject_resume(client: &mut Client, name: &str) {
    let frame = WriteRequest {
        resource_name: write_name("cancelled", name),
        write_offset: 1,
        finish_write: false,
        data: vec![0],
    };
    let error = client
        .write(request(tokio_stream::once(frame)))
        .await
        .expect_err("a new attempt must start at offset zero");
    assert_eq!(error.code(), Code::OutOfRange);
}

async fn exercise(size: usize) {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let mut service = owner(&root, &dir, false);
    let address = service.ready.address;
    let mut client = connect(address).await;
    let (blob, alternate) = names(size);
    query(&mut client, "valid", &blob, None).await;
    let reply = upload(&mut client, write_name("valid", &blob), size, None)
        .await
        .unwrap_or_else(|error| {
            panic!("owner must accept streamed object of {size} bytes: {error}")
        });
    assert_eq!(reply, size as i64);
    query(&mut client, "valid", &blob, Some(size)).await;

    let segment = dir.join("payload.v1.seg");
    let before = segment.metadata().unwrap().len();
    let duplicate = upload(&mut client, write_name("duplicate", &blob), size, None)
        .await
        .expect("same-size duplicate must be acknowledged");
    assert_eq!(duplicate, size as i64);
    assert_eq!(
        segment.metadata().unwrap().len(),
        before,
        "duplicate grew the payload segment"
    );
    query(&mut client, "duplicate", &blob, Some(size)).await;

    let start = size / 2 - 53;
    let width = (300 << 10) + 29;
    read_exact(&mut client, &blob, start, width as i64, start + width, None).await;

    let (hash, _) = alternate.rsplit_once('/').unwrap();
    let wrong_size = format!("{hash}/{}", size + 1);
    let error = upload(&mut client, write_name("short", &wrong_size), 31, None)
        .await
        .expect_err("finished stream with a false size must fail");
    assert_eq!(error.code(), Code::InvalidArgument);
    query(&mut client, "short", &wrong_size, None).await;
    absent(&mut client, &wrong_size).await;

    cancel_upload(address, &alternate).await;
    query(&mut client, "cancelled", &alternate, None).await;
    absent(&mut client, &alternate).await;
    reject_resume(&mut client, &alternate).await;
    query(&mut client, "cancelled", &alternate, None).await;

    let flipped_tail = Some(size - 1);
    let error = upload(
        &mut client,
        write_name("wrong-hash", &blob),
        size,
        flipped_tail,
    )
    .await
    .expect_err("same-size duplicate with a wrong SHA-256 must fail");
    assert_eq!(error.code(), Code::InvalidArgument);
    query(&mut client, "cancelled", &alternate, None).await;

    let committed = upload(
        &mut client,
        write_name("cancelled", &alternate),
        size,
        flipped_tail,
    )
    .await
    .expect("retry the same interrupted resource and session from offset zero");
    assert_eq!(committed, size as i64);
    query(&mut client, "cancelled", &alternate, Some(size)).await;

    drop(client);
    let exit = service.crash(START).expect("reap crashed owner");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    let mut service = owner(&root, &dir, true);
    let mut client = connect(service.ready.address).await;
    query(&mut client, "valid", &blob, Some(size)).await;
    query(&mut client, "duplicate", &blob, Some(size)).await;
    query(&mut client, "cancelled", &alternate, Some(size)).await;
    query(&mut client, "short", &wrong_size, None).await;
    absent(&mut client, &wrong_size).await;
    read_exact(&mut client, &blob, size - 53, i64::MAX, size, None).await;
    read_exact(&mut client, &blob, size, 0, size, None).await;
    read_exact(&mut client, &blob, 0, 0, size, None).await;
    read_exact(&mut client, &alternate, 0, 0, size, flipped_tail).await;
    drop(client);
    let exit = service.terminate(START).unwrap();
    assert!(exit.status.success(), "{exit:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamed_artifact_small_control() {
    timeout(Duration::from_secs(50), exercise(SMALL))
        .await
        .expect("small streamed artifact control deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamed_artifact_64_mib_plus_37_bytes() {
    timeout(Duration::from_secs(120), exercise(LARGE))
        .await
        .expect("large streamed artifact deadline");
}

//! Exercises the owner scratch limit through real ByteStream RPCs.
//! Two partial bodies each send only 256 KiB. The successful retry generates
//! 16 MiB + 1 byte on demand in 32 KiB frames.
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
use std::{io, net::SocketAddr, path::Path, time::Duration};
use support::{Service, TestRoot};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::{AbortHandle, JoinSet},
    time::{Instant, sleep, timeout},
};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Request, Status, transport::Channel};
use wire::google::bytestream::{
    QueryWriteStatusRequest, ReadRequest, WriteRequest, WriteResponse,
    byte_stream_client::ByteStreamClient,
};

const START: Duration = Duration::from_secs(10);
const ACTIVE: Duration = Duration::from_secs(20);
const FRAME: usize = 32 << 10;
const PREFIX: usize = 256 << 10;
const DEFAULT_MAX: usize = 16 << 20;
const LARGE: usize = DEFAULT_MAX + 1;
const MAX: usize = 128 << 20;
const RETRY_BYTE: u8 = 37;

type Client = ByteStreamClient<Channel>;

fn owner(root: &TestRoot, dir: &Path, large: bool) -> Service {
    let mut command = root.owner(dir, 0);
    command.env("FORGE_MAX_BYTES", (256 << 20).to_string());
    if large {
        command.env("FORGE_LARGE_BLOBS", "1");
    }
    root.start(command, START).expect("start owner")
}

async fn connect(address: SocketAddr) -> Client {
    ByteStreamClient::connect(format!("http://{address}"))
        .await
        .expect("connect to test owner")
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(ACTIVE);
    request
}

fn write_frame(name: &str, offset: usize, data: Vec<u8>, finish: bool) -> WriteRequest {
    WriteRequest {
        resource_name: if offset == 0 {
            name.to_owned()
        } else {
            String::new()
        },
        write_offset: offset as i64,
        data,
        finish_write: finish,
    }
}

async fn short_write(client: &mut Client, name: &str) -> Status {
    client
        .write(request(tokio_stream::once(write_frame(
            name,
            0,
            vec![RETRY_BYTE],
            false,
        ))))
        .await
        .expect_err("a one-byte prefix must not publish")
}

async fn reject_open_upload(client: &mut Client, name: &str, code: Code) {
    let first = write_frame(name, 0, vec![RETRY_BYTE], false);
    let held = tokio_stream::once(first).chain(tokio_stream::pending());
    let result = timeout(START, client.write(request(held)))
        .await
        .expect("upload must be rejected without waiting for EOF");
    assert_eq!(result.unwrap_err().code(), code);
}

async fn query(client: &mut Client, name: &str) -> Result<(i64, bool), Status> {
    let reply = client
        .query_write_status(request(QueryWriteStatusRequest {
            resource_name: name.to_owned(),
        }))
        .await?
        .into_inner();
    Ok((reply.committed_size, reply.complete))
}

fn blob_name(tag: u8, size: usize) -> String {
    format!("blobs/{tag:064x}/{size}")
}

fn retry_blob() -> String {
    let block = [RETRY_BYTE; FRAME];
    let mut hash = Sha256::new();
    for _ in 0..LARGE / FRAME {
        hash.update(block);
    }
    hash.update(&block[..LARGE % FRAME]);
    format!("blobs/{:x}/{LARGE}", hash.finalize())
}

async fn retry_upload(client: &mut Client, name: String) {
    let frames = (0..LARGE).step_by(FRAME).map(move |offset| {
        let len = FRAME.min(LARGE - offset);
        write_frame(&name, offset, vec![RETRY_BYTE; len], offset + len == LARGE)
    });
    let reply = client
        .write(request(tokio_stream::iter(frames)))
        .await
        .expect("retry cancelled session from offset zero")
        .into_inner();
    assert_eq!(reply.committed_size, LARGE as i64);
}

async fn read_retry(client: &mut Client, name: String) {
    let mut frames = client
        .read(request(ReadRequest {
            resource_name: name,
            ..Default::default()
        }))
        .await
        .expect("read acknowledged upload")
        .into_inner();
    let mut size = 0;
    while let Some(frame) = frames.message().await.expect("clean read trailers") {
        assert!(!frame.data.is_empty());
        assert!(frame.data.iter().all(|&byte| byte == RETRY_BYTE));
        size += frame.data.len();
        assert!(size <= LARGE);
    }
    assert_eq!(size, LARGE);
}

// The connection carries just one request. Stream-level WINDOW_UPDATE from
// the owner proves that it consumed multiple 32 KiB messages. With a 128 KiB
// receive window and no finished upload, this witnesses a live staged body,
// rather than merely a client-side send or receipt of the first frame.
async fn observe_owner_credit(
    listener: TcpListener,
    address: SocketAddr,
    ready: oneshot::Sender<()>,
) -> io::Result<()> {
    let (mut client, _) = listener.accept().await?;
    let mut owner = TcpStream::connect(address).await?;
    let (mut client_read, mut client_write) = client.split();
    let (mut owner_read, mut owner_write) = owner.split();
    let mut ready = Some(ready);
    let downstream = async {
        loop {
            let mut header = [0_u8; 9];
            owner_read.read_exact(&mut header).await?;
            client_write.write_all(&header).await?;
            let len = u32::from_be_bytes([0, header[0], header[1], header[2]]) as u64;
            let copied =
                tokio::io::copy(&mut (&mut owner_read).take(len), &mut client_write).await?;
            if copied != len {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
            }
            let stream_id = u32::from_be_bytes(header[5..].try_into().unwrap()) & 0x7fff_ffff;
            if header[3] == 8
                && len == 4
                && stream_id != 0
                && let Some(ready) = ready.take()
            {
                let _ = ready.send(());
            }
        }
    };
    tokio::select! {
        result = downstream => result,
        result = tokio::io::copy(&mut client_read, &mut owner_write) => result.map(|_| ()),
    }
}

type Writes = JoinSet<Result<tonic::Response<WriteResponse>, Status>>;

async fn partial_write(
    address: SocketAddr,
    name: String,
    writes: &mut Writes,
) -> (AbortHandle, mpsc::Sender<WriteRequest>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay = listener.local_addr().unwrap();
    let (ready, credit) = oneshot::channel();
    let (body, input) = mpsc::channel(PREFIX / FRAME);
    for offset in (0..PREFIX).step_by(FRAME) {
        body.try_send(write_frame(&name, offset, vec![RETRY_BYTE; FRAME], false))
            .unwrap();
    }
    let task = writes.spawn(async move {
        tokio::select! {
            result = observe_owner_credit(listener, address, ready) => {
                panic!("relay closed with a partial write outstanding: {result:?}");
            }
            result = async {
                connect(relay).await.write(request(ReceiverStream::new(input))).await
            } => result,
        }
    });
    timeout(START, credit)
        .await
        .expect("owner flow-control witness deadline")
        .expect("owner ended the call before returning stream credit");
    (task, body)
}

async fn await_released_slot(client: &mut Client, name: &str) {
    let deadline = Instant::now() + START;
    loop {
        let status = short_write(client, name).await;
        match status.code() {
            Code::InvalidArgument => return, // Accepted into staging, rejected at clean EOF.
            Code::ResourceExhausted => {
                assert!(
                    Instant::now() < deadline,
                    "cancelled write kept its reservation"
                );
                sleep(Duration::from_millis(10)).await;
            }
            _ => panic!("unexpected status while waiting for scratch release: {status}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_owner_retains_the_16_mib_write_limit() {
    timeout(ACTIVE, async {
        let root = TestRoot::new().unwrap();
        let dir = root.store("default").unwrap();
        let mut service = owner(&root, &dir, false);
        let address = service.ready.address.into();
        let mut client = connect(address).await;
        let large = format!("uploads/default/{}", blob_name(1, LARGE));
        reject_open_upload(&mut client, &large, Code::InvalidArgument).await;
        let boundary = format!("uploads/boundary/{}", blob_name(2, DEFAULT_MAX));
        let mut writes = JoinSet::new();
        let (_, body) = partial_write(address, boundary, &mut writes).await;
        drop(body);
        let reply = writes.join_next().await.unwrap().unwrap();
        assert_eq!(reply.unwrap_err().code(), Code::InvalidArgument);
        assert!(service.terminate(START).unwrap().status.success());
    })
    .await
    .expect("default limit test deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_owner_refuses_third_partial_write_and_releases_cancelled_slot() {
    timeout(ACTIVE, async {
        let root = TestRoot::new().unwrap();
        let dir = root.store("large").unwrap();
        let mut service = owner(&root, &dir, true);
        let address = service.ready.address.into();
        let mut client = connect(address).await;
        let oversized = format!("uploads/oversized/{}", blob_name(2, MAX + 1));
        reject_open_upload(&mut client, &oversized, Code::InvalidArgument).await;

        let blob = retry_blob();
        let retry = format!("uploads/retry/{blob}");
        let survivor = format!("uploads/survivor/{}", blob_name(3, MAX));
        let third = format!("uploads/third/{}", blob_name(4, LARGE));
        let mut writes = JoinSet::new();
        let (cancel, first_body) = partial_write(address, retry.clone(), &mut writes).await;
        let (keep, second_body) = partial_write(address, survivor.clone(), &mut writes).await;

        reject_open_upload(&mut client, &third, Code::ResourceExhausted).await;
        for name in [&retry, &survivor, &third] {
            assert_eq!(
                query(&mut client, name).await.unwrap_err().code(),
                Code::NotFound
            );
        }
        let segment = dir.join("payload.v1.seg");
        assert_eq!(segment.metadata().unwrap().len(), 0);

        cancel.abort();
        let failure = writes.join_next_with_id().await.unwrap().unwrap_err();
        assert_eq!(failure.id(), cancel.id());
        assert!(failure.is_cancelled());
        drop(first_body);
        await_released_slot(&mut client, &third).await;
        assert_eq!(
            query(&mut client, &retry).await.unwrap_err().code(),
            Code::NotFound
        );
        assert_eq!(segment.metadata().unwrap().len(), 0);

        retry_upload(&mut client, retry.clone()).await;
        assert_eq!(
            query(&mut client, &retry).await.unwrap(),
            (LARGE as i64, true)
        );
        assert!(!keep.is_finished(), "unrelated partial write lost its body");

        // A clean EOF with no finish flag rejects the still-live second call.
        drop(second_body);
        let (id, reply) = writes.join_next_with_id().await.unwrap().unwrap();
        assert_eq!(id, keep.id());
        assert_eq!(reply.unwrap_err().code(), Code::InvalidArgument);
        for name in [&survivor, &third] {
            assert_eq!(
                query(&mut client, name).await.unwrap_err().code(),
                Code::NotFound
            );
        }
        read_retry(&mut client, blob).await;
        assert!(service.terminate(START).unwrap().status.success());
    })
    .await
    .expect("scratch reservation test deadline");
}

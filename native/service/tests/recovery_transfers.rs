#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
//! Automatic repair must complete with two foreground transfer slots occupied.

#[allow(dead_code)]
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Generated upstream bindings.
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use forge_service::store::Store;
use sha2::{Digest as _, Sha256};
use std::{net::SocketAddrV4, os::unix::process::ExitStatusExt, path::Path, time::Duration};
use support::{Service, TestRoot};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::mpsc,
    task::{AbortHandle, JoinSet},
    time::{sleep, timeout},
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2::{
        BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest, batch_update_blobs_request,
        content_addressable_storage_client::ContentAddressableStorageClient,
    },
    google::bytestream::{WriteRequest, byte_stream_client::ByteStreamClient},
};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(8);
const REPAIR: Duration = Duration::from_secs(18);
const CLEANUP: Duration = Duration::from_secs(2);
const HOLD: Duration = Duration::from_secs(50);
const DEBT: &[u8] = b"immutable repair ledger payload";
const FOREGROUND: [&[u8]; 2] = [b"first foreground upload", b"second foreground upload"];
const PROBES: [&[u8]; 2] = [b"first capacity witness", b"second capacity witness"];

fn digest(bytes: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

async fn connect(address: SocketAddrV4) -> Channel {
    Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(CLEANUP)
        .connect()
        .await
        .expect("connect to fixture service")
}

fn request<T>(body: T, limit: Duration) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(limit);
    request
}

fn start_owner(root: &TestRoot, path: &Path, port: u16) -> Service {
    let mut cmd = root.owner(path, port);
    cmd.env("TOKIO_WORKER_THREADS", "2");
    root.start(cmd, START).expect("start fixture owner")
}

fn crash(child: &mut Service) {
    let exit = child.crash(CLEANUP).expect("reap fixture child");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
}

type Writes = JoinSet<(usize, Result<i64, Status>)>;

struct Held {
    finish: mpsc::Sender<WriteRequest>,
    task: AbortHandle,
    bytes: &'static [u8],
}

impl Held {
    fn start(index: usize, bytes: &'static [u8], channel: Channel, writes: &mut Writes) -> Self {
        let digest = digest(bytes);
        let (finish, stream) = mpsc::channel(1);
        finish
            .try_send(WriteRequest {
                resource_name: format!(
                    "uploads/transfer-{index}/blobs/{}/{}",
                    digest.hash, digest.size_bytes
                ),
                write_offset: 0,
                data: bytes[..1].to_vec(),
                finish_write: false,
            })
            .unwrap();
        let task = writes.spawn(async move {
            let result = ByteStreamClient::new(channel)
                .write(request(ReceiverStream::new(stream), HOLD))
                .await
                .map(|reply| reply.into_inner().committed_size);
            (index, result)
        });
        Self {
            finish,
            task,
            bytes,
        }
    }

    fn release(self, valid_offset: bool) {
        assert!(
            !self.task.is_finished(),
            "upload completed before its final frame"
        );
        self.finish
            .try_send(WriteRequest {
                resource_name: String::new(),
                write_offset: if valid_offset { 1 } else { 2 },
                data: self.bytes[1..].to_vec(),
                finish_write: true,
            })
            .expect("send final fixture frame");
        // Dropping the sender supplies clean EOF after the final frame.
    }
}

async fn wait_for_four_slots(channel: &Channel) {
    timeout(RPC, async {
        loop {
            let mut client = ByteStreamClient::new(channel.clone());
            let reply = client
                .write(request(tokio_stream::empty::<WriteRequest>(), RPC))
                .await;
            let error = reply.expect_err("empty transfer probe unexpectedly committed");
            match error.code() {
                Code::ResourceExhausted => {
                    assert_eq!(error.message(), "transfer capacity exhausted");
                    return;
                }
                Code::InvalidArgument => assert_eq!(error.message(), "empty stream"),
                _ => panic!("unexpected transfer probe reply: {error}"),
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("four foreground uploads did not acquire transfer slots");
}

async fn release_probe(writes: &mut Writes, held: Held, expected: usize) {
    held.release(false);
    let (index, reply) = timeout(RPC, writes.join_next())
        .await
        .expect("probe deadline")
        .unwrap()
        .unwrap();
    assert_eq!(index, expected, "unexpected upload completed while held");
    assert_eq!(reply.unwrap_err().code(), Code::OutOfRange);
}

async fn acknowledge_degraded(channel: &Channel) {
    let blob = digest(DEBT);
    let response = ContentAddressableStorageClient::new(channel.clone())
        .batch_update_blobs(request(
            BatchUpdateBlobsRequest {
                digest_function: 1,
                requests: vec![batch_update_blobs_request::Request {
                    digest: Some(blob.clone()),
                    data: DEBT.to_vec(),
                    compressor: 0,
                }],
                ..Default::default()
            },
            RPC,
        ))
        .await
        .expect("degraded authority batch")
        .into_inner();
    assert_eq!(response.responses.len(), 1);
    let item = &response.responses[0];
    assert_eq!(item.digest.as_ref(), Some(&blob));
    assert_eq!(
        item.status.as_ref().map_or(0, |status| status.code),
        0,
        "{item:?}"
    );
}

async fn verify(address: SocketAddrV4, expected: &[&[u8]]) {
    let mut client = ContentAddressableStorageClient::new(connect(address).await);
    let digests: Vec<_> = expected.iter().map(|bytes| digest(bytes)).collect();
    let response = client
        .batch_read_blobs(request(
            BatchReadBlobsRequest {
                digest_function: 1,
                digests: digests.clone(),
                ..Default::default()
            },
            RPC,
        ))
        .await
        .expect("read fixture copies")
        .into_inner();
    assert_eq!(response.responses.len(), expected.len());
    for ((item, digest), bytes) in response.responses.iter().zip(&digests).zip(expected) {
        assert_eq!(item.digest.as_ref(), Some(digest));
        assert_eq!(
            item.status.as_ref().map_or(0, |status| status.code),
            0,
            "{item:?}"
        );
        assert_eq!(item.compressor, 0);
        assert_eq!(item.data.as_ref(), *bytes);
    }
}

async fn count(address: SocketAddrV4, counter: &str) -> usize {
    timeout(CLEANUP, async {
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket
            .write_all(
                format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = String::new();
        socket
            .take(16 << 10)
            .read_to_string(&mut response)
            .await
            .unwrap();
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        let prefix = format!("forge_mirror_{counter}_total{{group=\"0\"}} ");
        response
            .lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .expect("repair fixture counter")
            .parse()
            .unwrap()
    })
    .await
    .expect("metrics deadline")
}

#[tokio::test]
async fn repair_completes_before_two_held_foreground_uploads_are_released() {
    exercise(false).await;
}

#[tokio::test]
async fn repair_defers_with_three_held_uploads_and_runs_when_one_releases() {
    exercise(true).await;
}

async fn exercise(check_deferral: bool) {
    let root = TestRoot::new().unwrap();
    let actions = root.store("authority").unwrap();
    let paths = ["first", "second", "returning"].map(|name| root.store(name).unwrap());
    let [mut first, mut second, mut returning] =
        paths.each_ref().map(|path| start_owner(&root, path, 0));
    let peers = [
        first.ready.address,
        second.ready.address,
        returning.ready.address,
    ];
    let mut command = root.router(&actions, 0, &[peers.map(|address| address.port())]);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_INVENTORY_PORT", "0");
    let mut router = root
        .start(command, START)
        .expect("start verification authority");
    let channel = connect(router.ready.address).await;
    let metrics = router.ready.inventory.unwrap();

    let mut writes = JoinSet::new();
    let [keep_a, keep_b, probe_a, probe_b] = [FOREGROUND[0], FOREGROUND[1], PROBES[0], PROBES[1]]
        .map(|bytes| Held::start(writes.len(), bytes, channel.clone(), &mut writes));
    // The queue is still empty here, so all four slots belong to the uploads.
    wait_for_four_slots(&channel).await;
    crash(&mut returning);
    acknowledge_degraded(&channel).await;
    assert_eq!(count(metrics, "degraded_write_items").await, 1);
    assert_eq!(count(metrics, "repair_completions").await, 0);

    release_probe(&mut writes, probe_a, 2).await;
    let third = if check_deferral {
        Some(probe_b)
    } else {
        release_probe(&mut writes, probe_b, 3).await;
        None
    };
    returning = start_owner(&root, &paths[2], peers[2].port());
    assert_eq!(returning.ready.address, peers[2]);
    if let Some(third) = third {
        let deferrals = count(metrics, "repair_transfer_deferrals").await;
        timeout(RPC, async {
            loop {
                assert_eq!(count(metrics, "repair_completions").await, 0);
                assert!(!third.task.is_finished());
                if count(metrics, "repair_transfer_deferrals").await > deferrals {
                    break;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("worker did not defer repair with three occupied slots");
        release_probe(&mut writes, third, 3).await;
    }

    // Both probes have released their permits. Complete repair with the two
    // real uploads still waiting for their final frames.
    timeout(REPAIR, async {
        loop {
            let completed = count(metrics, "repair_completions").await;
            assert!(completed <= 1);
            if completed == 1 {
                break;
            }
            assert!(!keep_a.task.is_finished() && !keep_b.task.is_finished());
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("repair did not complete while two foreground uploads held transfer permits");
    verify(peers[2], &[DEBT]).await;

    keep_a.release(true);
    keep_b.release(true);
    let mut ended = [false; 2];
    for _ in 0..2 {
        let (index, result) = timeout(RPC, writes.join_next())
            .await
            .expect("foreground deadline")
            .unwrap()
            .unwrap();
        assert!(index < FOREGROUND.len());
        assert!(!std::mem::replace(&mut ended[index], true));
        assert_eq!(
            result.expect("foreground upload committed"),
            FOREGROUND[index].len() as i64
        );
    }
    for peer in peers {
        verify(peer, &[DEBT, FOREGROUND[0], FOREGROUND[1]]).await;
    }
    assert_eq!(count(metrics, "degraded_write_items").await, 1);
    crash(&mut router);
    let store = Store::open(&actions, 16 << 20, 1024, 4096).expect("inspect stopped repair ledger");
    assert!(store.pending_repairs(None).unwrap().is_empty());
    for owner in [&mut first, &mut second, &mut returning] {
        crash(owner);
    }
}

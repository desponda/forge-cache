//! Two real uploads contend for one object slot while a third connection
//! cancels before request EOF. The wire barrier establishes upload overlap.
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
#[path = "../examples/forge-verify/operator/shutdown/h2_observer.rs"]
mod h2_observer;

use hyper_util::rt::TokioIo;
use sha2::{Digest, Sha256};
use std::{
    future::Future, io, net::SocketAddrV4, os::unix::process::ExitStatusExt, path::Path,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    net::TcpStream,
    sync::{mpsc, watch},
    task::JoinSet,
    time::timeout,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use tower::service_fn;
use wire::google::bytestream::{
    QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
};

const START: Duration = Duration::from_secs(8);
const RPC: Duration = Duration::from_secs(8);
const HELD: Duration = Duration::from_secs(24);
const FRAME: usize = 64 << 10;
type Client = ByteStreamClient<Channel>;

struct Blob {
    bytes: Vec<u8>,
    name: String,
}

impl Blob {
    fn new(tag: u8, size: usize) -> Self {
        let bytes: Vec<_> = (0..size)
            .map(|i| tag.wrapping_add((i ^ (i >> 8) ^ (i >> 16)) as u8))
            .collect();
        let name = format!("blobs/{:x}/{size}", Sha256::digest(&bytes));
        Self { bytes, name }
    }

    fn upload_name(&self) -> String {
        format!("uploads/final-object-slot/{}", self.name)
    }

    fn frames(&self) -> Vec<WriteRequest> {
        let count = self.bytes.len().div_ceil(FRAME);
        self.bytes
            .chunks(FRAME)
            .enumerate()
            .map(|(index, bytes)| WriteRequest {
                resource_name: if index == 0 {
                    self.upload_name()
                } else {
                    String::new()
                },
                write_offset: (index * FRAME) as i64,
                finish_write: index + 1 == count,
                data: bytes.to_vec(),
            })
            .collect()
    }

    fn size(&self) -> i64 {
        self.bytes.len() as i64
    }
}

fn start(root: &TestRoot, dir: &Path, strict: bool) -> Service {
    let mut command = root.owner(dir, 0);
    command
        .env("FORGE_MAX_OBJECTS", "2")
        .env("TOKIO_WORKER_THREADS", "2");
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START).expect("owner readiness")
}

async fn bounded<T>(call: impl Future<Output = T>) -> T {
    timeout(RPC, call).await.expect("fixture RPC deadline")
}

async fn plain(address: SocketAddrV4) -> Client {
    Client::new(
        bounded(
            Endpoint::from_shared(format!("http://{address}"))
                .unwrap()
                .connect(),
        )
        .await
        .unwrap(),
    )
}

async fn observed(address: SocketAddrV4) -> (Client, watch::Receiver<h2_observer::Observation>) {
    let socket = bounded(TcpStream::connect(address)).await.unwrap();
    let (socket, trace) = h2_observer::Observed::new(socket);
    let mut socket = Some(socket);
    let connector = service_fn(move |_| {
        let next = socket.take();
        async move {
            next.map(TokioIo::new)
                .ok_or_else(|| io::Error::other("unexpected upload reconnect"))
        }
    });
    let channel = bounded(
        Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_with_connector(connector),
    )
    .await
    .unwrap();
    (Client::new(channel), trace)
}

async fn write(client: &mut Client, blob: &Blob) -> Result<i64, Status> {
    let mut request = Request::new(tokio_stream::iter(blob.frames()));
    request.set_timeout(RPC);
    Ok(bounded(client.write(request))
        .await?
        .into_inner()
        .committed_size)
}

async fn verify(client: &mut Client, blob: &Blob, exists: bool) {
    let status = bounded(client.query_write_status(QueryWriteStatusRequest {
        resource_name: blob.upload_name(),
    }))
    .await;
    let read = bounded(client.read(ReadRequest {
        resource_name: blob.name.clone(),
        read_offset: 0,
        read_limit: 0,
    }))
    .await;
    if !exists {
        assert_eq!(status.unwrap_err().code(), Code::NotFound);
        assert_eq!(read.unwrap_err().code(), Code::NotFound);
        return;
    }
    let status = status.unwrap().into_inner();
    assert_eq!(
        (status.complete, status.committed_size),
        (true, blob.size())
    );
    bounded(async {
        let mut stream = read.unwrap().into_inner();
        let mut remaining = blob.bytes.as_slice();
        while let Some(frame) = stream.message().await.unwrap() {
            assert!(!frame.data.is_empty() && remaining.starts_with(&frame.data));
            remaining = &remaining[frame.data.len()..];
        }
        assert!(remaining.is_empty(), "short clean read");
    })
    .await;
}

#[tokio::test]
async fn cancelled_upload_does_not_steal_the_final_object_slot_across_connections() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let mut owner = start(&root, &dir, false);
    let address = owner.ready.address;
    let mut audit = plain(address).await;
    let seed = Blob::new(9, 43);
    assert_eq!(write(&mut audit, &seed).await.unwrap(), seed.size());
    let contenders = [11, 12, 13].map(|tag| Blob::new(tag, 4 * FRAME + 17));
    let mut tasks = JoinSet::new();
    let mut eof = Vec::with_capacity(3);
    let mut observed_lanes = Vec::with_capacity(3);
    let mut cancellation = None;

    let (first, second, third) =
        tokio::join!(observed(address), observed(address), observed(address));
    for (lane, ((mut client, trace), blob)) in [first, second, third]
        .into_iter()
        .zip(&contenders)
        .enumerate()
    {
        let (tx, rx) = mpsc::channel(5);
        for frame in blob.frames() {
            tx.try_send(frame).unwrap();
        }
        let mut request = Request::new(ReceiverStream::new(rx));
        request.set_timeout(HELD);
        if lane == 2 {
            cancellation = Some(request.cancellation_handle());
        }
        tasks.spawn(async move {
            (
                lane,
                client
                    .write(request)
                    .await
                    .map(|reply| reply.into_inner().committed_size),
            )
        });
        eof.push(tx);
        observed_lanes.push(trace);
    }

    bounded(async {
        for (lane, trace) in observed_lanes.iter_mut().enumerate() {
            // Stream credit proves the owner consumed DATA on each socket
            // while all three senders still withhold EOF.
            let received = trace
                .wait_for(|s| s.upload_credit > 0 || s.upload_headers || s.upload_reset)
                .await
                .unwrap();
            assert!(
                received.upload_credit > 0 && !received.upload_headers && !received.upload_reset,
                "lane {lane}: {received:?}"
            );
        }
        // None can publish while its sender withholds request EOF.
        for contender in &contenders {
            let error = audit
                .query_write_status(QueryWriteStatusRequest {
                    resource_name: contender.upload_name(),
                })
                .await
                .unwrap_err();
            assert_eq!(error.code(), Code::NotFound);
        }
    })
    .await;

    let cancelled_body = eof.pop().unwrap();
    cancellation.unwrap().cancel();
    drop(eof); // Release clean EOF for both contenders on different connections.
    let mut winner = None;
    let mut refused = false;
    bounded(async {
        while let Some(reply) = tasks.join_next().await {
            let (lane, result) = reply.unwrap();
            if lane == 2 {
                let error = result.expect_err("cancelled upload published an object");
                assert!(
                    matches!(error.code(), Code::Cancelled | Code::Aborted),
                    "{error}"
                );
            } else {
                match result {
                    Ok(size) => {
                        assert_eq!(size, contenders[lane].size());
                        assert!(winner.replace(lane).is_none(), "both contenders committed");
                    }
                    Err(error) => {
                        assert_eq!(error.code(), Code::ResourceExhausted, "{error}");
                        assert_eq!(error.message(), "cache full");
                        assert!(!refused, "both contenders were refused");
                        refused = true;
                    }
                }
            }
        }
    })
    .await;
    drop(cancelled_body); // The cancelled request never sent clean EOF.
    let winner = winner.expect("exactly one contender must commit");
    assert!(refused, "the other contender must be refused");

    verify(&mut audit, &contenders[2], false).await;
    verify(&mut audit, &contenders[winner], true).await;
    assert_eq!(
        write(&mut audit, &contenders[winner]).await.unwrap(),
        contenders[winner].size()
    );
    let error = write(&mut audit, &contenders[2]).await.unwrap_err();
    assert_eq!(error.code(), Code::ResourceExhausted);
    assert_eq!(error.message(), "cache full");
    drop(audit);
    let exit = owner.crash(START).expect("kill and reap fixture owner");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");

    let mut reopened = start(&root, &dir, true);
    let mut audit = plain(reopened.ready.address).await;
    verify(&mut audit, &seed, true).await;
    for (lane, blob) in contenders.iter().enumerate() {
        verify(&mut audit, blob, lane == winner).await;
    }
    drop(audit);
    let exit = tokio::task::spawn_blocking(move || reopened.terminate(START))
        .await
        .unwrap()
        .expect("reap reopened owner");
    assert!(exit.status.success(), "{exit:?}");
}

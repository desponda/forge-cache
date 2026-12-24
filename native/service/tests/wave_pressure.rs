#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

//! Exercise cancellation and full permit reuse through the router's wire API.

#[allow(dead_code)] // This fixture uses the shared router lifecycle.
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Upstream protobuf comments.
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, net::Ipv4Addr, path::PathBuf, sync::Arc, time::Duration};
use support::{Service, TestRoot};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::{JoinSet, spawn_blocking},
    time::{sleep, timeout},
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Request, Response, Status, Streaming,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint, Server},
};
use wire::{
    build::bazel::remote::execution::v2::{
        GetCapabilitiesRequest, ServerCapabilities,
        capabilities_server::{Capabilities, CapabilitiesServer},
    },
    google::bytestream::{
        WriteRequest, WriteResponse,
        byte_stream_client::ByteStreamClient,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};

const PIN: &str = "x-forge-static-replica-v1";
const FRAME: usize = 64 << 10;
const PAYLOAD: usize = 512 << 10;
const OWNER_WINDOW: u32 = 128 << 10;
const TRANSFERS: usize = 4;
const EVENT_LIMIT: Duration = Duration::from_secs(2);
const RPC_LIMIT: Duration = Duration::from_secs(10);
const STARTUP_LIMIT: Duration = Duration::from_secs(10);
const CLEANUP_LIMIT: Duration = Duration::from_secs(4);

#[derive(Clone)]
struct Upload {
    name: String,
    data: Bytes,
}

impl Upload {
    fn new(tag: usize) -> Self {
        let data = Bytes::from(vec![tag as u8 + 1; PAYLOAD]);
        let name = format!(
            "uploads/wave-{tag}/blobs/{:x}/{PAYLOAD}",
            Sha256::digest(&data)
        );
        Self { name, data }
    }

    fn frames(self) -> impl Iterator<Item = WriteRequest> {
        (0..PAYLOAD).step_by(FRAME).map(move |offset| {
            let end = (offset + FRAME).min(PAYLOAD);
            WriteRequest {
                resource_name: if offset == 0 {
                    self.name.clone()
                } else {
                    String::new()
                },
                write_offset: offset as i64,
                finish_write: end == PAYLOAD,
                data: self.data[offset..end].to_vec(),
            }
        })
    }
}

struct Attempt {
    tag: usize,
    member: usize,
    release: oneshot::Sender<()>,
    done: oneshot::Receiver<bool>,
}

impl Attempt {
    async fn assert_cancelled(mut self) {
        // Keep the gate alive. The router has to cancel the RPC itself.
        let committed = timeout(EVENT_LIMIT, &mut self.done)
            .await
            .unwrap_or_else(|_| panic!("cancelled upload still active on member {}", self.member))
            .unwrap();
        assert!(!committed, "cancelled upload reached commit");
    }

    fn release(self) -> oneshot::Receiver<bool> {
        self.release.send(()).expect("release live upstream upload");
        self.done
    }
}

struct Completion {
    done: Option<oneshot::Sender<bool>>,
    committed: bool,
}

impl Drop for Completion {
    fn drop(&mut self) {
        if let Some(done) = self.done.take() {
            let _ = done.send(self.committed);
        }
    }
}

#[derive(Clone)]
struct Replica {
    member: usize,
    identity: MetadataValue<Ascii>,
    expected: Arc<[Upload; TRANSFERS + 1]>,
    attempts: mpsc::Sender<Attempt>,
}

#[tonic::async_trait]
impl Capabilities for Replica {
    async fn get_capabilities(
        &self,
        _: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        let mut reply = Response::new(ServerCapabilities::default());
        reply.metadata_mut().insert(PIN, self.identity.clone());
        Ok(reply)
    }
}

#[tonic::async_trait]
impl ByteStream for Replica {
    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        if request.metadata().get(PIN) != Some(&self.identity) {
            return Err(Status::failed_precondition("missing fixture replica pin"));
        }
        let mut input = request.into_inner();
        let first = input
            .message()
            .await?
            .ok_or_else(|| Status::data_loss("missing first frame"))?;
        let (tag, expected) = self
            .expected
            .iter()
            .enumerate()
            .find(|(_, upload)| upload.name == first.resource_name)
            .ok_or_else(|| Status::data_loss("unexpected fixture resource name"))?;
        let mut offset = 0;
        check_frame(first, &expected.data, &mut offset)?;

        let (release, gated) = oneshot::channel();
        let (done, receive) = oneshot::channel();
        let mut completion = Completion {
            done: Some(done),
            committed: false,
        };
        self.attempts
            .try_send(Attempt {
                tag,
                member: self.member,
                release,
                done: receive,
            })
            .map_err(|_| Status::resource_exhausted("fixture attempt queue full or closed"))?;

        // Do not poll the body while gated. The payload exceeds the stream
        // window, so the router cannot simply drain the upstream upload.
        gated
            .await
            .map_err(|_| Status::cancelled("fixture gate dropped"))?;
        while let Some(frame) = input.message().await? {
            if !frame.resource_name.is_empty() {
                return Err(Status::data_loss("unexpected repeated resource name"));
            }
            check_frame(frame, &expected.data, &mut offset)?;
        }
        if offset != PAYLOAD {
            return Err(Status::data_loss("short fixture upload"));
        }
        completion.committed = true;
        Ok(Response::new(WriteResponse {
            committed_size: offset as i64,
        }))
    }
}

fn check_frame(frame: WriteRequest, expected: &[u8], offset: &mut usize) -> Result<(), Status> {
    let end = *offset + frame.data.len();
    if frame.write_offset != *offset as i64
        || frame.data.is_empty()
        || frame.data.len() > FRAME
        || expected.get(*offset..end) != Some(&frame.data)
        || frame.finish_write != (end == expected.len())
    {
        return Err(Status::data_loss("unexpected fixture upload bytes"));
    }
    *offset = end;
    Ok(())
}

struct Fixture {
    router: Service,
    directory: PathBuf,
    peers: JoinSet<()>,
    attempts: mpsc::Receiver<Attempt>,
    client: ByteStreamClient<Channel>,
    uploads: Arc<[Upload; TRANSFERS + 1]>,
}

impl Fixture {
    async fn start(parallel: bool) -> Self {
        let uploads = Arc::new(std::array::from_fn(Upload::new));
        let (send, attempts) = mpsc::channel(24);
        let mut peers = JoinSet::new();
        let mut ports = [0; 3];
        for (member, port) in ports.iter_mut().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let replica = Replica {
                member,
                identity: format!("{:064x}", member + 1).parse().unwrap(),
                expected: uploads.clone(),
                attempts: send.clone(),
            };
            peers.spawn(async move {
                Server::builder()
                    .initial_stream_window_size(OWNER_WINDOW)
                    .initial_connection_window_size(OWNER_WINDOW * TRANSFERS as u32)
                    .timeout(RPC_LIMIT)
                    .add_service(CapabilitiesServer::new(replica.clone()))
                    .add_service(ByteStreamServer::new(replica))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .expect("serve synthetic upload replica");
            });
        }
        drop(send);

        let (router, directory) = spawn_blocking(move || {
            let root = TestRoot::new().unwrap();
            let action_dir = root.store("router").unwrap();
            let mut command = root.router(&action_dir, 0, &[ports]);
            if parallel {
                command.env("FORGE_CLUSTER_PARALLEL", "1");
            }
            let router = root
                .start(command, STARTUP_LIMIT)
                .expect("start supervised router");
            (router, action_dir.parent().unwrap().to_owned())
        })
        .await
        .unwrap();
        let channel = Endpoint::from_shared(format!("http://{}", router.ready.address))
            .unwrap()
            .connect_timeout(EVENT_LIMIT)
            .connect()
            .await
            .expect("connect to router");
        Self {
            router,
            directory,
            peers,
            attempts,
            client: ByteStreamClient::new(channel),
            uploads,
        }
    }

    fn submit(
        &self,
        tasks: &mut JoinSet<(usize, Result<WriteResponse, Status>)>,
        tag: usize,
    ) -> tokio::task::AbortHandle {
        let upload = self.uploads[tag].clone();
        let mut client = self.client.clone();
        tasks.spawn(async move {
            let mut request = Request::new(tokio_stream::iter(upload.frames()));
            request.set_timeout(RPC_LIMIT);
            let response = timeout(RPC_LIMIT, client.write(request))
                .await
                .expect("downstream upload deadline")
                .map(Response::into_inner);
            (tag, response)
        })
    }

    async fn next_attempt(&mut self) -> Attempt {
        timeout(EVENT_LIMIT, self.attempts.recv())
            .await
            .expect("expected upstream upload")
            .expect("replica servers stopped")
    }

    async fn finish(self) {
        let Self {
            mut router,
            directory,
            mut peers,
            ..
        } = self;
        let exit = spawn_blocking(move || router.terminate(CLEANUP_LIMIT))
            .await
            .unwrap()
            .expect("reap router after upload pressure");
        assert!(exit.status.success(), "{exit:?}");
        timeout(CLEANUP_LIMIT, async {
            while directory
                .try_exists()
                .expect("check supervised scratch root")
            {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("supervisor did not remove scratch root");
        timeout(CLEANUP_LIMIT, peers.shutdown())
            .await
            .expect("stop fixture peers");
    }
}

async fn exercise(parallel: bool) {
    let mut fixture = Fixture::start(parallel).await;
    let mut tasks = JoinSet::new();
    let cancel = fixture.submit(&mut tasks, 0);
    let mut abandoned = BTreeMap::new();
    for _ in 0..if parallel { 3 } else { 1 } {
        let attempt = fixture.next_attempt().await;
        assert_eq!(attempt.tag, 0);
        assert!(abandoned.insert(attempt.member, attempt).is_none());
    }
    let members: Vec<_> = abandoned.keys().copied().collect();
    assert_eq!(members, if parallel { vec![0, 1, 2] } else { vec![0] });

    // Hold the first wave while the overlapping upload starts. Even in
    // parallel mode the second wave must begin on just the first owner.
    fixture.submit(&mut tasks, 1);
    let survivor = fixture.next_attempt().await;
    assert_eq!((survivor.tag, survivor.member), (1, 0));
    assert!(
        timeout(Duration::from_millis(150), fixture.attempts.recv())
            .await
            .is_err(),
        "another owner was contacted before the serial attempt was released"
    );
    cancel.abort();
    let cancelled = timeout(EVENT_LIMIT, tasks.join_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(cancelled.is_cancelled());
    for attempt in abandoned.into_values() {
        attempt.assert_cancelled().await;
    }

    // Refill every transfer slot, including the still-open survivor. Hold
    // all four bodies at each successive member before granting any credit.
    // One leaked owner permit would prevent this complete set from opening.
    let mut held = BTreeMap::from([((1, 0), survivor)]);
    for tag in 2..=TRANSFERS {
        fixture.submit(&mut tasks, tag);
    }
    let mut replies = Vec::new();
    for member in 0..3 {
        while (1..=TRANSFERS).any(|tag| !held.contains_key(&(tag, member))) {
            let attempt = fixture.next_attempt().await;
            assert!(
                (1..=TRANSFERS).contains(&attempt.tag),
                "cancelled upload was replayed"
            );
            assert!(
                attempt.member >= member,
                "an earlier member got a duplicate upload"
            );
            assert!(
                held.insert((attempt.tag, attempt.member), attempt)
                    .is_none()
            );
        }
        for tag in 1..=TRANSFERS {
            replies.push(held.remove(&(tag, member)).unwrap().release());
        }
    }
    assert!(held.is_empty());
    for reply in replies {
        assert!(
            timeout(EVENT_LIMIT, reply).await.unwrap().unwrap(),
            "replica did not consume the exact payload"
        );
    }
    let mut acknowledged = Vec::new();
    while let Some(result) = timeout(EVENT_LIMIT, tasks.join_next())
        .await
        .expect("fresh upload did not complete")
    {
        let (tag, response) = result.unwrap();
        assert_eq!(
            response
                .unwrap_or_else(|e| panic!("upload {tag}: {e}"))
                .committed_size,
            PAYLOAD as i64
        );
        acknowledged.push(tag);
    }
    acknowledged.sort_unstable();
    assert_eq!(acknowledged, (1..=TRANSFERS).collect::<Vec<_>>());
    assert!(matches!(
        fixture.attempts.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    fixture.finish().await;
}

#[tokio::test]
async fn serial_uploads_release_transfer_and_body_slots_after_cancellation() {
    exercise(false).await;
}

#[tokio::test]
async fn parallel_uploads_fall_back_and_release_all_slots_after_cancellation() {
    exercise(true).await;
}

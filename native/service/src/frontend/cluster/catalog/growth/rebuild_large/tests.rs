use super::*;
use crate::{
    bytestream::FRAME,
    cas_dir::Dir,
    frontend::cluster::connect_owner,
    incoming::{AdmissionLayer, large_member_pin, member_header},
    wire::google::bytestream::{
        ReadRequest, ReadResponse, WriteRequest, WriteResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use forge_service::store::OBJECT_LIMIT;
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{
    net::Ipv4Addr,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Streaming, codegen::BoxStream, transport::Server};

static FRAMES: [[u8; FRAME]; 3] = [[0xa7; FRAME], [0x42; FRAME], [0x81; FRAME]];
const WAIT: Duration = Duration::from_secs(20);

fn frames(size: usize) -> impl Iterator<Item = (usize, &'static [u8])> {
    (0..size)
        .step_by(FRAME)
        .enumerate()
        .map(move |(index, offset)| {
            (
                offset,
                &FRAMES[index % FRAMES.len()][..FRAME.min(size - offset)],
            )
        })
}

struct Owner {
    present: AtomicBool,
    fail_terminal: AtomicBool,
    refuse_write: std::sync::Mutex<Option<(&'static str, bool)>>,
    repair_on_miss: AtomicBool,
    reads: AtomicUsize,
    writes: AtomicUsize,
    size: usize,
    resource: String,
}

#[tonic::async_trait]
impl ByteStream for Arc<Owner> {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let request = request.into_inner();
        assert_eq!(request.resource_name, self.resource);
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        self.reads.fetch_add(1, Relaxed);
        if !self.present.load(Relaxed) {
            if self.repair_on_miss.swap(false, Relaxed) {
                self.present.store(true, Relaxed);
            }
            return Err(Status::not_found("fixture has no object"));
        }
        let frames = frames(self.size).map(|(_, bytes)| {
            Ok(ReadResponse {
                data: Bytes::from_static(bytes),
            })
        });
        let terminal = self
            .fail_terminal
            .load(Relaxed)
            .then(|| Err(Status::not_found("fixture refused after the payload")));
        Ok(Response::new(Box::pin(tokio_stream::iter(
            frames.chain(terminal),
        ))))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        self.writes.fetch_add(1, Relaxed);
        assert!(!self.present.load(Relaxed), "rewrote a verified replica");
        let mut body = request.into_inner();
        for (offset, expected) in frames(self.size) {
            let frame = body.message().await?.expect("complete payload");
            assert_eq!(frame.write_offset, offset as i64);
            assert_eq!(frame.finish_write, offset + expected.len() == self.size);
            assert_eq!(&frame.data[..], expected);
            if offset == 0 {
                assert_eq!(
                    frame.resource_name,
                    format!("uploads/rebuild/{}", self.resource)
                );
            } else {
                assert!(frame.resource_name.is_empty());
            }
        }
        assert!(body.message().await?.is_none());
        if let Some((reason, repaired)) = *self.refuse_write.lock().unwrap() {
            // Let the first verification probe see a clean miss. A
            // concurrent repair becomes visible only to the next probe.
            self.repair_on_miss.store(repaired, Relaxed);
            return Err(Status::resource_exhausted(reason));
        }
        self.present.store(true, Relaxed);
        Ok(Response::new(WriteResponse {
            committed_size: self.size as i64,
        }))
    }
}

struct Lab {
    _servers: JoinSet<()>,
    _dir: Dir,
    lease: SpoolLease,
    peers: [Frontend; 3],
    owners: [Arc<Owner>; 3],
    key: [u8; 32],
    size: u64,
}

impl Lab {
    async fn start(size: usize, present: [bool; 3]) -> Self {
        let dir = Dir::new();
        let lease = SpoolLease::open(&dir.0, 1, LARGE_OBJECT_LIMIT as u64).unwrap();
        let mut digest = Sha256::new();
        for (_, bytes) in frames(size) {
            digest.update(bytes);
        }
        let digest = digest.finalize();
        let resource = format!("blobs/{digest:x}/{size}");
        let owners = present.map(|present| {
            Arc::new(Owner {
                present: AtomicBool::new(present),
                fail_terminal: AtomicBool::new(false),
                refuse_write: std::sync::Mutex::new(None),
                repair_on_miss: AtomicBool::new(false),
                reads: AtomicUsize::new(0),
                writes: AtomicUsize::new(0),
                size,
                resource: resource.clone(),
            })
        });
        let mut servers = JoinSet::new();
        let mut peers: Vec<Frontend> = Vec::new();
        for (member, owner) in owners.iter().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let channel = connect_owner(listener.local_addr().unwrap().port()).unwrap();
            let mut peer = if let Some(first) = peers.first() {
                Frontend {
                    owner: channel,
                    ..first.clone()
                }
            } else {
                Frontend::new(channel, false)
            };
            let pin = member_header(&[member as u8 + 1; 32]);
            peer.replica = Some(large_member_pin(&pin));
            peers.push(peer);
            let owner = owner.clone();
            servers.spawn(async move {
                Server::builder()
                    .layer(AdmissionLayer::new(Some(pin)).for_large_owner())
                    .add_service(ByteStreamServer::new(owner))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
        }
        Self {
            _servers: servers,
            _dir: dir,
            lease,
            peers: peers.try_into().ok().unwrap(),
            owners,
            key: digest.into(),
            size: size as u64,
        }
    }

    async fn run(&self, candidate: usize) -> Result<usize, Status> {
        let transfers = &self.peers[0].transfers;
        let free = transfers.available_permits();
        let permit = transfers.clone().try_acquire_owned().unwrap();
        let result = timeout(
            WAIT,
            copy(
                &self.peers,
                candidate,
                self.key,
                self.size,
                permit,
                &self.lease,
            ),
        )
        .await
        .expect("fixture rebuild deadline");
        assert_eq!(transfers.available_permits(), free);
        assert!(self.lease.reserve(LARGE_OBJECT_LIMIT as u64).is_ok());
        result
    }

    fn reads(&self) -> [usize; 3] {
        self.owners
            .each_ref()
            .map(|owner| owner.reads.load(Relaxed))
    }

    fn writes(&self) -> [usize; 3] {
        self.owners
            .each_ref()
            .map(|owner| owner.writes.load(Relaxed))
    }
}

#[tokio::test]
async fn busy_rebuild_accepts_only_a_complete_concurrent_repair_without_replaying() {
    let lab = Lab::start(OBJECT_LIMIT + 37, [true, true, false]).await;
    let candidate = &lab.owners[2];
    *candidate.refuse_write.lock().unwrap() = Some(("upload staging busy", true));
    let files = lab.lease.files_created();
    assert_eq!(
        lab.run(2).await.unwrap(),
        0,
        "the repair performed the copy"
    );
    assert_eq!(lab.writes(), [0, 0, 1]);
    assert_eq!(lab.reads(), [1, 1, 3]);
    assert_eq!(lab.lease.files_created(), files + 1);

    // A failure after all DATA must still prevent progress.
    candidate.present.store(false, Relaxed);
    candidate.fail_terminal.store(true, Relaxed);
    assert_eq!(lab.run(2).await.unwrap_err().code(), Code::DataLoss);
    assert_eq!(lab.writes(), [0, 0, 2]);
    assert_eq!(lab.reads(), [2, 2, 6]);
}

#[tokio::test]
async fn occupied_staging_without_repair_returns_the_refusal_after_bounded_checks() {
    let lab = Lab::start(OBJECT_LIMIT + 37, [true, true, false]).await;
    *lab.owners[2].refuse_write.lock().unwrap() = Some(("upload staging busy", false));
    let error = lab.run(2).await.unwrap_err();
    assert_eq!(error.code(), Code::ResourceExhausted);
    assert_eq!(error.message(), "upload staging busy");
    assert_eq!(lab.reads(), [1, 1, 7]);
    assert_eq!(lab.writes(), [0, 0, 1]);
}

#[tokio::test]
async fn unrelated_capacity_refusals_stop_rebuild_without_more_io() {
    let lab = Lab::start(OBJECT_LIMIT + 37, [true, true, false]).await;
    *lab.owners[2].refuse_write.lock().unwrap() = Some(("owner quota exhausted", true));
    let error = lab.run(2).await.unwrap_err();
    assert_eq!(error.code(), Code::ResourceExhausted);
    assert_eq!(error.message(), "owner quota exhausted");
    assert_eq!(lab.reads(), [1; 3]);
    assert_eq!(lab.writes(), [0, 0, 1]);
}

#[tokio::test]
async fn candidate_alone_cannot_supply_rebuild_bytes() {
    let lab = Lab::start(FRAME + 37, [false, true, false]).await;
    let initial_files = lab.lease.files_created();
    let error = lab.run(1).await.unwrap_err();
    assert_eq!(error.code(), Code::NotFound);
    assert_eq!(error.message(), "no verified large rebuild survivor");
    assert_eq!(lab.reads(), [1, 0, 1]);
    assert_eq!(lab.writes(), [0; 3]);
    assert_eq!(lab.lease.files_created(), initial_files);
}

#[tokio::test]
async fn streamed_rebuild_reuses_one_survivor_for_two_exact_misses() {
    let lab = Lab::start(OBJECT_LIMIT + 37, [false, false, true]).await;
    let initial_files = lab.lease.files_created();
    assert_eq!(lab.run(0).await.unwrap(), 2);
    assert_eq!(lab.reads(), [2, 2, 1]);
    assert_eq!(lab.writes(), [1, 1, 0]);
    assert_eq!(lab.lease.files_created(), initial_files + 1);
}

#[tokio::test]
async fn small_rebuild_requires_clean_terminal_status_before_write_and_on_readback() {
    let lab = Lab::start(FRAME + 37, [true, true, false]).await;
    let candidate = &lab.owners[2];
    lab.owners[1].fail_terminal.store(true, Relaxed);
    let error = lab.run(2).await.unwrap_err();
    assert_eq!(error.code(), Code::DataLoss);
    assert_eq!(lab.reads(), [1, 1, 0]);
    assert_eq!(lab.writes(), [0; 3]);

    // The second attempt receives a real write ACK, but the readback's
    // contradictory terminal status must still prevent completion.
    lab.owners[1].fail_terminal.store(false, Relaxed);
    candidate.fail_terminal.store(true, Relaxed);
    let error = lab.run(2).await.unwrap_err();
    assert_eq!(error.code(), Code::DataLoss);
    assert_eq!(lab.writes(), [0, 0, 1]);

    // The exact durable prefix is reverified. It must not be written again.
    candidate.fail_terminal.store(false, Relaxed);
    assert_eq!(lab.run(2).await.unwrap(), 0);
    assert_eq!(lab.reads(), [3, 3, 3]);
    assert_eq!(lab.writes(), [0, 0, 1]);
}

use super::*;
use crate::{
    api::{
        GetCapabilitiesRequest, ServerCapabilities,
        capabilities_server::{Capabilities, CapabilitiesServer},
    },
    bytestream::FRAME,
    cas_dir::Dir,
    frontend::cluster::{connect_owner, members::confirmed_large_pin_mismatch},
    incoming::{AdmissionLayer, REPLICA, large_member_pin, member_header},
    wire::{
        forge::migration::v1::{
            Entry,
            content_verifier_server::{ContentVerifier, ContentVerifierServer},
        },
        google::bytestream::{
            QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse,
            WriteRequest, WriteResponse,
            byte_stream_server::{ByteStream, ByteStreamServer},
        },
    },
};
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{
    net::Ipv4Addr,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Request, Response, Streaming,
    codegen::BoxStream,
    metadata::{Ascii, MetadataValue},
    transport::Server,
};

mod compact;

const SIZE: usize = OBJECT_LIMIT + 37;
static FRAME_DATA: [u8; FRAME] = [0x85; FRAME];
type Rpc<T> = Result<Response<T>, Status>;

fn frames() -> impl Iterator<Item = (usize, &'static [u8])> {
    (0..SIZE)
        .step_by(FRAME)
        .map(|offset| (offset, &FRAME_DATA[..FRAME.min(SIZE - offset)]))
}

fn digest() -> [u8; 32] {
    let mut hash = Sha256::new();
    for (_, data) in frames() {
        hash.update(data);
    }
    hash.finalize().into()
}

#[derive(Clone, Copy)]
enum Fault {
    None,
    Offline,
    BadCapabilities,
    BadTrailer,
    BadReadback,
    BadVerifyDigest,
    BadVerifyPin,
    VerifyUnimplemented,
    LostVerifyReadback,
}

struct Owner {
    present: AtomicBool,
    reads: AtomicUsize,
    read_bytes: AtomicUsize,
    writes: AtomicUsize,
    written_bytes: AtomicUsize,
    verifies: AtomicUsize,
    pin: MetadataValue<Ascii>,
    expected_name: String,
    expected_key: [u8; 32],
    fault: Fault,
}

#[tonic::async_trait]
impl Capabilities for Arc<Owner> {
    async fn get_capabilities(
        &self,
        _: Request<GetCapabilitiesRequest>,
    ) -> Rpc<ServerCapabilities> {
        if matches!(self.fault, Fault::Offline) {
            return Err(Status::unavailable("fixture owner offline"));
        }
        let mut caps = crate::capabilities();
        caps.cache_capabilities
            .as_mut()
            .unwrap()
            .max_cas_blob_size_bytes = match self.fault {
            Fault::BadCapabilities => OBJECT_LIMIT as i64,
            _ => LARGE_OBJECT_LIMIT as i64,
        };
        Ok(Response::new(caps))
    }
}

#[tonic::async_trait]
impl ContentVerifier for Arc<Owner> {
    async fn verify(&self, request: Request<Entry>) -> Rpc<Entry> {
        let mut pins = request.metadata().get_all(REPLICA).iter();
        assert_eq!(pins.next(), Some(&self.pin));
        assert!(pins.next().is_none());
        let mut entry = request.into_inner();
        assert_eq!(entry.digest.as_slice(), &self.expected_key);
        assert_eq!(entry.size, SIZE as u64);
        self.verifies.fetch_add(1, Relaxed);
        if matches!(self.fault, Fault::VerifyUnimplemented) {
            return Err(Status::unimplemented("fixture owner has no Verify service"));
        }
        if !self.present.load(Relaxed) {
            return Err(Status::not_found("fixture object missing"));
        }
        let mut pin = self.pin.clone();
        match self.fault {
            Fault::BadVerifyDigest => entry.digest[0] ^= 1,
            Fault::BadVerifyPin => {
                pin = large_member_pin(&member_header(&[99; 32]))
                    .to_str()
                    .unwrap()
                    .parse()
                    .unwrap();
            }
            Fault::LostVerifyReadback if self.writes.load(Relaxed) != 0 => {
                return Err(Status::unavailable("fixture lost the post-write proof"));
            }
            _ => {}
        }
        let mut reply = Response::new(entry);
        reply.metadata_mut().insert(REPLICA, pin);
        Ok(reply)
    }
}

#[tonic::async_trait]
impl ByteStream for Arc<Owner> {
    async fn read(&self, request: Request<ReadRequest>) -> Rpc<BoxStream<ReadResponse>> {
        let read = request.into_inner();
        assert_eq!(read.resource_name, self.expected_name);
        assert_eq!((read.read_offset, read.read_limit), (0, 0));
        self.reads.fetch_add(1, Relaxed);
        if !self.present.load(Relaxed) {
            return Err(Status::not_found("fixture object missing"));
        }
        let fail = matches!(self.fault, Fault::BadTrailer)
            || (matches!(self.fault, Fault::BadReadback) && self.writes.load(Relaxed) != 0);
        let owner = self.clone();
        let frames = frames().map(move |(_, data)| {
            owner.read_bytes.fetch_add(data.len(), Relaxed);
            Ok(ReadResponse {
                data: Bytes::from_static(data),
            })
        });
        let terminal = fail.then(|| Err(Status::not_found("fixture contradicts streamed bytes")));
        Ok(Response::new(Box::pin(tokio_stream::iter(
            frames.chain(terminal),
        ))))
    }

    async fn write(&self, request: Request<Streaming<WriteRequest>>) -> Rpc<WriteResponse> {
        self.writes.fetch_add(1, Relaxed);
        assert!(!self.present.load(Relaxed), "rewrote a verified replica");
        let mut body = request.into_inner();
        for (offset, expected) in frames() {
            let frame = body.message().await?.expect("complete replay body");
            assert_eq!(frame.write_offset, offset as i64);
            assert_eq!(frame.finish_write, offset + expected.len() == SIZE);
            assert_eq!(&frame.data[..], expected);
            self.written_bytes.fetch_add(frame.data.len(), Relaxed);
            if offset == 0 {
                assert_eq!(
                    frame.resource_name,
                    format!("uploads/repair/{}", self.expected_name)
                );
            } else {
                assert!(frame.resource_name.is_empty());
            }
        }
        assert!(body.message().await?.is_none());
        self.present.store(true, Relaxed);
        Ok(Response::new(WriteResponse {
            committed_size: SIZE as i64,
        }))
    }

    async fn query_write_status(
        &self,
        _: Request<QueryWriteStatusRequest>,
    ) -> Rpc<QueryWriteStatusResponse> {
        Err(Status::unimplemented("fixture"))
    }
}

struct Lab {
    _servers: JoinSet<()>,
    _dir: Dir,
    lease: SpoolLease,
    startup_files: usize,
    peers: [Frontend; 3],
    owners: [Arc<Owner>; 3],
    key: [u8; 32],
}

impl Lab {
    async fn start(initial: [(bool, Fault); 3]) -> Self {
        let dir = Dir::new();
        let lease = SpoolLease::open(&dir.0, 2, (SIZE * 2) as u64).unwrap();
        let key = digest();
        let owners = std::array::from_fn(|slot| {
            let (present, fault) = initial[slot];
            let pin = large_member_pin(&member_header(&[slot as u8 + 1; 32]));
            Arc::new(Owner {
                present: AtomicBool::new(present),
                reads: AtomicUsize::new(0),
                read_bytes: AtomicUsize::new(0),
                writes: AtomicUsize::new(0),
                written_bytes: AtomicUsize::new(0),
                verifies: AtomicUsize::new(0),
                pin: pin.to_str().unwrap().parse().unwrap(),
                expected_name: blob_name(key, SIZE as u64),
                expected_key: key,
                fault,
            })
        });
        let mut servers = JoinSet::new();
        let mut peers: Vec<Frontend> = Vec::with_capacity(3);
        for (slot, owner) in owners.iter().enumerate() {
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
            let identity = member_header(&[slot as u8 + 1; 32]);
            peer.replica = Some(large_member_pin(&identity));
            peers.push(peer);
            let owner = owner.clone();
            servers.spawn(async move {
                Server::builder()
                    .layer(AdmissionLayer::new(Some(identity)).for_large_owner())
                    .add_service(CapabilitiesServer::new(owner.clone()))
                    .add_service(ContentVerifierServer::new(owner.clone()))
                    .add_service(ByteStreamServer::new(owner))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
        }
        Self {
            _servers: servers,
            _dir: dir,
            // Count transfer scratch separately from the startup I/O probe.
            startup_files: lease.files_created(),
            lease,
            peers: peers.try_into().ok().unwrap(),
            owners,
            key,
        }
    }

    async fn copy(&self, first: usize, compact: bool) -> Result<usize, CopyFailure> {
        let verifies_before = self.verifies();
        let slots = &self.peers[0].transfers;
        let available = slots.available_permits();
        let permit = super::super::background_permit(slots).unwrap();
        let result = timeout(
            Duration::from_secs(30),
            copy_catalog(
                &self.peers,
                self.key,
                SIZE as u64,
                permit,
                &self.lease,
                first,
                compact,
            ),
        )
        .await
        .expect("streamed repair fixture deadline");
        assert_eq!(
            slots.available_permits(),
            available,
            "leaked transfer charge"
        );
        if !compact {
            assert_eq!(
                self.verifies(),
                verifies_before,
                "stock repair dispatched a compact proof"
            );
        }
        result
    }

    fn verifies(&self) -> [usize; 3] {
        self.owners
            .each_ref()
            .map(|owner| owner.verifies.load(Relaxed))
    }

    fn writes(&self) -> [usize; 3] {
        self.owners
            .each_ref()
            .map(|owner| owner.writes.load(Relaxed))
    }
}

#[tokio::test]
async fn large_repair_proves_a_missing_first_owner_and_checks_the_new_copy() {
    let lab = Lab::start([
        (false, Fault::None),
        (true, Fault::None),
        (true, Fault::None),
    ])
    .await;
    assert!(matches!(lab.copy(0, false).await, Ok(1)));
    assert_eq!(lab.writes(), [1, 0, 0]);
    assert_eq!(
        lab.owners.each_ref().map(|owner| owner.reads.load(Relaxed)),
        [2, 1, 1]
    );
}

#[tokio::test]
async fn large_repair_does_not_write_after_a_failed_probe_or_partial_read() {
    for fault in [Fault::Offline, Fault::BadCapabilities, Fault::BadTrailer] {
        let lab = Lab::start([(false, Fault::None), (true, Fault::None), (true, fault)]).await;
        let failure = lab.copy(0, false).await.expect_err("repair must refuse");
        assert_eq!(failure.member, 2);
        assert_eq!(lab.writes(), [0, 0, 0]);
        assert!(!confirmed_large_pin_mismatch(&failure.status));
        match fault {
            Fault::Offline => {
                assert_eq!(failure.status.code(), Code::Unavailable);
                assert!(
                    lab.owners
                        .iter()
                        .all(|owner| owner.reads.load(Relaxed) == 0)
                );
            }
            Fault::BadCapabilities | Fault::BadTrailer => {
                assert_eq!(failure.status.code(), Code::DataLoss);
            }
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn stale_owner_wire_refusal_blocks_large_and_buffered_repair_without_a_write() {
    let mut lab = Lab::start([
        (false, Fault::None),
        (true, Fault::None),
        (true, Fault::None),
    ])
    .await;
    lab.peers[2].replica = Some(large_member_pin(&member_header(&[99; 32])));
    let failure = lab.copy(0, false).await.expect_err("wrong pin must refuse");
    assert_eq!(failure.member, 2);
    // This error came from the real admission layer before dispatch, not
    // from a successful Capabilities response advertising a different pin.
    assert!(
        confirmed_large_pin_mismatch(&failure.status),
        "stale large repair did not recognize wire refusal: {}",
        failure.status
    );
    let permit = super::super::background_permit(&lab.peers[0].transfers).unwrap();
    let small = timeout(
        Duration::from_secs(3),
        copy_catalog(&lab.peers, lab.key, 97, permit, &lab.lease, 2, false),
    )
    .await
    .expect("buffered repair deadline")
    .expect_err("buffered repair must also refuse the stale pin");
    assert_eq!(small.member, 2);
    assert!(confirmed_large_pin_mismatch(&small.status));
    assert_eq!(small.status.code(), Code::Unavailable);
    assert_eq!(small.status.message(), crate::incoming::WRONG_MEMBER);
    assert_eq!(lab.writes(), [0, 0, 0]);
    assert_eq!(
        lab.owners.each_ref().map(|owner| owner.reads.load(Relaxed)),
        [0, 0, 0]
    );
}

#[tokio::test]
async fn large_repair_requires_post_write_proof_and_returns_headroom() {
    let lab = Lab::start([
        (false, Fault::BadReadback),
        (true, Fault::None),
        (true, Fault::None),
    ])
    .await;
    let first = lab.lease.create(SIZE as u64).unwrap();
    let second = lab.lease.create(SIZE as u64).unwrap();
    let failure = lab
        .copy(0, false)
        .await
        .expect_err("full scratch must refuse");
    assert_eq!(failure.status.code(), Code::ResourceExhausted);
    assert!(replay_fetch::is_local_failure(&failure.status));
    assert_eq!(lab.writes(), [0, 0, 0]);
    assert!(
        lab.owners
            .iter()
            .all(|owner| owner.reads.load(Relaxed) == 0)
    );
    drop((first, second));

    let failure = lab
        .copy(0, false)
        .await
        .expect_err("bad readback must refuse");
    assert_eq!(failure.member, 0);
    assert_eq!(failure.status.code(), Code::DataLoss);
    assert_eq!(lab.writes(), [1, 0, 0]);
    let _one = lab.lease.create(SIZE as u64).unwrap();
    let _two = lab.lease.create(SIZE as u64).unwrap();
}

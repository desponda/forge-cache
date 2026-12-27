use super::{Probe, inspect};
use crate::{
    frontend::{Frontend, cluster::connect_owner},
    incoming::{AdmissionLayer, large_member_pin, member_header},
    wire::google::bytestream::{
        ReadRequest, ReadResponse, WriteRequest, WriteResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tokio_stream::{StreamExt, wrappers::TcpListenerStream};
use tonic::{Code, Request, Response, Status, Streaming, codegen::BoxStream, transport::Server};

const CANDIDATE: usize = 1;
const FIRST: &[u8] = b"the source delivered this frame";
const LAST: &[u8] = b" and a distinct second frame";
const SIZE: u64 = (FIRST.len() + LAST.len()) as u64;
const WAIT: Duration = Duration::from_secs(20);

#[derive(Clone, Copy)]
enum Reply {
    Verified,
    Missing,
    Corrupt,
    Surplus,
    TerminalMissing,
    Stalled,
}

struct Owner {
    reply: Reply,
    resource: String,
    reads: AtomicUsize,
    writes: AtomicUsize,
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
        if matches!(self.reply, Reply::Missing) {
            return Err(Status::not_found("no object at this pin"));
        }
        let second = if matches!(self.reply, Reply::Corrupt) {
            let mut corrupt = LAST.to_vec();
            corrupt[0] ^= 1;
            Bytes::from(corrupt)
        } else {
            Bytes::from_static(LAST)
        };
        let frames = [
            Ok(ReadResponse {
                data: Bytes::from_static(FIRST),
            }),
            Ok(ReadResponse { data: second }),
        ];
        let terminal = match self.reply {
            Reply::Surplus => Some(Ok(ReadResponse {
                data: Bytes::from_static(b"x"),
            })),
            Reply::TerminalMissing => Some(Err(Status::not_found("late absence is not a miss"))),
            _ => None,
        };
        let body = tokio_stream::iter(frames.into_iter().chain(terminal));
        let stream: BoxStream<_> = if matches!(self.reply, Reply::Stalled) {
            Box::pin(body.chain(tokio_stream::pending()))
        } else {
            Box::pin(body)
        };
        Ok(Response::new(stream))
    }

    async fn write(
        &self,
        _: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        self.writes.fetch_add(1, Relaxed);
        Err(Status::internal("inspection must not write"))
    }
}

struct Lab {
    peers: [Frontend; 3],
    owners: [Arc<Owner>; 3],
    key: [u8; 32],
    _servers: JoinSet<()>,
}

impl Lab {
    async fn start(replies: [Reply; 3]) -> Self {
        let digest = Sha256::new()
            .chain_update(FIRST)
            .chain_update(LAST)
            .finalize();
        let owners = replies.map(|reply| {
            Arc::new(Owner {
                reply,
                resource: format!("blobs/{digest:x}/{SIZE}"),
                reads: AtomicUsize::new(0),
                writes: AtomicUsize::new(0),
            })
        });
        let mut servers = JoinSet::new();
        let mut peers = Vec::new();
        for (slot, owner) in owners.iter().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let channel = connect_owner(listener.local_addr().unwrap().port()).unwrap();
            let pin = member_header(&[slot as u8 + 1; 32]);
            let mut peer = Frontend::new(channel, false);
            peer.replica = Some(large_member_pin(&pin));
            peers.push(peer);
            let owner = Arc::clone(owner);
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
            peers: peers.try_into().ok().unwrap(),
            owners,
            key: digest.into(),
            _servers: servers,
        }
    }

    async fn run(&self) -> Result<Probe, Status> {
        let result = timeout(WAIT, inspect(&self.peers, CANDIDATE, self.key, SIZE))
            .await
            .expect("the probe must enforce its own deadline");
        assert_eq!(
            self.owners.each_ref().map(|o| o.writes.load(Relaxed)),
            [0; 3]
        );
        assert!(
            self.reads().iter().all(|&count| count <= 1),
            "probe retried a read"
        );
        result
    }

    fn reads(&self) -> [usize; 3] {
        self.owners
            .each_ref()
            .map(|owner| owner.reads.load(Relaxed))
    }
}

#[tokio::test]
async fn verifies_existing_candidate_or_retains_exact_verified_survivor_bytes() {
    use Reply::{Missing, Verified};
    let complete = Lab::start([Verified, Verified, Verified]).await;
    assert!(matches!(complete.run().await, Ok(Probe::Complete)));
    assert_eq!(complete.reads(), [1; 3]);

    let missing = Lab::start([Verified, Missing, Verified]).await;
    let Ok(Probe::MissingCandidate(bytes)) = missing.run().await else {
        panic!("expected verified survivor bytes for a clean candidate miss");
    };
    assert_eq!(bytes.as_ref(), [FIRST, LAST].concat().as_slice());
    assert_eq!(missing.reads(), [1; 3]);
}

#[tokio::test]
async fn candidate_bytes_cannot_substitute_for_either_missing_survivor() {
    use Reply::{Missing, Verified};
    for replies in [
        [Missing, Verified, Verified],
        [Verified, Verified, Missing],
        [Missing, Verified, Missing],
    ] {
        let lab = Lab::start(replies).await;
        assert!(matches!(lab.run().await, Ok(Probe::MissingSurvivor)));
        assert!(
            replies
                .iter()
                .zip(lab.reads())
                .any(|(reply, reads)| { matches!(reply, Missing) && reads == 1 }),
            "fallback requires an observed survivor miss"
        );
    }
}

#[tokio::test]
async fn invalid_or_incomplete_owner_streams_never_authorize_a_copy() {
    use Reply::{Corrupt, Stalled, Surplus, TerminalMissing, Verified};
    for (slot, bad) in [
        (0, Corrupt),
        (CANDIDATE, Surplus),
        (2, TerminalMissing),
        (CANDIDATE, Stalled),
    ] {
        let mut replies = [Verified; 3];
        replies[slot] = bad;
        let lab = Lab::start(replies).await;
        let error = lab
            .run()
            .await
            .err()
            .expect("invalid owner proof must fail");
        assert_ne!(
            error.code(),
            Code::NotFound,
            "a partial proof cannot be a miss"
        );
        assert_eq!(lab.reads()[slot], 1);
    }
}

#[tokio::test]
async fn probe_refuses_a_listener_that_does_not_match_its_pin() {
    let mut lab = Lab::start([Reply::Verified; 3]).await;
    lab.peers[CANDIDATE].replica = Some(large_member_pin(&member_header(&[9; 32])));
    let error = lab.run().await.err().expect("wrong pin must fail");
    assert_ne!(error.code(), Code::NotFound);
    assert_eq!(lab.reads()[CANDIDATE], 0, "wrong pin reached the owner");
}

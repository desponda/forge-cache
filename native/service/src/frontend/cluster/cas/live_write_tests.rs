use super::{
    super::{Authority, Placement, connect, rotation},
    *,
};
use crate::{
    incoming::REPLICA,
    wire::google::bytestream::{
        WriteRequest, WriteResponse,
        byte_stream_client::ByteStreamClient,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use api::{
    batch_update_blobs_request::Request as Put,
    content_addressable_storage_server::ContentAddressableStorageServer,
};
use std::{
    net::Ipv4Addr,
    sync::{Arc, Mutex},
};
use tokio::{net::TcpListener, task::JoinSet};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Streaming,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint, Server},
};

const STAYS: &[u8] = b"bridge-d";
const MOVES: &[u8] = b"bridge-a";
const REJECTED: &[u8] = b"bridge-b";

#[derive(Clone, Copy)]
enum Fault {
    None,
    RejectItem,
    WrongDigest,
    BadStatus,
    FailRpc,
    WrongSize,
}

#[derive(Debug, PartialEq)]
enum Visit {
    Batch(usize, Vec<Put>),
    Upload(usize, WriteRequest),
}

#[derive(Clone)]
struct Owner {
    member: usize,
    identity: MetadataValue<Ascii>,
    visits: Arc<Mutex<Vec<Visit>>>,
    fault: Fault,
}

impl Owner {
    fn record(&self, visit: Visit) -> Result<(), Status> {
        let mut visits = self.visits.lock().unwrap();
        if visits.len() == 12 {
            return Err(Status::internal("fixture visit limit"));
        }
        visits.push(visit);
        Ok(())
    }

    fn check_pin<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let mut pins = request.metadata().get_all(REPLICA).iter();
        if pins.next() != Some(&self.identity) || pins.next().is_some() {
            return Err(Status::failed_precondition("wrong fixture replica pin"));
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Owner {
    async fn batch_update_blobs(
        &self,
        request: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        self.check_pin(&request)?;
        let request = request.into_inner();
        assert!(request.instance_name.is_empty());
        assert_eq!(request.digest_function, 1);
        let writes = request.requests;
        let mut responses: Vec<_> = writes
            .iter()
            .map(|put| WriteItem {
                digest: put.digest.clone(),
                status: (matches!(self.fault, Fault::RejectItem) && put.data == REJECTED).then(
                    || crate::rpc::Status {
                        code: Code::ResourceExhausted as i32,
                        ..Default::default()
                    },
                ),
            })
            .collect();
        self.record(Visit::Batch(self.member, writes))?;
        match self.fault {
            Fault::FailRpc => return Err(Status::unavailable("destination unavailable")),
            Fault::WrongDigest => responses[0].digest.as_mut().unwrap().size_bytes += 1,
            Fault::BadStatus => {
                responses[0].status = Some(crate::rpc::Status {
                    code: 100,
                    ..Default::default()
                });
            }
            _ => {}
        }
        Ok(Response::new(api::BatchUpdateBlobsResponse { responses }))
    }
}

#[tonic::async_trait]
impl ByteStream for Owner {
    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        self.check_pin(&request)?;
        let mut frames = request.into_inner();
        let frame = frames.message().await?.expect("fixture upload frame");
        assert_eq!((frame.write_offset, frame.finish_write), (0, true));
        assert!(frames.message().await?.is_none());
        let size = frame.data.len() as i64;
        self.record(Visit::Upload(self.member, frame))?;
        match self.fault {
            Fault::FailRpc => Err(Status::unavailable("destination unavailable")),
            Fault::WrongSize => Ok(Response::new(WriteResponse {
                committed_size: size - 1,
            })),
            _ => Ok(Response::new(WriteResponse {
                committed_size: size,
            })),
        }
    }
}

struct Fixture {
    servers: JoinSet<()>,
    visits: Arc<Mutex<Vec<Visit>>>,
    router: Cluster,
}

impl Fixture {
    async fn start(fault: Fault) -> Self {
        let visits = Arc::new(Mutex::new(Vec::new()));
        let mut servers = JoinSet::new();
        let mut ports = [[0; 3]; 2];
        for (member, port) in ports.iter_mut().flatten().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let owner = Owner {
                member,
                identity: crate::incoming::member_header(&[member as u8 + 1; 32])
                    .to_str()
                    .unwrap()
                    .parse()
                    .unwrap(),
                visits: Arc::clone(&visits),
                fault: if member == 5 { fault } else { Fault::None },
            };
            servers.spawn(async move {
                Server::builder()
                    .add_service(ContentAddressableStorageServer::new(owner.clone()))
                    .add_service(ByteStreamServer::new(owner))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .expect("bridge fixture owner");
            });
        }
        let mut peers = connect(ports.into()).unwrap();
        for (member, peer) in peers.iter_mut().flatten().enumerate() {
            peer.replica = Some(crate::incoming::member_header(&[member as u8 + 1; 32]));
        }
        let initial = Placement::initial(1).unwrap();
        let expanded = initial.append(1).unwrap();
        // Fixed vectors from an independent ranking of all 65,536 buckets.
        for (payload, group) in [(STAYS, 0), (MOVES, 1), (REJECTED, 1)] {
            let key = Sha256::digest(payload).into();
            assert_eq!(expanded.route(&key), group);
        }
        let staging = Cluster {
            shards: Arc::new(peers.clone()),
            actions: Authority::Remote(Arc::new(peers[0][0].clone())),
            staging: None,
            debt: None,
            tolerate_one: false,
            early_fallback: false,
            local_verify: false,
            proofs: Arc::default(),
            waves: None,
            rotation: Arc::new(rotation::Rotation::new(2)),
            placement: Arc::new(expanded),
            metrics: None,
        };
        let router = Cluster {
            shards: Arc::new(vec![peers.remove(0)]),
            rotation: Arc::new(rotation::Rotation::new(1)),
            placement: Arc::new(initial),
            staging: Some(Arc::new(staging.clone())),
            ..staging
        };
        Self {
            servers,
            visits,
            router,
        }
    }

    async fn batch(&self, requests: Vec<Put>) -> Result<Vec<WriteItem>, Status> {
        let response = timeout_at(
            Instant::now() + Duration::from_secs(8),
            self.router
                .batch_update_blobs(Request::new(api::BatchUpdateBlobsRequest {
                    digest_function: 1,
                    requests,
                    ..Default::default()
                })),
        )
        .await
        .expect("bridge batch deadline")?;
        Ok(response.into_inner().responses)
    }

    async fn bytestream(&mut self) -> ByteStreamClient<Channel> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = self.router.clone();
        self.servers.spawn(async move {
            Server::builder()
                .add_service(ByteStreamServer::new(router))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .expect("bridge fixture ingress");
        });
        let channel = Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(8))
            .connect()
            .await
            .expect("bridge fixture connection");
        ByteStreamClient::new(channel)
    }

    async fn finish(mut self, expected: Vec<Visit>) {
        tokio::time::timeout(Duration::from_secs(2), self.servers.shutdown())
            .await
            .expect("stop bridge fixture servers");
        assert_eq!(*self.visits.lock().unwrap(), expected);
    }
}

fn put(data: &[u8]) -> Put {
    Put {
        digest: Some(api::Digest {
            hash: format!("{:x}", Sha256::digest(data)),
            size_bytes: data.len() as i64,
        }),
        data: data.to_vec(),
        ..Default::default()
    }
}

fn upload_frame(data: &[u8]) -> WriteRequest {
    let digest = put(data).digest.unwrap();
    WriteRequest {
        resource_name: format!("uploads/bridge/blobs/{}/{}", digest.hash, digest.size_bytes),
        finish_write: true,
        data: data.to_vec(),
        ..Default::default()
    }
}

#[tokio::test]
async fn destination_batch_results_filter_source_positions_without_reordering() {
    let fixture = Fixture::start(Fault::RejectItem).await;
    let [stay, moves, rejected] = [STAYS, MOVES, REJECTED].map(put);
    let mut invalid = moves.clone();
    invalid.data[0] ^= 1;
    let result = fixture
        .batch(vec![
            stay.clone(),
            rejected.clone(),
            moves.clone(),
            invalid,
            moves.clone(),
        ])
        .await
        .unwrap();
    assert_eq!(result.len(), 5);
    for ((item, put), expected) in result
        .into_iter()
        .zip([&stay, &rejected, &moves, &moves, &moves])
        .zip([
            Code::Ok,
            Code::ResourceExhausted,
            Code::Ok,
            Code::InvalidArgument,
            Code::Ok,
        ])
    {
        assert_eq!(item.digest, put.digest);
        assert_eq!(code(item.status.as_ref()), expected);
    }
    let expected = (3..6)
        .map(|i| Visit::Batch(i, vec![rejected.clone(), moves.clone(), moves.clone()]))
        .chain((0..3).map(|i| Visit::Batch(i, vec![stay.clone(), moves.clone(), moves.clone()])))
        .collect();
    fixture.finish(expected).await;
}

#[tokio::test]
async fn destination_batch_fatal_or_malformed_reply_prevents_source_dispatch() {
    for (fault, expected) in [
        (Fault::FailRpc, Code::Unavailable),
        (Fault::WrongDigest, Code::DataLoss),
        (Fault::BadStatus, Code::DataLoss),
    ] {
        let fixture = Fixture::start(fault).await;
        let moves = put(MOVES);
        let error = fixture.batch(vec![moves.clone()]).await.unwrap_err();
        assert_eq!(error.code(), expected);
        let stay = put(STAYS);
        let [reply]: [WriteItem; 1] = fixture
            .batch(vec![stay.clone()])
            .await
            .unwrap()
            .try_into()
            .unwrap();
        assert_eq!(reply.digest, stay.digest);
        assert_eq!(code(reply.status.as_ref()), Code::Ok);
        fixture
            .finish(
                (3..6)
                    .map(|i| Visit::Batch(i, vec![moves.clone()]))
                    .chain((0..3).map(|i| Visit::Batch(i, vec![stay.clone()])))
                    .collect(),
            )
            .await;
    }
}

#[tokio::test]
async fn bytestream_moving_upload_reaches_all_destinations_before_source() {
    let mut fixture = Fixture::start(Fault::None).await;
    let mut client = fixture.bytestream().await;
    let moving = upload_frame(MOVES);
    let staying = upload_frame(STAYS);
    for frame in [&moving, &staying] {
        let reply = client
            .write(tokio_stream::iter([frame.clone()]))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.committed_size, frame.data.len() as i64);
    }
    let expected = (3..6)
        .chain(0..3)
        .map(|i| Visit::Upload(i, moving.clone()))
        .chain((0..3).map(|i| Visit::Upload(i, staying.clone())))
        .collect();
    fixture.finish(expected).await;
}

#[tokio::test]
async fn bytestream_invalid_destination_acknowledgement_prevents_source_dispatch() {
    let mut fixture = Fixture::start(Fault::WrongSize).await;
    let mut client = fixture.bytestream().await;
    let frame = upload_frame(MOVES);
    let error = client
        .write(tokio_stream::iter([frame.clone()]))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::DataLoss);
    let staying = upload_frame(STAYS);
    let reply = client
        .write(tokio_stream::iter([staying.clone()]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.committed_size, staying.data.len() as i64);
    fixture
        .finish(
            (3..6)
                .map(|i| Visit::Upload(i, frame.clone()))
                .chain((0..3).map(|i| Visit::Upload(i, staying.clone())))
                .collect(),
        )
        .await;
}

#[tokio::test]
async fn expired_live_deadline_rejects_dispatch_and_cancels_pending_work() {
    let expired = Instant::now();
    assert_eq!(
        check_live_write_time(Some(expired)).unwrap_err().code(),
        Code::DeadlineExceeded
    );
    let pending = std::future::pending::<Result<(), Status>>();
    assert_eq!(
        live_write(expired, pending).await.unwrap_err().code(),
        Code::DeadlineExceeded
    );
}

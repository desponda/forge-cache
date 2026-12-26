//! Count actual pinned owner requests while exercising the router action RPC.
use super::*;
use crate::{
    api::{
        self,
        action_cache_server::ActionCache,
        batch_read_blobs_response,
        content_addressable_storage_server::{
            ContentAddressableStorage, ContentAddressableStorageServer,
        },
    },
    frontend::cluster::{catalog::base_router, connect_owner},
    incoming::{REPLICA, member_header},
    wire::google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use prost::bytes::Bytes;
use std::time::Duration;
use tokio::sync::Notify;
use tokio_stream::iter;
use tonic::codegen::BoxStream;

const FILES: usize = 8;
const FILE_BYTES: usize = 4096;

fn data(index: usize) -> Bytes {
    Bytes::from(vec![index as u8; FILE_BYTES])
}

fn digest(index: usize) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(data(index))),
        size_bytes: FILE_BYTES as i64,
    }
}

fn index_of(d: &api::Digest) -> usize {
    (0..FILES)
        .find(|&i| digest(i) == *d)
        .expect("fixture digest")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Healthy,
    Singleton,
    Publish,
    UnaryBusy,
    Corrupt,
    WrongMember,
    MissingReceipt,
    Pause,
}

#[derive(Default)]
struct Trace {
    batches: Vec<BTreeSet<usize>>,
    streams: Vec<(u8, usize)>,
}

#[derive(Clone)]
struct Owner {
    trace: Arc<Mutex<Trace>>,
    mode: Mode,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl Owner {
    fn pin<T>(&self, request: &Request<T>) -> Result<u8, Status> {
        let received = request.metadata().get(REPLICA).unwrap();
        let member = (1..=3)
            .find(|&i| received.as_encoded_bytes() == member_header(&[i; 32]).as_bytes())
            .expect("expected a standard owner pin");
        if self.mode == Mode::WrongMember {
            return Err(Status::unavailable(crate::incoming::WRONG_MEMBER));
        }
        Ok(member)
    }
}

#[tonic::async_trait]
impl ByteStream for Owner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let member = self.pin(&request)?;
        let name = &request.get_ref().resource_name;
        let index = (0..FILES)
            .find(|&i| *name == format!("blobs/{}/{}", digest(i).hash, FILE_BYTES))
            .expect("fixture resource");
        self.trace.lock().unwrap().streams.push((member, index));
        Ok(Response::new(Box::pin(iter([Ok(ReadResponse {
            data: data(index),
        })]))))
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Owner {
    async fn find_missing_blobs(
        &self,
        _: Request<api::FindMissingBlobsRequest>,
    ) -> Result<Response<api::FindMissingBlobsResponse>, Status> {
        panic!("unexpected presence probe");
    }

    async fn batch_update_blobs(
        &self,
        _: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        panic!("unexpected write");
    }

    async fn batch_read_blobs(
        &self,
        request: Request<api::BatchReadBlobsRequest>,
    ) -> Result<Response<api::BatchReadBlobsResponse>, Status> {
        self.pin(&request)?;
        let request = request.into_inner();
        assert_eq!(request.digest_function, 1);
        let indexes: Vec<_> = request.digests.iter().map(index_of).collect();
        {
            let mut trace = self.trace.lock().unwrap();
            assert!(trace.batches.len() < 3);
            let unique: BTreeSet<_> = indexes.iter().copied().collect();
            assert_eq!(unique.len(), indexes.len());
            trace.batches.push(unique);
        }
        if self.mode == Mode::Pause {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(Response::new(api::BatchReadBlobsResponse {
            responses: request
                .digests
                .into_iter()
                .zip(indexes)
                .map(|(digest, index)| batch_read_blobs_response::Response {
                    digest: Some(digest),
                    data: data(if self.mode == Mode::Corrupt && index == 0 {
                        1
                    } else {
                        index
                    }),
                    ..Default::default()
                })
                .collect(),
        }))
    }
}

async fn exercise(mode: Mode) {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let operator = &fixture.catalog;
    let blobs: Vec<Blob> = (0..FILES)
        .map(|i| (Sha256::digest(data(i)).into(), FILE_BYTES as u64))
        .collect();
    operator.publish(&blobs).await.unwrap();
    let width = if mode == Mode::Singleton { 1 } else { FILES };
    let result = api::ActionResult {
        output_files: (0..width)
            .map(|i| api::OutputFile {
                path: format!("out{i}"),
                digest: Some(digest(i)),
                ..Default::default()
            })
            .collect(),
        stdout_digest: Some(digest(0)),
        stderr_digest: Some(digest(0)),
        ..Default::default()
    };
    let encoded = result.encode_to_vec();
    if mode != Mode::Publish {
        operator.put_action(ACTION, 0, &encoded).await.unwrap();
    }
    if mode == Mode::MissingReceipt {
        // Simulate catalog damage outside the serving path. The owners
        // still serve every byte, but the router must refuse before I/O.
        let updates = [
            Op::delete(object(blobs[0])),
            Op::put(
                USAGE_KEY.to_vec(),
                usage([FILES as u64 - 1, 1, encoded.len() as u64]),
            ),
        ];
        let mut ledger = fixture.ledger();
        drop(ledger.apply_mutations(updates.into_iter().map(|op| op.op.unwrap())));
    }
    let epoch = operator.installed().unwrap().unwrap();
    let writer = Arc::new(Catalog::new(&operator.base).unwrap());
    let mut router = base_router(writer).unwrap();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let channel = connect_owner(listener.local_addr().unwrap().port()).unwrap();
    for peer in Arc::make_mut(&mut router.shards).iter_mut().flatten() {
        peer.owner = channel.clone();
        if mode == Mode::UnaryBusy {
            peer.unary = Arc::new(tokio::sync::Semaphore::new(0));
        }
    }
    let owner = Owner {
        trace: Arc::default(),
        mode,
        entered: Arc::default(),
        release: Arc::default(),
    };
    let mut servers = JoinSet::new();
    let serving = owner.clone();
    servers.spawn(async move {
        Server::builder()
            .add_service(ByteStreamServer::new(serving.clone()))
            .add_service(ContentAddressableStorageServer::new(serving))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let action_digest = Some(api::Digest {
        hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(ACTION)),
        size_bytes: 0,
    });
    let before = fixture.ledger().calls.writes;
    let lookup = async {
        if mode == Mode::Publish {
            router
                .update_action_result(Request::new(api::UpdateActionResultRequest {
                    action_digest,
                    digest_function: 1,
                    action_result: Some(result.clone()),
                    ..Default::default()
                }))
                .await
        } else {
            router
                .get_action_result(Request::new(api::GetActionResultRequest {
                    action_digest,
                    digest_function: 1,
                    ..Default::default()
                }))
                .await
        }
    };
    let (reply, ()) = tokio::time::timeout(Duration::from_secs(4), async {
        tokio::join!(lookup, async {
            if mode != Mode::Pause {
                return;
            }
            owner.entered.notified().await;
            // Finish a placement change while the former router view's
            // pinned owner response is held. Old bytes alone are insufficient.
            let enabled = epoch.routes.enable_turnover().unwrap();
            operator.advance(&epoch, &enabled, None).await.unwrap();
            owner.release.notify_one();
        })
    })
    .await
    .expect("bounded action lookup fixture");
    let trace = owner.trace.lock().unwrap();
    assert_eq!(
        trace.streams.len(),
        match mode {
            Mode::Singleton => 1,
            Mode::Publish => 3 * FILES,
            Mode::UnaryBusy => FILES,
            _ => 0,
        }
    );
    match mode {
        Mode::Healthy => {
            assert_eq!(reply.unwrap().into_inner(), result);
            assert_eq!(trace.batches, [(0..FILES).collect::<BTreeSet<_>>()]);
        }
        Mode::Singleton | Mode::UnaryBusy => {
            assert_eq!(reply.unwrap().into_inner(), result);
            assert!(trace.batches.is_empty());
        }
        Mode::Publish => {
            assert_eq!(reply.unwrap().into_inner(), result);
            assert!(trace.batches.is_empty());
            let expected: BTreeSet<_> = (1..=3)
                .flat_map(|member| (0..FILES).map(move |index| (member, index)))
                .collect();
            assert_eq!(
                trace.streams.iter().copied().collect::<BTreeSet<_>>(),
                expected
            );
        }
        Mode::Corrupt => {
            assert_eq!(reply.unwrap_err().code(), Code::DataLoss);
            assert_eq!(
                trace.batches,
                [
                    (0..FILES).collect::<BTreeSet<_>>(),
                    BTreeSet::from([0]),
                    BTreeSet::from([0]),
                ]
            );
        }
        Mode::WrongMember => {
            assert_eq!(reply.unwrap_err().code(), Code::Unavailable);
            assert!(trace.batches.is_empty());
        }
        Mode::MissingReceipt => {
            assert_eq!(reply.unwrap_err().code(), Code::NotFound);
            assert!(trace.batches.is_empty());
        }
        Mode::Pause => {
            assert_eq!(reply.unwrap_err().code(), Code::Aborted);
            assert_eq!(trace.batches.len(), 1);
        }
    }
    let after = fixture.ledger().calls.writes;
    assert_eq!(
        after.iter().sum::<usize>(),
        before.iter().sum::<usize>() + usize::from(matches!(mode, Mode::Pause | Mode::Publish))
    );
}

#[tokio::test]
async fn small_action_hit_reads_one_batch_for_eight_distinct_dependencies() {
    exercise(Mode::Healthy).await;
}

#[tokio::test]
async fn batch_action_hit_rejects_corrupt_wrong_owner_and_stale_proofs() {
    for mode in [
        Mode::Corrupt,
        Mode::WrongMember,
        Mode::MissingReceipt,
        Mode::Pause,
    ] {
        exercise(mode).await;
    }
}

#[tokio::test]
async fn batch_action_hit_uses_stream_proofs_when_unary_admission_is_busy() {
    exercise(Mode::UnaryBusy).await;
}

#[tokio::test]
async fn singleton_lookup_and_action_publication_keep_stream_proofs() {
    exercise(Mode::Singleton).await;
    exercise(Mode::Publish).await;
}

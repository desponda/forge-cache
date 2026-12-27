//! Count voter transactions and owner proofs through the ActionCache trait.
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
use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use tokio::time::timeout;
use tonic::codegen::BoxStream;

#[derive(Clone)]
struct Output {
    blob: Blob,
    digest: api::Digest,
    resource: String,
    bytes: Bytes,
}

fn hash(key: Key) -> String {
    format!("{:x}", sha2::digest::Output::<Sha256>::from(key))
}

fn outputs(width: u8) -> Vec<Output> {
    (0..width)
        .map(|index| {
            let bytes = Bytes::from(vec![index; 128 + usize::from(index)]);
            let key = Key::from(Sha256::digest(&bytes));
            let size = bytes.len();
            Output {
                blob: (key, size as u64),
                digest: api::Digest {
                    hash: hash(key),
                    size_bytes: size as i64,
                },
                resource: format!("blobs/{}/{size}", hash(key)),
                bytes,
            }
        })
        .collect()
}

#[derive(Clone)]
struct Owner {
    files: Arc<[Output]>,
    ledger: Arc<Mutex<Ledger>>,
    proofs_at: Arc<Mutex<Vec<usize>>>,
    lose_voters_after_admission: Arc<AtomicBool>,
    corrupt_stream: Arc<AtomicBool>,
}

impl Owner {
    fn record_proof<T>(&self, request: &Request<T>) {
        let pin = request.metadata().get(REPLICA).expect("explicit owner pin");
        assert!((1..=3).any(|i| pin.as_encoded_bytes() == member_header(&[i; 32]).as_bytes()));
        let mut ledger = self.ledger.lock().unwrap();
        let mut proofs = self.proofs_at.lock().unwrap();
        assert!(proofs.len() < 4, "unexpected additional owner proof");
        proofs.push(ledger.calls.reads);
        if self
            .lose_voters_after_admission
            .swap(false, Ordering::Relaxed)
        {
            // All dependencies can still return correct bytes. Voters become
            // unavailable before the response and hence before the final fence.
            ledger.fault = Fault::LoseReads;
        }
    }

    fn proof_count(&self) -> usize {
        self.proofs_at.lock().unwrap().len()
    }

    fn take_proofs(&self) -> Vec<usize> {
        std::mem::take(&mut *self.proofs_at.lock().unwrap())
    }
}

#[tonic::async_trait]
impl ByteStream for Owner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let [file] = self.files.as_ref() else {
            panic!("expected batched proof for the sixteen file case");
        };
        let read = request.get_ref();
        assert_eq!(read.resource_name, file.resource);
        assert_eq!((read.read_offset, read.read_limit), (0, 0));
        self.record_proof(&request);
        let data = if self.corrupt_stream.load(Ordering::Relaxed) {
            Bytes::from(vec![0xff; file.bytes.len()])
        } else {
            file.bytes.clone()
        };
        Ok(Response::new(Box::pin(tokio_stream::iter([Ok(
            ReadResponse { data },
        )]))))
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Owner {
    async fn find_missing_blobs(
        &self,
        _: Request<api::FindMissingBlobsRequest>,
    ) -> Result<Response<api::FindMissingBlobsResponse>, Status> {
        panic!("presence alone is insufficient for an action hit");
    }

    async fn batch_update_blobs(
        &self,
        _: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        panic!("a lookup must not write owner data");
    }

    async fn batch_read_blobs(
        &self,
        request: Request<api::BatchReadBlobsRequest>,
    ) -> Result<Response<api::BatchReadBlobsResponse>, Status> {
        let query = request.get_ref();
        assert_eq!(query.digest_function, 1);
        assert_eq!(self.files.len(), 16);
        assert_eq!(query.digests.len(), self.files.len());
        let mut seen = BTreeSet::new();
        let replies = query
            .digests
            .iter()
            .map(|digest| {
                assert!(seen.insert(&digest.hash), "duplicate output proof");
                let file = self
                    .files
                    .iter()
                    .find(|file| file.digest == *digest)
                    .expect("fixture digest");
                batch_read_blobs_response::Response {
                    digest: Some(digest.clone()),
                    data: file.bytes.clone(),
                    ..Default::default()
                }
            })
            .collect();
        self.record_proof(&request);
        Ok(Response::new(api::BatchReadBlobsResponse {
            responses: replies,
        }))
    }
}

#[tokio::test]
async fn repeat_file_action_hit_saves_one_read_only_transaction_and_reproves_outputs() {
    for width in [1, 16] {
        let fixture = Fixture::start_two_copy([0; 3]).await;
        let files = outputs(width);
        let result = api::ActionResult {
            output_files: files
                .iter()
                .enumerate()
                .map(|(index, file)| api::OutputFile {
                    path: format!("out{index}"),
                    digest: Some(file.digest.clone()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let dependencies: Vec<_> = files.iter().map(|file| file.blob).collect();
        fixture.catalog.publish(&dependencies).await.unwrap();

        let mut router =
            base_router(Arc::new(Catalog::new(&fixture.catalog.base).unwrap())).unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let channel = connect_owner(listener.local_addr().unwrap().port()).unwrap();
        for peer in Arc::make_mut(&mut router.shards).iter_mut().flatten() {
            peer.owner = channel.clone();
        }
        let owner = Owner {
            files: files.into(),
            ledger: fixture.ledger.clone(),
            proofs_at: Arc::default(),
            lose_voters_after_admission: Arc::default(),
            corrupt_stream: Arc::default(),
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

        let request = api::GetActionResultRequest {
            action_digest: Some(api::Digest {
                hash: hash(ACTION),
                size_bytes: 0,
            }),
            digest_function: 1,
            ..Default::default()
        };
        let lookup = || async {
            timeout(
                Duration::from_secs(5),
                router.get_action_result(Request::new(request.clone())),
            )
            .await
            .expect("bounded action lookup")
        };

        let observations = || {
            let ledger = fixture.ledger();
            (ledger.calls.reads, ledger.calls.writes)
        };
        let (reads, writes) = observations();
        assert_eq!(lookup().await.unwrap_err().code(), Code::NotFound);
        assert_eq!(observations(), (reads + 1, writes), "cold missing action");
        assert_eq!(owner.proof_count(), 0);
        fixture
            .catalog
            .put_action(ACTION, 0, &result.encode_to_vec())
            .await
            .unwrap();

        let writes = fixture.ledger().calls.writes;
        for (stage, admission_reads) in [("cold", 2), ("repeat", 1), ("repeat again", 1)] {
            let before = fixture.ledger().calls.reads;
            assert_eq!(
                lookup().await.unwrap().into_inner(),
                result,
                "{width} outputs, {stage}"
            );
            assert_eq!(
                owner.take_proofs(),
                [before + admission_reads],
                "{width} outputs, {stage}"
            );
            assert_eq!(
                fixture.ledger().calls.reads,
                before + admission_reads + 1,
                "{width} outputs, {stage}"
            );
        }

        // A warmed hint still needs a live metadata admission before owner I/O.
        fixture.fault(Fault::LoseReads);
        let before = fixture.ledger().calls.reads;
        assert_eq!(lookup().await.unwrap_err().code(), Code::Unavailable);
        assert_eq!(fixture.ledger().calls.reads, before + VOTERS.len());
        assert_eq!(owner.proof_count(), 0);
        fixture.fault(Fault::None);

        // Rewarm explicitly in case a failed admission evicted the hint.
        assert_eq!(lookup().await.unwrap().into_inner(), result);
        assert_eq!(owner.take_proofs().len(), 1);
        owner
            .lose_voters_after_admission
            .store(true, Ordering::Relaxed);
        let before = fixture.ledger().calls.reads;
        assert_eq!(lookup().await.unwrap_err().code(), Code::Unavailable);
        assert_eq!(owner.take_proofs(), [before + 1]);
        assert_eq!(fixture.ledger().calls.reads, before + 1 + VOTERS.len());

        if width == 1 {
            fixture.fault(Fault::None);
            assert_eq!(lookup().await.unwrap().into_inner(), result);
            assert_eq!(owner.take_proofs().len(), 1);
            owner.corrupt_stream.store(true, Ordering::Relaxed);
            assert_eq!(lookup().await.unwrap_err().code(), Code::DataLoss);
            assert!(
                owner.proof_count() > 0,
                "corruption must reach the active proof"
            );
        }
        let ledger = fixture.ledger();
        assert_eq!(ledger.calls.writes, writes, "every lookup is read-only");
    }
}

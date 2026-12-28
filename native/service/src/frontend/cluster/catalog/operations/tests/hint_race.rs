//! Warm action lookups must use current receipts and fresh pinned owner bytes.

use super::*;
use crate::{
    api::{self, action_cache_server::ActionCache},
    frontend::cluster::{Cluster, catalog::base_router, connect_owner},
    incoming::{REPLICA, member_header},
    wire::google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use prost::bytes::Bytes;
use std::time::Duration;
use tokio::time::timeout;
use tonic::codegen::BoxStream;

const WAIT: Duration = Duration::from_secs(5);
const ORIGINAL: &[u8] = b"original file bytes";
const REPLACEMENT: &[u8] = b"replaced file bytes";
const ACTION_SIZE: u64 = 1;

fn blob(bytes: &[u8]) -> Blob {
    (Sha256::digest(bytes).into(), bytes.len() as u64)
}

fn digest((key, size): Blob) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
        size_bytes: size as i64,
    }
}

fn action(file: &[u8]) -> api::ActionResult {
    api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "out".into(),
            digest: Some(digest(blob(file))),
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[derive(Clone, Default)]
struct Owner {
    visits: Arc<Mutex<Vec<Blob>>>,
}

#[tonic::async_trait]
impl ByteStream for Owner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let pin = request.metadata().get(REPLICA).expect("owner pin");
        assert!((1..=3).any(|i| pin.as_encoded_bytes() == member_header(&[i; 32]).as_bytes()));
        let request = request.into_inner();
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        let (item, data) = [ORIGINAL, REPLACEMENT]
            .into_iter()
            .map(|bytes| (blob(bytes), bytes))
            .find(|&(item, _)| {
                request.resource_name == format!("blobs/{}/{}", digest(item).hash, item.1)
            })
            .expect("lookup requested an unexpected payload");
        let mut visits = self.visits.lock().unwrap();
        assert!(visits.len() < 3, "unexpected owner retry loop");
        visits.push(item);
        Ok(Response::new(Box::pin(tokio_stream::iter([Ok(
            ReadResponse {
                data: Bytes::from_static(data),
            },
        )]))))
    }
}

struct Lab {
    fixture: Fixture,
    router: Cluster,
    owner: Owner,
    _server: JoinSet<()>,
}

impl Lab {
    async fn start() -> Self {
        let fixture = Fixture::start_two_copy([0; 3]).await;
        let operator = &fixture.catalog;
        operator
            .publish(&[blob(ORIGINAL), blob(REPLACEMENT)])
            .await
            .unwrap();
        operator
            .put_action(ACTION, ACTION_SIZE, &action(ORIGINAL).encode_to_vec())
            .await
            .unwrap();

        let mut router = base_router(Arc::new(Catalog::new(&operator.base).unwrap())).unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let channel = connect_owner(listener.local_addr().unwrap().port()).unwrap();
        for peer in Arc::make_mut(&mut router.shards).iter_mut().flatten() {
            peer.owner = channel.clone();
        }
        let owner = Owner::default();
        let serving = owner.clone();
        let mut servers = JoinSet::new();
        servers.spawn(async move {
            Server::builder()
                .add_service(ByteStreamServer::new(serving))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        Self {
            fixture,
            router,
            owner,
            _server: servers,
        }
    }

    async fn lookup(&self) -> Result<api::ActionResult, Status> {
        self.router
            .get_action_result(Request::new(api::GetActionResultRequest {
                action_digest: Some(digest((ACTION, ACTION_SIZE))),
                digest_function: 1,
                ..Default::default()
            }))
            .await
            .map(Response::into_inner)
    }

    fn take_visits(&self) -> Vec<Blob> {
        std::mem::take(&mut *self.owner.visits.lock().unwrap())
    }

    fn calls(&self) -> (usize, [usize; 3]) {
        let ledger = self.fixture.ledger();
        (ledger.calls.reads, ledger.calls.writes)
    }

    async fn require_hit(&self, file: &[u8]) -> usize {
        let (before_reads, before_writes) = self.calls();
        assert_eq!(self.lookup().await.unwrap(), action(file));
        assert_eq!(self.take_visits(), [blob(file)]);
        let (reads, writes) = self.calls();
        assert_eq!(writes, before_writes, "the lookup changed durable state");
        reads - before_reads
    }
}

#[tokio::test]
async fn warm_file_lookup_uses_two_voter_reads_and_proves_the_replaced_closure() {
    timeout(WAIT, async {
        let lab = Lab::start().await;
        lab.require_hit(ORIGINAL).await;
        // An unchanged lookup needs a joint action/receipt read and a
        // CONFIG recheck after the fresh owner proof.
        assert_eq!(lab.require_hit(ORIGINAL).await, 2);

        let operator = &lab.fixture.catalog;
        operator
            .put_action(ACTION, ACTION_SIZE, &action(REPLACEMENT).encode_to_vec())
            .await
            .unwrap();
        assert!(
            lab.fixture
                .ledger()
                .rows
                .contains_key(&object(blob(ORIGINAL)))
        );
        lab.require_hit(REPLACEMENT).await;
        assert_eq!(lab.require_hit(REPLACEMENT).await, 2);
    })
    .await
    .expect("bounded action replacement fixture");
}

#[tokio::test]
async fn warm_file_lookup_rejects_missing_or_corrupt_receipts_before_owner_io() {
    timeout(WAIT, async {
        for expected in [Code::NotFound, Code::DataLoss] {
            let lab = Lab::start().await;
            lab.require_hit(ORIGINAL).await;
            lab.require_hit(ORIGINAL).await;
            let receipt = object(blob(ORIGINAL));
            {
                let mut ledger = lab.fixture.ledger();
                if expected == Code::NotFound {
                    let action_bytes = action(ORIGINAL).encoded_len() as u64;
                    let mutations = [
                        Op::delete(receipt),
                        Op::put(USAGE_KEY.to_vec(), usage([1, 1, action_bytes])),
                    ];
                    drop(ledger.apply_mutations(mutations.into_iter().map(|op| op.op.unwrap())));
                } else {
                    // Simulate damage while keeping the same revision and
                    // size. A previously authenticated receipt is insufficient.
                    ledger.rows.get_mut(&receipt).unwrap().value[1] ^= 1;
                }
            }
            let (_, writes) = lab.calls();
            assert_eq!(lab.lookup().await.unwrap_err().code(), expected);
            assert!(
                lab.take_visits().is_empty(),
                "invalid receipt reached the owner"
            );
            assert_eq!(lab.calls().1, writes);
        }
    })
    .await
    .expect("bounded action receipt damage fixture");
}

#[tokio::test]
async fn replacing_an_action_with_more_than_sixteen_files_drops_the_old_query() {
    let lab = Lab::start().await;
    lab.require_hit(ORIGINAL).await;
    let identity = (ACTION, ACTION_SIZE);
    let catalog = lab.router.catalog().unwrap();
    assert!(catalog.hints.get(identity).is_some());
    let outputs: Vec<_> = (0..17u8).map(|b| blob(&[b])).collect();
    let result = api::ActionResult {
        output_files: outputs
            .iter()
            .enumerate()
            .map(|(i, &key)| api::OutputFile {
                path: format!("file-{i}"),
                digest: Some(digest(key)),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let operator = &lab.fixture.catalog;
    operator.publish(&outputs).await.unwrap();
    operator
        .put_action(ACTION, ACTION_SIZE, &result.encode_to_vec())
        .await
        .unwrap();
    let expected = result.encode_to_vec();
    let before = lab.calls();
    for _ in 0..2 {
        let ((), lookup) = catalog
            .read_action(ACTION, ACTION_SIZE, |bytes| {
                assert_eq!(bytes, expected.as_slice());
                Ok(())
            })
            .await
            .unwrap();
        catalog.file_receipts(&lookup, &outputs).await.unwrap();
        catalog.remember_files(&lookup, outputs.iter().copied());
        assert!(catalog.hints.get(identity).is_none());
    }
    assert_eq!(lab.calls(), (before.0 + 4, before.1));
}

#[tokio::test]
async fn a_hint_with_matching_revision_but_wrong_keys_cannot_supply_a_receipt() {
    let lab = Lab::start().await;
    lab.require_hit(ORIGINAL).await;
    let catalog = lab.router.catalog().unwrap();
    let identity = (ACTION, ACTION_SIZE);
    let (revision, _) = catalog.hints.get(identity).unwrap();
    // Both receipts exist. A same-size set with just the wrong key
    // must take the ordinary second lookup, preserving the owner proof.
    catalog
        .hints
        .remember(identity, revision, &[blob(REPLACEMENT)]);
    assert_eq!(lab.require_hit(ORIGINAL).await, 3);
    let receipt = object(blob(ORIGINAL));
    {
        let mut ledger = lab.fixture.ledger();
        ledger.rows.get_mut(&receipt).unwrap().value[1] ^= 1;
    }
    catalog
        .hints
        .remember(identity, revision, &[blob(REPLACEMENT)]);
    assert_eq!(lab.lookup().await.unwrap_err().code(), Code::DataLoss);
    assert!(lab.take_visits().is_empty());
}

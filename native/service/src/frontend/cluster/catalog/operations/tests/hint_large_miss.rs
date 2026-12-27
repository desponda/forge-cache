//! A hint from an older action version cannot authorize its replacement.

use super::*;
use crate::{
    api::{self, action_cache_server::ActionCache},
    bytestream::FRAME,
    cas_dir::Dir,
    frontend::{cluster::catalog::base_router, spool_lease::SpoolLease},
    incoming::{AdmissionLayer, member_header},
    wire::google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use forge_service::store::OBJECT_LIMIT as SMALL_LIMIT;
use prost::bytes::Bytes;
use std::{
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    time::Duration,
};
use tonic::codegen::BoxStream;

const SIZE: usize = SMALL_LIMIT + 1;
static PART: [u8; FRAME] = [0x39; FRAME];

fn payload() -> impl Iterator<Item = Bytes> {
    (0..SIZE)
        .step_by(FRAME)
        .map(|offset| Bytes::from_static(&PART[..FRAME.min(SIZE - offset)]))
}

fn digest(key: Key, size: u64) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
        size_bytes: size as i64,
    }
}

fn result(key: Key) -> api::ActionResult {
    api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "output".into(),
            digest: Some(digest(key, SIZE as u64)),
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[derive(Clone)]
struct Owner {
    resource: Arc<str>,
    reads: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl ByteStream for Owner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        // Count even an attempted proof of the new digest that ends in NotFound.
        self.reads.fetch_add(1, Relaxed);
        let request = request.into_inner();
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        if request.resource_name != self.resource.as_ref() {
            return Err(Status::not_found("no verified output at this owner"));
        }
        Ok(Response::new(Box::pin(tokio_stream::iter(
            payload().map(|data| Ok(ReadResponse { data })),
        ))))
    }
}

#[tokio::test]
async fn warm_large_hint_cannot_skip_the_replaced_actions_unpublished_output() {
    tokio::time::timeout(Duration::from_secs(35), async {
        let mut hash = Sha256::new();
        for chunk in payload() {
            hash.update(chunk);
        }
        let old: Key = hash.finalize().into();
        let mut new = old;
        new[0] ^= 1;
        let old_result = result(old);
        let new_result = result(new);
        let encoded = old_result.encode_to_vec();
        let replacement = new_result.encode_to_vec();
        assert_eq!(encoded.len(), replacement.len());

        let reads = Arc::new(AtomicUsize::new(0));
        let owner = Owner {
            resource: format!("blobs/{}/{SIZE}", digest(old, SIZE as u64).hash).into(),
            reads: reads.clone(),
        };
        let mut ports = [0; 3];
        let mut owners = JoinSet::new();
        for (slot, port) in ports.iter_mut().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let pin = member_header(&[slot as u8 + 1; 32]);
            let peer = owner.clone();
            owners.spawn(async move {
                Server::builder()
                    .layer(AdmissionLayer::new(Some(pin)).for_large_owner())
                    .add_service(ByteStreamServer::new(peer))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
        }

        let fixture = Fixture::start_on([0; 3], true, true, ports).await;
        let operator = &fixture.catalog;
        operator.publish(&[(old, SIZE as u64)]).await.unwrap();
        let epoch = operator.snapshot(&[]).await.unwrap().epoch.revision;
        assert!(
            operator
                .put_action_at(ACTION, 1, &encoded, Some(epoch))
                .await
                .unwrap()
        );
        let serving = Arc::new(Catalog::new(&operator.base).unwrap());
        // Warm only the route before comparing the first and second action reads.
        serving.snapshot(&[]).await.unwrap();
        let mut router = base_router(serving).unwrap();
        let spool = Dir::new();
        router.spool = Some(SpoolLease::open(&spool.0, 1, SIZE as u64).unwrap());
        let lookup = || {
            router.get_action_result(Request::new(api::GetActionResultRequest {
                action_digest: Some(digest(ACTION, 1)),
                digest_function: 1,
                ..Default::default()
            }))
        };
        let before = fixture.ledger().calls.reads;
        assert_eq!(lookup().await.unwrap().into_inner(), old_result);
        let cold = fixture.ledger().calls.reads - before;
        assert_eq!(reads.load(Relaxed), 1);
        let before = fixture.ledger().calls.reads;
        assert_eq!(lookup().await.unwrap().into_inner(), old_result);
        let warm = fixture.ledger().calls.reads - before;
        assert_eq!(warm + 1, cold, "expected the warmed large hint path");
        assert_eq!(reads.load(Relaxed), 2, "warm lookup still verifies bytes");

        let key = record::action_key(ACTION, 1);
        let writes = {
            let mut ledger = fixture.ledger();
            let old_rev = ledger.rows[&key].revision;
            assert!(ledger.rows.contains_key(&object((old, SIZE as u64))));
            assert!(!ledger.rows.contains_key(&object((new, SIZE as u64))));
            // Inject a well-formed replacement at a newer MVCC revision.
            // Normal publication would refuse the missing dependency.
            ledger.write([
                put(&key, record::seal_action(&key, &replacement).unwrap()),
                put(USAGE_KEY, usage([1, 1, replacement.len() as u64])),
            ]);
            assert!(ledger.rows[&key].revision > old_rev);
            assert_eq!(ledger.rows[CONFIG].revision, epoch);
            ledger.calls.writes
        };
        assert_eq!(
            operator.action_at(ACTION, 1).await.unwrap(),
            (replacement, epoch),
            "the replacement remains readable as catalog metadata"
        );
        assert_eq!(lookup().await.unwrap_err().code(), Code::NotFound);
        assert_eq!(reads.load(Relaxed), 2, "receipt miss reached an owner");
        assert_eq!(fixture.ledger().calls.writes, writes);
    })
    .await
    .expect("bounded shared-large hint replacement test");
}

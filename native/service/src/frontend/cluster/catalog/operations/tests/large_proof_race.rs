//! Shared-large action proof policy at the catalog and pinned owner boundaries.
#![cfg(target_os = "linux")]

use super::*;
use crate::{
    api::{self, action_cache_server::ActionCache},
    bytestream::FRAME,
    cas_dir::Dir,
    frontend::{
        cluster::{Cluster, catalog::base_router},
        spool_lease::SpoolLease,
    },
    incoming::{REPLICA, large_member_pin, member_header},
    wire::{
        forge::migration::v1::{
            Entry as Proof,
            content_verifier_server::{ContentVerifier, ContentVerifierServer},
        },
        google::bytestream::{
            ReadRequest, ReadResponse,
            byte_stream_server::{ByteStream, ByteStreamServer},
        },
    },
};
use prost::bytes::Bytes;
use std::time::Duration;
use tokio::{sync::oneshot, time::timeout};
use tonic::{
    codegen::BoxStream,
    metadata::{Ascii, MetadataValue},
};

const WAIT: Duration = Duration::from_secs(20);
const SIZE: usize = forge_service::store::OBJECT_LIMIT + 1;
static PAYLOAD: [u8; FRAME] = [0x53; FRAME];

fn chunks() -> impl Iterator<Item = Bytes> {
    (0..SIZE)
        .step_by(FRAME)
        .map(|offset| Bytes::from_static(&PAYLOAD[..FRAME.min(SIZE - offset)]))
}

fn digest(key: Key, size: u64) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
        size_bytes: size as i64,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Method {
    Stream,
    Verify,
}

type Gate = (oneshot::Sender<()>, oneshot::Receiver<()>);

#[derive(Default)]
struct Wire {
    calls: Vec<(Method, usize)>,
    gate: Option<Gate>,
    duplicate_pin: bool,
}

#[derive(Clone)]
struct Owner {
    slot: usize,
    key: Key,
    wire: Arc<Mutex<Wire>>,
}

impl Owner {
    fn request_pin<T>(&self, request: &Request<T>) -> MetadataValue<Ascii> {
        let pins = request.metadata().get_all(REPLICA);
        let mut pins = pins.iter();
        let received = pins.next().expect("pinned large owner request");
        let typed = large_member_pin(&member_header(&[1 + self.slot as u8; 32]));
        assert_eq!(received.as_encoded_bytes(), typed.as_bytes());
        assert!(pins.next().is_none());
        received.clone()
    }

    fn record(wire: &mut Wire, method: Method, slot: usize) {
        assert!(
            wire.calls.len() < 8,
            "unexpected owner calls: {:?}",
            wire.calls
        );
        wire.calls.push((method, slot));
    }
}

#[tonic::async_trait]
impl ByteStream for Owner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        self.request_pin(&request);
        let request = request.into_inner();
        let digest = digest(self.key, SIZE as u64);
        assert_eq!(
            request.resource_name,
            format!("blobs/{}/{SIZE}", digest.hash)
        );
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        Self::record(&mut self.wire.lock().unwrap(), Method::Stream, self.slot);
        Ok(Response::new(Box::pin(tokio_stream::iter(
            chunks().map(|data| Ok(ReadResponse { data })),
        ))))
    }
}

#[tonic::async_trait]
impl ContentVerifier for Owner {
    async fn verify(&self, request: Request<Proof>) -> Result<Response<Proof>, Status> {
        let pin = self.request_pin(&request);
        let entry = request.into_inner();
        assert_eq!(entry.digest, self.key);
        assert_eq!(entry.size, SIZE as u64);
        let (gate, duplicate) = {
            let mut wire = self.wire.lock().unwrap();
            Self::record(&mut wire, Method::Verify, self.slot);
            (wire.gate.take(), wire.duplicate_pin)
        };
        if let Some((entered, release)) = gate {
            entered.send(()).unwrap();
            timeout(WAIT, release).await.unwrap().unwrap();
        }
        let mut response = Response::new(entry);
        response.metadata_mut().insert(REPLICA, pin.clone());
        if duplicate {
            response.metadata_mut().append(REPLICA, pin);
        }
        Ok(response)
    }
}

struct Lab {
    fixture: Fixture,
    router: Cluster,
    result: api::ActionResult,
    wire: Arc<Mutex<Wire>>,
    _spool: Dir,
    _owners: JoinSet<()>,
}

impl Lab {
    async fn start() -> Self {
        let mut hash = Sha256::new();
        for chunk in chunks() {
            hash.update(chunk);
        }
        let key = hash.finalize().into();
        let wire = Arc::new(Mutex::new(Wire::default()));
        let mut owners = JoinSet::new();
        let mut ports = [0; 3];
        for (slot, port) in ports.iter_mut().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let owner = Owner {
                slot,
                key,
                wire: wire.clone(),
            };
            owners.spawn(async move {
                Server::builder()
                    .add_service(ByteStreamServer::new(owner.clone()))
                    .add_service(ContentVerifierServer::new(owner))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
        }
        let fixture = Fixture::start_on([0; 3], true, true, ports).await;
        let operator = &fixture.catalog;
        operator.publish(&[(key, SIZE as u64)]).await.unwrap();
        let mut catalog = Catalog::new(&operator.base).unwrap();
        catalog.local_verify = true;
        let mut router = base_router(Arc::new(catalog)).unwrap();
        let spool = Dir::new();
        router.spool = Some(SpoolLease::open(&spool.0, 2, 256 << 20).unwrap());
        let result = api::ActionResult {
            output_files: vec![api::OutputFile {
                path: "out".into(),
                digest: Some(digest(key, SIZE as u64)),
                ..Default::default()
            }],
            ..Default::default()
        };
        Self {
            fixture,
            router,
            result,
            wire,
            _spool: spool,
            _owners: owners,
        }
    }

    async fn lookup(&self) -> Result<api::ActionResult, Status> {
        self.router
            .get_action_result(Request::new(api::GetActionResultRequest {
                action_digest: Some(digest(ACTION, 1)),
                digest_function: 1,
                ..Default::default()
            }))
            .await
            .map(Response::into_inner)
    }

    fn calls(&self) -> Vec<(Method, usize)> {
        std::mem::take(&mut self.wire.lock().unwrap().calls)
    }

    fn writes(&self) -> ([usize; 3], usize) {
        let ledger = self.fixture.ledger();
        (ledger.calls.writes, ledger.calls.committed)
    }
}

fn triple(method: Method) -> [(Method, usize); 3] {
    [(method, 0), (method, 1), (method, 2)]
}

#[tokio::test]
async fn large_proof_race_rejects_a_verified_hit_after_same_generation_prepare() {
    timeout(WAIT, async {
        let lab = Lab::start().await;
        let operator = &lab.fixture.catalog;
        let active = operator.snapshot(&[]).await.unwrap().epoch;
        assert!(
            operator
                .put_action_at(
                    ACTION,
                    1,
                    &lab.result.encode_to_vec(),
                    Some(active.revision)
                )
                .await
                .unwrap()
        );

        // Reserve distinct target sockets without starting any target service.
        // The append CONFIG transition is legal at the existing generation.
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
        }
        let ports = std::array::from_fn(|i| listeners[i].local_addr().unwrap().port());
        let (entered, witness) = oneshot::channel();
        let (resume, release) = oneshot::channel();
        lab.wire.lock().unwrap().gate = Some((entered, release));
        let before = lab.writes();
        let (reply, after_prepare) = tokio::join!(lab.lookup(), async {
            witness
                .await
                .expect("action lookup entered the pinned verifier");
            assert_eq!(lab.calls(), [(Method::Verify, 0)]);
            assert_eq!(lab.writes(), before);
            let next = active
                .routes
                .begin(&operator.base, ports, [[4; 32], [5; 32], [6; 32]], 1)
                .unwrap();
            let prepared = operator.advance(&active, &next, None).await.unwrap();
            assert_eq!(
                prepared.routes.current.generation,
                active.routes.current.generation
            );
            assert!(prepared.revision > active.revision);
            let writes = lab.writes();
            resume.send(()).unwrap();
            writes
        });
        assert_eq!(
            reply.expect_err("successful stale ActionCache hit").code(),
            Code::Aborted
        );
        assert!(
            lab.calls().is_empty(),
            "stale proof was retried or converted to a read"
        );
        assert_eq!(lab.writes(), after_prepare);
    })
    .await
    .expect("held verifier race deadline");
}

#[tokio::test]
async fn large_proof_race_publication_streams_and_lookup_rejects_a_duplicate_pin() {
    timeout(WAIT, async {
        let lab = Lab::start().await;
        let published = lab
            .router
            .update_action_result(Request::new(api::UpdateActionResultRequest {
                action_digest: Some(digest(ACTION, 1)),
                action_result: Some(lab.result.clone()),
                digest_function: 1,
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(published, lab.result);
        let mut publication_calls = lab.calls();
        publication_calls.sort_unstable();
        assert_eq!(publication_calls, triple(Method::Stream));
        let before = lab.writes();

        assert_eq!(lab.lookup().await.unwrap(), lab.result);
        assert_eq!(lab.calls(), [(Method::Verify, 0)]);

        lab.wire.lock().unwrap().duplicate_pin = true;
        assert_eq!(lab.lookup().await.unwrap_err().code(), Code::DataLoss);
        let mut attempts = lab.calls();
        attempts.sort_unstable();
        assert_eq!(attempts, triple(Method::Verify));
        assert_eq!(lab.writes(), before);
    })
    .await
    .expect("proof policy deadline");
}

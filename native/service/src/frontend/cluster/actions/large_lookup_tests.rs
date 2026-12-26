//! Wire policy for an opted-in large local authority. The empty capability
//! probe precedes payload service at startup and append. GetActionResult
//! still requests a fresh proof for each distinct payload of any size.

use super::*;
use crate::{
    Cache, api,
    bytestream::FRAME,
    cas_dir::Dir,
    frontend::{
        cluster::{
            Placement, connect, rotation,
            stream::{blob_name, check_peer},
        },
        spool_lease::SpoolLease,
    },
    incoming::{REPLICA, large_member_pin, member_header},
    wire::{
        forge::migration::v1::{
            Entry,
            content_verifier_server::{ContentVerifier, ContentVerifierServer},
        },
        google::bytestream::{
            ReadRequest, ReadResponse,
            byte_stream_server::{ByteStream, ByteStreamServer},
        },
    },
};
use forge_service::store::{OBJECT_LIMIT, Store};
use prost::{Message, bytes::Bytes};
use sha2::{Digest, Sha256};
use std::{net::Ipv4Addr, sync::Mutex};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tokio_stream::{StreamExt, iter, wrappers::TcpListenerStream};
use tonic::{codegen::BoxStream, transport::Server};

const SMALL: &[u8] = b"small companion output";
const SIZE: usize = OBJECT_LIMIT + 1;
static FRAME_BYTES: [u8; FRAME] = [0x51; FRAME];

fn frames() -> impl Iterator<Item = Bytes> {
    (0..SIZE)
        .step_by(FRAME)
        .map(|offset| Bytes::from_static(&FRAME_BYTES[..FRAME.min(SIZE - offset)]))
}

fn api_digest(key: [u8; 32], size: usize) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
        size_bytes: size as i64,
    }
}

fn action_digest() -> api::Digest {
    let action = b"large lookup fixture";
    api_digest(Sha256::digest(action).into(), action.len())
}

fn pin(slot: usize) -> hyper::header::HeaderValue {
    large_member_pin(&member_header(&[slot as u8 + 1; 32]))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Method {
    TreeRead,
    SmallRead,
    SmallVerify,
    EmptyProbe,
    PayloadRead,
    PayloadVerify,
}

#[derive(Clone, Copy, Debug)]
enum Receipt {
    Valid,
    WrongPin,
    MissingPin,
    WrongDigest,
    WrongSize,
    NotFound,
}

struct Wire {
    payload: [u8; 32],
    small: [u8; 32],
    empty: [u8; 32],
    tree: Bytes,
    tree_key: [u8; 32],
    trace: Mutex<Vec<(Method, usize)>>,
    receipts: Mutex<[Receipt; 3]>,
}

impl Wire {
    fn record(&self, method: Method, slot: usize) {
        let mut calls = self.trace.lock().unwrap();
        assert!(calls.len() < 12, "unexpected owner RPCs: {calls:?}");
        calls.push((method, slot));
    }
}

#[derive(Clone)]
struct Peer {
    slot: usize,
    wire: Arc<Wire>,
}

impl Peer {
    fn request_pin<T>(
        &self,
        request: &Request<T>,
    ) -> tonic::metadata::MetadataValue<tonic::metadata::Ascii> {
        let pins = request.metadata().get_all(REPLICA);
        let mut pins = pins.iter();
        let observed = pins.next().expect("owner RPC must carry its profile pin");
        assert_eq!(observed.as_encoded_bytes(), pin(self.slot).as_bytes());
        assert!(pins.next().is_none(), "multiple request pins");
        observed.clone()
    }
}

#[tonic::async_trait]
impl ByteStream for Peer {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        self.request_pin(&request);
        let request = request.into_inner();
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        let body: BoxStream<ReadResponse> = if request.resource_name
            == blob_name(self.wire.tree_key, self.wire.tree.len() as u64)
        {
            self.wire.record(Method::TreeRead, self.slot);
            Box::pin(iter([Ok(ReadResponse {
                data: self.wire.tree.clone(),
            })]))
        } else if request.resource_name == blob_name(self.wire.small, SMALL.len() as u64) {
            self.wire.record(Method::SmallRead, self.slot);
            Box::pin(iter([Ok(ReadResponse {
                data: Bytes::from_static(SMALL),
            })]))
        } else {
            assert_eq!(
                request.resource_name,
                blob_name(self.wire.payload, SIZE as u64)
            );
            self.wire.record(Method::PayloadRead, self.slot);
            Box::pin(iter(frames().map(|data| Ok(ReadResponse { data }))))
        };
        Ok(Response::new(body))
    }
}

#[tonic::async_trait]
impl ContentVerifier for Peer {
    async fn verify(&self, request: Request<Entry>) -> Result<Response<Entry>, Status> {
        let mut observed = self.request_pin(&request);
        let mut entry = request.into_inner();
        // No positive receipt is available for the Tree. It must be read as bytes.
        let (method, size) = if entry.digest == self.wire.empty {
            (Method::EmptyProbe, 0)
        } else if entry.digest == self.wire.small {
            (Method::SmallVerify, SMALL.len() as u64)
        } else {
            assert_eq!(entry.digest, self.wire.payload);
            (Method::PayloadVerify, SIZE as u64)
        };
        assert_eq!(entry.size, size);
        self.wire.record(method, self.slot);
        let receipt = self.wire.receipts.lock().unwrap()[self.slot];
        match receipt {
            Receipt::Valid | Receipt::MissingPin => {}
            Receipt::WrongPin => {
                observed = pin((self.slot + 1) % 3).to_str().unwrap().parse().unwrap();
            }
            Receipt::WrongDigest => entry.digest[0] ^= 1,
            Receipt::WrongSize => entry.size -= 1,
            Receipt::NotFound => return Err(Status::not_found("fixture owner has no payload")),
        }
        let mut response = Response::new(entry);
        if !matches!(receipt, Receipt::MissingPin) {
            response.metadata_mut().insert(REPLICA, observed);
        }
        Ok(response)
    }
}

struct Lab {
    _servers: JoinSet<()>,
    route: Cluster,
    wire: Arc<Wire>,
    _dir: Dir,
}

impl Lab {
    async fn start(local_verify: bool) -> Self {
        let mut hash = Sha256::new();
        for frame in frames() {
            hash.update(frame);
        }
        let payload = hash.finalize().into();
        let tree = api::Tree {
            root: Some(api::Directory {
                files: vec![api::FileNode {
                    name: "nested-output".into(),
                    digest: Some(api_digest(payload, SIZE)),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec();
        let wire = Arc::new(Wire {
            payload,
            small: Sha256::digest(SMALL).into(),
            empty: Sha256::digest([]).into(),
            tree_key: Sha256::digest(&tree).into(),
            tree: tree.into(),
            trace: Mutex::new(Vec::new()),
            receipts: Mutex::new([Receipt::Valid; 3]),
        });
        let mut servers = JoinSet::new();
        let mut ports = [0; 3];
        for (slot, port) in ports.iter_mut().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let peer = Peer {
                slot,
                wire: wire.clone(),
            };
            servers.spawn(async move {
                Server::builder()
                    .add_service(ByteStreamServer::new(peer.clone()))
                    .add_service(ContentVerifierServer::new(peer))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
        }
        let mut shards = connect(vec![ports]).unwrap();
        for (slot, peer) in shards[0].iter_mut().enumerate() {
            peer.replica = Some(pin(slot));
        }
        let dir = Dir::new();
        let scratch = dir.0.join("scratch");
        std::fs::create_dir(&scratch).unwrap();
        let route = Cluster {
            staging: None,
            ledger_generation: None,
            spool: Some(SpoolLease::open(&scratch, 2, 256 << 20).unwrap()),
            actions: Authority::Local(Cache::new(Store::open(&dir.0, 16 << 20, 64, 128).unwrap())),
            shards: Arc::new(shards),
            debt: None,
            tolerate_one: true,
            early_fallback: false,
            local_verify,
            ram: None,
            proofs: Arc::default(),
            waves: None,
            rotation: Arc::new(rotation::Rotation::new(1)),
            placement: Arc::new(Placement::initial(1).unwrap()),
            metrics: None,
        };
        Self {
            _servers: servers,
            route,
            wire,
            _dir: dir,
        }
    }

    fn file_result(&self) -> ActionResult {
        let digest = api_digest(self.wire.payload, SIZE);
        ActionResult {
            output_files: vec![api::OutputFile {
                path: "large-output".into(),
                digest: Some(digest.clone()),
                ..Default::default()
            }],
            stdout_digest: Some(digest),
            ..Default::default()
        }
    }

    async fn publish(&self, result: &ActionResult) -> Result<ActionResult, Status> {
        self.route
            .update_action_result(Request::new(UpdateActionResultRequest {
                action_digest: Some(action_digest()),
                action_result: Some(result.clone()),
                ..Default::default()
            }))
            .await
            .map(Response::into_inner)
    }

    async fn get(&self) -> Result<ActionResult, Status> {
        self.route
            .get_action_result(Request::new(GetActionResultRequest {
                action_digest: Some(action_digest()),
                ..Default::default()
            }))
            .await
            .map(Response::into_inner)
    }

    fn trace(&self) -> Vec<(Method, usize)> {
        std::mem::take(&mut *self.wire.trace.lock().unwrap())
    }
}

fn triple(method: Method) -> [(Method, usize); 3] {
    [(method, 0), (method, 1), (method, 2)]
}

#[tokio::test]
async fn publication_streams_all_copies_and_opt_in_lookup_proves_each_unique_payload() {
    timeout(Duration::from_secs(30), async {
        for (enabled, expected) in [(false, Method::PayloadRead), (true, Method::PayloadVerify)] {
            let lab = Lab::start(enabled).await;
            let result = lab.file_result();
            let spool = lab.route.spool.as_ref().unwrap();
            let files_before = spool.files_created();

            assert_eq!(lab.publish(&result).await.unwrap(), result);
            assert_eq!(lab.trace(), triple(Method::PayloadRead));

            for slot in 0..2 {
                assert_eq!(lab.get().await.unwrap(), result);
                assert_eq!(lab.trace(), [(expected, slot)]);
            }
            assert_eq!(spool.files_created(), files_before);

            if enabled {
                let mut stream = lab
                    .route
                    .read(Request::new(ReadRequest {
                        resource_name: blob_name(lab.wire.payload, SIZE as u64),
                        read_offset: SIZE as i64 - 4096,
                        read_limit: 4096,
                    }))
                    .await
                    .unwrap()
                    .into_inner();
                let mut received = 0;
                while let Some(frame) = stream.next().await {
                    let data = frame.unwrap().data;
                    assert!(!data.is_empty());
                    assert!(data.iter().all(|&byte| byte == FRAME_BYTES[0]));
                    received += data.len();
                    assert!(received <= 4096);
                }
                assert_eq!(received, 4096);
                assert_eq!(lab.trace(), [(Method::PayloadRead, 2)]);
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn lookup_requires_one_fresh_pinned_receipt_and_keeps_fallback_classification() {
    timeout(Duration::from_secs(30), async {
        let lab = Lab::start(true).await;
        let result = lab.file_result();
        assert_eq!(lab.publish(&result).await.unwrap(), result);
        assert_eq!(lab.trace(), triple(Method::PayloadRead));

        *lab.wire.receipts.lock().unwrap() =
            [Receipt::WrongPin, Receipt::MissingPin, Receipt::Valid];
        assert_eq!(lab.get().await.unwrap(), result);
        assert_eq!(lab.trace(), triple(Method::PayloadVerify));

        // A prior hit cannot satisfy another lookup. All three peers must
        // be tried when the only responses are malformed or missing.
        for (receipts, expected) in [
            ([Receipt::WrongPin; 3], Code::DataLoss),
            ([Receipt::MissingPin; 3], Code::DataLoss),
            ([Receipt::WrongDigest; 3], Code::DataLoss),
            ([Receipt::WrongSize; 3], Code::DataLoss),
            ([Receipt::NotFound; 3], Code::NotFound),
        ] {
            *lab.wire.receipts.lock().unwrap() = receipts;
            assert_eq!(lab.get().await.unwrap_err().code(), expected);
            let mut attempts = lab.trace();
            attempts.sort_unstable_by_key(|&(_, slot)| slot);
            assert_eq!(attempts, triple(Method::PayloadVerify));
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn tree_lookup_downloads_descriptor_and_only_proves_leaf() {
    timeout(Duration::from_secs(30), async {
        let lab = Lab::start(true).await;
        let result = ActionResult {
            output_directories: vec![api::OutputDirectory {
                path: "output-dir".into(),
                tree_digest: Some(api_digest(lab.wire.tree_key, lab.wire.tree.len())),
                ..Default::default()
            }],
            ..Default::default()
        };

        // Public update checks a process-global directory publication flag.
        // Exercise its same publication verifier, then persist the checked
        // closure for the public GetActionResult path without changing globals.
        let (_, closure, _) = lab.route.verify_outputs(&result, true).await.unwrap();
        assert_eq!(
            lab.trace(),
            [triple(Method::TreeRead), triple(Method::PayloadRead)].concat()
        );
        let encoded = closure.encode(&result).unwrap();
        let (key, size) = action_key(Some(&action_digest())).unwrap();
        lab.route
            .local_actions()
            .unwrap()
            .run(move |store| {
                store
                    .write()
                    .unwrap()
                    .put_action(key, size, &encoded)
                    .unwrap();
                Ok(())
            })
            .await
            .unwrap();

        assert_eq!(lab.get().await.unwrap(), result);
        assert_eq!(
            lab.trace(),
            [(Method::TreeRead, 0), (Method::PayloadVerify, 1)]
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn successful_empty_probes_do_not_replace_fresh_small_payload_verification() {
    timeout(Duration::from_secs(30), async {
        let lab = Lab::start(true).await;
        // Exercise the shared wire primitive against the implicit empty object
        // before the first action. Startup and append own the actual admission
        // decision about when to call this primitive and which failures to allow.
        for peer in &lab.route.shards[0] {
            check_peer(peer, lab.wire.empty, 0, true).await.unwrap();
        }
        assert_eq!(lab.trace(), triple(Method::EmptyProbe));

        let result = ActionResult {
            output_files: vec![api::OutputFile {
                path: "small-output".into(),
                digest: Some(api_digest(lab.wire.small, SMALL.len())),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(lab.publish(&result).await.unwrap(), result);
        assert_eq!(lab.trace(), triple(Method::SmallRead));

        *lab.wire.receipts.lock().unwrap() = [Receipt::NotFound; 3];
        assert_eq!(lab.get().await.unwrap_err().code(), Code::NotFound);
        assert_eq!(lab.trace(), triple(Method::SmallVerify));

        *lab.wire.receipts.lock().unwrap() = [Receipt::Valid; 3];
        assert_eq!(lab.get().await.unwrap(), result);
        assert_eq!(lab.trace(), [(Method::SmallVerify, 1)]);
    })
    .await
    .unwrap();
}

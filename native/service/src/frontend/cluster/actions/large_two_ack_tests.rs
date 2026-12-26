use super::*;
use crate::{
    Cache, api,
    bytestream::FRAME,
    cas_dir::Dir,
    frontend::{
        cluster::{Placement, connect, rotation, stream::blob_name},
        spool_lease::SpoolLease,
    },
    incoming::{REPLICA, large_member_pin, member_header},
    wire::google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use forge_service::store::{OBJECT_LIMIT, Store};
use prost::{Message, bytes::Bytes};
use sha2::{Digest as _, Sha256};
use std::{
    net::Ipv4Addr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tokio_stream::{iter, wrappers::TcpListenerStream};
use tonic::{codegen::BoxStream, transport::Server};

const SMALL: &[u8] = b"compiler output";
const LARGE_SIZE: usize = OBJECT_LIMIT + 1;
static LARGE_FRAME: [u8; FRAME] = [0x34; FRAME];

fn digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn resource(digest: &api::Digest) -> String {
    let (key, size) = action_key(Some(digest)).unwrap();
    blob_name(key, size)
}

fn frames() -> impl Iterator<Item = Bytes> {
    (0..LARGE_SIZE)
        .step_by(FRAME)
        .map(|offset| Bytes::from_static(&LARGE_FRAME[..FRAME.min(LARGE_SIZE - offset)]))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::frontend::cluster) enum Object {
    Small,
    Tree,
    Large,
}

struct Trace {
    visits: Vec<(Object, usize)>,
    fault: Option<(Object, usize, Code)>,
}

struct Corpus {
    small_name: String,
    tree_name: String,
    large_name: String,
    tree: Bytes,
}

struct Peer {
    slot: usize,
    corpus: Arc<Corpus>,
    trace: Arc<Mutex<Trace>>,
}

fn pin(slot: usize) -> hyper::header::HeaderValue {
    large_member_pin(&member_header(&[1 + slot as u8; 32]))
}

#[tonic::async_trait]
impl ByteStream for Peer {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        assert_eq!(
            request.metadata().get(REPLICA).unwrap().as_encoded_bytes(),
            pin(self.slot).as_bytes()
        );
        let request = request.into_inner();
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        let name = &request.resource_name;
        let object = if name == &self.corpus.small_name {
            Object::Small
        } else if name == &self.corpus.tree_name {
            Object::Tree
        } else {
            assert_eq!(name, &self.corpus.large_name);
            Object::Large
        };
        let fault = {
            let mut trace = self.trace.lock().unwrap();
            assert!(trace.visits.len() < 24, "unexpected owner reads");
            trace.visits.push((object, self.slot));
            trace
                .fault
                .filter(|&(kind, slot, _)| (kind, slot) == (object, self.slot))
                .map(|(_, _, code)| Status::new(code, "scripted owner failure"))
        };
        // A candidate sending all the right bytes but failing terminally
        // must not be credited with a verified copy.
        let terminal = match fault {
            Some(error) if object == Object::Large && error.code() == Code::DataLoss => Some(error),
            Some(error) => return Err(error),
            None => None,
        };
        let body: BoxStream<ReadResponse> = match object {
            Object::Small => Box::pin(iter([Ok(ReadResponse {
                data: Bytes::from_static(SMALL),
            })])),
            Object::Tree => Box::pin(iter([Ok(ReadResponse {
                data: self.corpus.tree.clone(),
            })])),
            Object::Large => Box::pin(iter(
                frames()
                    .map(|data| Ok(ReadResponse { data }))
                    .chain(terminal.map(Err)),
            )),
        };
        Ok(Response::new(body))
    }
}

struct Fixture {
    _servers: JoinSet<()>,
    route: Cluster,
    trace: Arc<Mutex<Trace>>,
    directory_result: ActionResult,
    _dir: Dir,
}

impl Fixture {
    async fn new() -> Self {
        Self::with_owners::<3>("nested").await.0
    }

    async fn with_owners<const N: usize>(
        child_name: &str,
    ) -> (Self, [u16; N], [crate::action_record::Edge; 2]) {
        let mut hasher = Sha256::new();
        for frame in frames() {
            hasher.update(frame);
        }
        let large = api::Digest {
            hash: format!("{:x}", hasher.finalize()),
            size_bytes: LARGE_SIZE as i64,
        };
        let child = api::Directory {
            files: vec![api::FileNode {
                name: "artifact".into(),
                digest: Some(large.clone()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let tree = api::Tree {
            root: Some(api::Directory {
                directories: vec![api::DirectoryNode {
                    name: child_name.into(),
                    digest: Some(digest(&child.encode_to_vec())),
                }],
                ..Default::default()
            }),
            children: vec![child],
        }
        .encode_to_vec();
        let tree_digest = digest(&tree);
        let directory_result = ActionResult {
            output_directories: vec![api::OutputDirectory {
                path: "out".into(),
                tree_digest: Some(tree_digest.clone()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let corpus = Arc::new(Corpus {
            small_name: resource(&digest(SMALL)),
            tree_name: resource(&tree_digest),
            large_name: resource(&large),
            tree: tree.into(),
        });
        let trace = Arc::new(Mutex::new(Trace {
            visits: Vec::new(),
            fault: None,
        }));
        let mut servers = JoinSet::new();
        let mut ports = [0; N];
        for (slot, port) in ports.iter_mut().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let peer = Peer {
                slot,
                corpus: corpus.clone(),
                trace: trace.clone(),
            };
            servers.spawn(async move {
                Server::builder()
                    .add_service(ByteStreamServer::new(peer))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
        }
        let mut shards = connect(vec![ports[..3].try_into().unwrap()]).unwrap();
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
            local_verify: false,
            ram: None,
            proofs: Arc::default(),
            waves: None,
            rotation: Arc::new(rotation::Rotation::new(1)),
            placement: Arc::new(Placement::initial(1).unwrap()),
            metrics: None,
        };
        let fixture = Self {
            _servers: servers,
            route,
            trace,
            directory_result,
            _dir: dir,
        };
        let descriptor = action_key(Some(&tree_digest)).unwrap();
        let leaf = action_key(Some(&large)).unwrap();
        (fixture, ports, [descriptor, leaf])
    }

    fn fault(&self, fault: Option<(Object, usize, Code)>) {
        self.trace.lock().unwrap().fault = fault;
    }

    fn visits(&self) -> Vec<(Object, usize)> {
        std::mem::take(&mut self.trace.lock().unwrap().visits)
    }

    async fn update(&self, result: ActionResult) -> Result<ActionResult, Status> {
        self.route
            .update_action_result(Request::new(UpdateActionResultRequest {
                action_digest: Some(digest(b"action key")),
                action_result: Some(result),
                ..Default::default()
            }))
            .await
            .map(Response::into_inner)
    }

    async fn get(&self) -> ActionResult {
        self.route
            .get_action_result(Request::new(GetActionResultRequest {
                action_digest: Some(digest(b"action key")),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner()
    }
}

fn all(object: Object) -> [(Object, usize); 3] {
    [(object, 0), (object, 1), (object, 2)]
}

#[tokio::test]
async fn update_checks_cooled_copy_and_preserves_previous_action() {
    timeout(Duration::from_secs(30), async {
        let fixture = Fixture::new().await;
        let prior = ActionResult {
            exit_code: 17,
            ..Default::default()
        };
        assert_eq!(fixture.update(prior.clone()).await.unwrap(), prior);
        let replacement = ActionResult {
            output_files: vec![api::OutputFile {
                path: "artifact".into(),
                digest: Some(digest(SMALL)),
                ..Default::default()
            }],
            stdout_digest: Some(digest(SMALL)),
            ..Default::default()
        };

        fixture.fault(Some((Object::Small, 2, Code::NotFound)));
        fixture.route.rotation.cool_down(0, 2);
        assert_eq!(
            fixture
                .update(replacement.clone())
                .await
                .unwrap_err()
                .code(),
            Code::FailedPrecondition
        );
        assert_eq!(fixture.visits(), all(Object::Small));
        assert_eq!(fixture.get().await, prior);
        let (key, size) = action_key(Some(&digest(SMALL))).unwrap();
        assert!(!fixture.route.repair_pending(key, size).await.unwrap());

        fixture.fault(None);
        assert_eq!(
            fixture.update(replacement.clone()).await.unwrap(),
            replacement
        );
        assert_eq!(fixture.visits(), all(Object::Small));

        fixture.fault(Some((Object::Small, 2, Code::NotFound)));
        assert_eq!(fixture.get().await, replacement);
        let lookup = fixture.visits();
        assert!((1..=2).contains(&lookup.len()));
        assert!(lookup.iter().all(|(object, _)| *object == Object::Small));
        assert!(!fixture.route.repair_pending(key, size).await.unwrap());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn tree_publication_requires_all_descriptors_and_large_nested_leaves() {
    timeout(Duration::from_secs(30), async {
        let fixture = Fixture::new().await;
        // Call the same closure verifier as UpdateActionResult without
        // installing a process-global directory output configuration.
        let result = &fixture.directory_result;
        let spool = fixture.route.spool.as_ref().unwrap();
        let files_before = spool.files_created();

        let mut oversized = result.clone();
        oversized.output_directories[0]
            .tree_digest
            .as_mut()
            .unwrap()
            .size_bytes = (1 << 20) + 1;
        assert_eq!(
            fixture
                .route
                .verify_outputs(&oversized, true)
                .await
                .map(|_| ())
                .unwrap_err()
                .code(),
            Code::ResourceExhausted
        );
        assert!(fixture.visits().is_empty());

        fixture.fault(Some((Object::Tree, 2, Code::Unavailable)));
        assert_eq!(
            fixture
                .route
                .verify_outputs(result, true)
                .await
                .map(|_| ())
                .unwrap_err()
                .code(),
            Code::Unavailable
        );
        assert_eq!(fixture.visits(), all(Object::Tree));

        fixture.fault(Some((Object::Large, 0, Code::NotFound)));
        assert_eq!(
            fixture
                .route
                .verify_outputs(result, true)
                .await
                .map(|_| ())
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        assert_eq!(
            fixture.visits(),
            [all(Object::Tree).as_slice(), &[(Object::Large, 0)]].concat()
        );

        fixture.fault(None);
        fixture.route.verify_outputs(result, true).await.unwrap();
        assert_eq!(
            fixture.visits(),
            [all(Object::Tree), all(Object::Large)].concat()
        );
        assert_eq!(spool.files_created(), files_before);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn only_a_spooled_local_authority_uses_the_large_action_limits() {
    let fixture = Fixture::new().await;
    let result = ActionResult {
        output_files: vec![api::OutputFile {
            path: "large.out".into(),
            digest: Some(api::Digest {
                hash: "17".repeat(32),
                size_bytes: 128 << 20,
            }),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert!(result.output_directories.is_empty());
    let local = &fixture.route;
    assert_eq!(local.action_output_profile(), OutputProfile::Large);
    assert!(Closure::with_profile(&result, local.action_output_profile()).is_ok());

    let mut standard = local.clone();
    standard.spool = None;
    assert_eq!(standard.action_output_profile(), OutputProfile::Standard);
    for publish in [false, true] {
        let error = standard
            .verify_outputs(&result, publish)
            .await
            .err()
            .expect("standard actions reject a 128 MiB dependency");
        assert_eq!(error.code(), Code::NotFound);
    }

    let mut remote = local.clone();
    remote.actions = Authority::Remote(Arc::new(local.shards[0][0].clone()));
    assert_eq!(remote.action_output_profile(), OutputProfile::Standard);
    assert!(fixture.visits().is_empty());
}

pub(in crate::frontend::cluster) struct GrowthOwners {
    fixture: Fixture,
    pub(in crate::frontend::cluster) source: [u16; 3],
    pub(in crate::frontend::cluster) target: [u16; 3],
    pub(in crate::frontend::cluster) edges: [crate::action_record::Edge; 2],
}

impl GrowthOwners {
    pub(in crate::frontend::cluster) async fn new() -> Self {
        // With an equal append, this exact Tree stays in group zero and
        // its nested leaf moves to group one.
        let (fixture, ports, edges) = Fixture::with_owners::<6>("child").await;
        Self {
            fixture,
            source: ports[..3].try_into().unwrap(),
            target: ports[3..].try_into().unwrap(),
            edges,
        }
    }

    pub(in crate::frontend::cluster) fn fault(&self, fault: Option<(Object, usize, Code)>) {
        self.fixture.fault(fault);
    }

    pub(in crate::frontend::cluster) fn visits(&self) -> Vec<(Object, usize)> {
        self.fixture.visits()
    }

    pub(in crate::frontend::cluster) fn router(
        &self,
        catalog: Arc<super::super::catalog::Catalog>,
    ) -> Cluster {
        Cluster {
            actions: Authority::Quorum(catalog, 0),
            ..self.fixture.route.clone()
        }
    }

    pub(in crate::frontend::cluster) fn result(&self) -> &ActionResult {
        &self.fixture.directory_result
    }

    pub(in crate::frontend::cluster) async fn publish(
        &self,
        router: &Cluster,
        key: [u8; 32],
    ) -> Result<(), Status> {
        router
            .publish_catalog_action(router.catalog().unwrap(), key, 0, self.result())
            .await
    }
}

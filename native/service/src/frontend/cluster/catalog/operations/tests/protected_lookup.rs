//! A protected mark must fence action proofs without withdrawing CAS bytes.
#[path = "hint_protected.rs"]
mod hint_protected;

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
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::codegen::BoxStream;

const FILE: &[u8] = b"exact protected action output";
const WAIT: Duration = Duration::from_secs(5);
type Gate = (oneshot::Sender<()>, oneshot::Receiver<()>);

fn blob(bytes: &[u8]) -> Blob {
    (Sha256::digest(bytes).into(), bytes.len() as u64)
}

fn digest((key, size): Blob) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
        size_bytes: size as i64,
    }
}

fn read_request(item: Blob) -> ReadRequest {
    ReadRequest {
        resource_name: format!("blobs/{}/{}", digest(item).hash, item.1),
        ..Default::default()
    }
}

#[derive(Clone, Default)]
struct Owner {
    visits: Arc<Mutex<Vec<Blob>>>,
    gate: Arc<Mutex<Option<Gate>>>,
    tree: Option<(Blob, Bytes)>,
}

#[tonic::async_trait]
impl ByteStream for Owner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let pin = request.metadata().get(REPLICA).unwrap();
        assert!((1..=3).any(|i| pin.as_encoded_bytes() == member_header(&[i; 32]).as_bytes()));
        let request = request.into_inner();
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        let file = blob(FILE);
        let (item, data) = if request == read_request(file) {
            (file, Bytes::from_static(FILE))
        } else {
            let (tree, bytes) = self.tree.as_ref().expect("expected a Tree fixture read");
            assert_eq!(request, read_request(*tree));
            (*tree, bytes.clone())
        };
        self.visits.lock().unwrap().push(item);
        let gate = if item == file {
            self.gate.lock().unwrap().take()
        } else {
            None
        };
        let response = Ok(ReadResponse { data });
        let stream: BoxStream<_> = if let Some((entered, release)) = gate {
            let (sender, receiver) = mpsc::channel(1);
            sender.try_send(response).unwrap();
            tokio::spawn(async move {
                // The stream sends all the payload before waiting to send EOF.
                // The dependency receipt has been checked, but the action
                // still needs a complete owner response and a final fence.
                drop(sender.reserve().await.unwrap());
                entered.send(()).unwrap();
                timeout(WAIT, release).await.unwrap().unwrap();
            });
            Box::pin(ReceiverStream::new(receiver))
        } else {
            Box::pin(tokio_stream::iter([response]))
        };
        Ok(Response::new(stream))
    }
}

enum Mode {
    Legacy,
    V3,
    Protected,
}

struct Lab {
    fixture: Fixture,
    router: Cluster,
    owner: Owner,
    result: api::ActionResult,
    other: Blob,
    _owner: JoinSet<()>,
}

impl Lab {
    async fn start(mode: Mode, nested: bool) -> Self {
        let file = blob(FILE);
        let other = blob(b"unrelated receipt");
        let mut deps = vec![file];
        let mut owner = Owner::default();
        let result = if nested {
            let child = api::Directory {
                files: vec![api::FileNode {
                    name: "leaf".into(),
                    digest: Some(digest(file)),
                    ..Default::default()
                }],
                ..Default::default()
            };
            let tree = api::Tree {
                root: Some(api::Directory {
                    directories: vec![api::DirectoryNode {
                        name: "nested".into(),
                        digest: Some(digest(blob(&child.encode_to_vec()))),
                    }],
                    ..Default::default()
                }),
                children: vec![child],
            }
            .encode_to_vec();
            let item = blob(&tree);
            owner.tree = Some((item, tree.into()));
            deps.push(item);
            api::ActionResult {
                output_directories: vec![api::OutputDirectory {
                    path: "out".into(),
                    tree_digest: Some(digest(item)),
                    ..Default::default()
                }],
                ..Default::default()
            }
        } else {
            api::ActionResult {
                output_files: vec![api::OutputFile {
                    path: "out".into(),
                    digest: Some(digest(file)),
                    ..Default::default()
                }],
                ..Default::default()
            }
        };
        let encoded = result.encode_to_vec();
        let stored = if nested {
            crate::action_record::encode_tree(&encoded, &deps).unwrap()
        } else {
            encoded
        };
        deps.push(other);
        let fixture = Fixture::start_two_copy([0; 3]).await;
        let operator = &fixture.catalog;
        operator.publish(&deps).await.unwrap();
        operator.put_action(ACTION, 1, &stored).await.unwrap();
        let active = operator.snapshot(&[]).await.unwrap().epoch;
        let next = match mode {
            Mode::Legacy => None,
            Mode::V3 => Some(active.routes.enable_turnover().unwrap()),
            Mode::Protected => Some(active.routes.protect_turnover().unwrap()),
        };
        if let Some(next) = next {
            operator.advance(&active, &next, None).await.unwrap();
        }

        let mut router = base_router(Arc::new(Catalog::new(&operator.base).unwrap())).unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let channel = connect_owner(listener.local_addr().unwrap().port()).unwrap();
        for peer in Arc::make_mut(&mut router.shards).iter_mut().flatten() {
            peer.owner = channel.clone();
        }
        let mut servers = JoinSet::new();
        let serving = owner.clone();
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
            result,
            other,
            _owner: servers,
        }
    }

    async fn mark(&self, item: Blob) {
        let catalog = &self.fixture.catalog;
        let epoch = catalog.snapshot(&[]).await.unwrap().epoch;
        let created = self.fixture.ledger().rows[&object(item)].created;
        let cohort = [(item.0, item.1, created)];
        let marked = epoch.routes.mark_turnover(cohort.to_vec()).unwrap();
        assert!(
            catalog
                .client
                .turnover(
                    (&epoch.bytes, epoch.revision),
                    marked.encode(&catalog.base).unwrap(),
                    &cohort,
                    None,
                )
                .await
                .unwrap()
        );
    }

    async fn lookup(&self) -> Result<api::ActionResult, Status> {
        self.router
            .get_action_result(Request::new(api::GetActionResultRequest {
                action_digest: Some(digest((ACTION, 1))),
                digest_function: 1,
                ..Default::default()
            }))
            .await
            .map(Response::into_inner)
    }

    async fn assert_cas_read(&self, expected: &[u8]) {
        let mut stream = self
            .router
            .read(Request::new(read_request(blob(expected))))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            stream.next().await.unwrap().unwrap().data.as_ref(),
            expected
        );
        assert!(stream.next().await.is_none());
    }

    fn writes(&self) -> ([usize; 3], usize) {
        let ledger = self.fixture.ledger();
        (ledger.calls.writes, ledger.calls.committed)
    }

    fn read_order(&self) -> Vec<Blob> {
        self.owner
            .tree
            .iter()
            .map(|(tree, _)| *tree)
            .chain([blob(FILE)])
            .collect()
    }
}

#[tokio::test]
async fn protected_lookup_mark_before_lookup_misses_for_file_and_tree_leaf_but_cas_survives() {
    for nested in [false, true] {
        timeout(WAIT, async {
            let lab = Lab::start(Mode::Protected, nested).await;
            let before = lab.writes();
            assert_eq!(lab.lookup().await.unwrap(), lab.result);
            assert_eq!(*lab.owner.visits.lock().unwrap(), lab.read_order());
            assert_eq!(lab.writes(), before);

            lab.mark(blob(FILE)).await;
            let marked = lab.writes();
            assert_eq!(lab.lookup().await.unwrap_err().code(), Code::NotFound);
            lab.assert_cas_read(FILE).await;
            assert_eq!(lab.writes(), marked);
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn protected_lookup_fences_same_generation_mark_after_the_last_payload() {
    for marks_dependency in [true, false] {
        timeout(WAIT, async {
            let lab = Lab::start(Mode::Protected, marks_dependency).await;
            let (entered, witness) = oneshot::channel();
            let (resume, release) = oneshot::channel();
            *lab.owner.gate.lock().unwrap() = Some((entered, release));
            let before = lab.writes();
            let (reply, writes) = tokio::join!(lab.lookup(), async {
                witness.await.unwrap();
                assert_eq!(*lab.owner.visits.lock().unwrap(), lab.read_order());
                assert_eq!(lab.writes(), before);
                let marked = if marks_dependency {
                    blob(FILE)
                } else {
                    lab.other
                };
                lab.mark(marked).await;
                let writes = lab.writes();
                resume.send(()).unwrap();
                writes
            });
            let code = reply.unwrap_err().code();
            if marks_dependency {
                assert!(matches!(code, Code::Aborted | Code::NotFound), "{code:?}");
            } else {
                assert_eq!(
                    code,
                    Code::Aborted,
                    "unrelated mark still changes the exact CONFIG"
                );
                assert_eq!(lab.lookup().await.unwrap(), lab.result);
            }
            assert_eq!(lab.writes(), writes);
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn protected_lookup_leaves_v3_mark_compatible() {
    timeout(WAIT, async {
        let lab = Lab::start(Mode::V3, false).await;
        lab.mark(blob(FILE)).await;
        let writes = lab.writes();
        assert_eq!(lab.lookup().await.unwrap(), lab.result);
        assert_eq!(*lab.owner.visits.lock().unwrap(), lab.read_order());
        assert_eq!(lab.writes(), writes);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn protected_lookup_fences_legacy_and_v3_hits_crossing_activation() {
    for (mode, serial) in [(Mode::Legacy, 0), (Mode::V3, 1)] {
        timeout(WAIT, async {
            let lab = Lab::start(mode, false).await;
            let catalog = &lab.fixture.catalog;
            let original = catalog.snapshot(&[]).await.unwrap().epoch;
            assert_eq!(original.routes.serial(), serial);
            assert!(!original.routes.protected_turnover());
            assert!(original.routes.marked().is_empty());

            let (entered, witness) = oneshot::channel();
            let (resume, release) = oneshot::channel();
            *lab.owner.gate.lock().unwrap() = Some((entered, release));
            let before = lab.writes();
            let (reply, writes) = tokio::join!(lab.lookup(), async {
                witness.await.unwrap();
                assert_eq!(*lab.owner.visits.lock().unwrap(), [blob(FILE)]);
                assert_eq!(lab.writes(), before);

                // This request was admitted under an unprotected snapshot.
                // Let both CONFIG mutations win before its owner proof ends.
                let next = original.routes.protect_turnover().unwrap();
                let activated = catalog.advance(&original, &next, None).await.unwrap();
                assert_eq!(
                    activated.routes.current.generation,
                    original.routes.current.generation
                );
                assert_eq!(activated.routes.serial(), serial + 1);
                assert!(activated.routes.protected_turnover());
                lab.mark(blob(FILE)).await;
                let writes = lab.writes();
                resume.send(()).unwrap();
                writes
            });
            let code = reply
                .expect_err("pre-activation proof returned a hit after the mark")
                .code();
            assert!(
                matches!(code, Code::Aborted | Code::NotFound),
                "serial {serial}: {code:?}"
            );
            assert_eq!(lab.lookup().await.unwrap_err().code(), Code::NotFound);
            lab.assert_cas_read(FILE).await;
            assert_eq!(lab.writes(), writes);
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn protected_lookup_marked_tree_descriptor_misses_before_owner_io() {
    timeout(WAIT, async {
        let lab = Lab::start(Mode::Protected, true).await;
        let (descriptor, bytes) = lab.owner.tree.as_ref().unwrap();
        lab.mark(*descriptor).await;
        let writes = lab.writes();
        assert_eq!(lab.lookup().await.unwrap_err().code(), Code::NotFound);
        assert!(
            lab.owner.visits.lock().unwrap().is_empty(),
            "marked descriptor reached an owner"
        );

        lab.assert_cas_read(bytes).await;
        assert_eq!(*lab.owner.visits.lock().unwrap(), [*descriptor]);
        assert_eq!(lab.writes(), writes);
    })
    .await
    .unwrap();
}

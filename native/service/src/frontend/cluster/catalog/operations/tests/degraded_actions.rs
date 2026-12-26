//! Shared-large file-only ActionCache publication during owner disconnects.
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
    wire::google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use prost::bytes::Bytes;
use std::{io::ErrorKind, time::Duration};
use tokio::{
    net::{TcpSocket, TcpStream},
    time::timeout,
};
use tonic::codegen::BoxStream;

const WAIT: Duration = Duration::from_secs(20);
const LARGE: usize = forge_service::store::OBJECT_LIMIT + 1;
const SMALL: usize = FRAME + 17;
static LARGE_FRAME: [u8; FRAME] = [0x53; FRAME];
static SMALL_FRAME: [u8; FRAME] = [0x86; FRAME];

struct Output {
    resource: String,
    digest: api::Digest,
    blob: Blob,
    frame: &'static [u8; FRAME],
}

impl Output {
    fn new(frame: &'static [u8; FRAME], size: usize) -> Self {
        let mut hash = Sha256::new();
        for offset in (0..size).step_by(FRAME) {
            hash.update(&frame[..FRAME.min(size - offset)]);
        }
        let hash = hash.finalize();
        let digest = api::Digest {
            hash: format!("{hash:x}"),
            size_bytes: size as i64,
        };
        Self {
            resource: format!("blobs/{}/{size}", digest.hash),
            digest,
            blob: (hash.into(), size as u64),
            frame,
        }
    }
}

#[derive(Clone, Copy)]
enum OwnerBehavior {
    Healthy,
    Disconnected,
    ApplicationUnavailable,
    Missing,
    Truncated,
    NotFoundAfterData,
    WrongTail,
}

// Each cell records a single pinned attempt and its offered DATA bytes.
type Visits = [[Option<usize>; 6]; 2];

struct Storage {
    slot: usize,
    pin: Key,
    behavior: OwnerBehavior,
    outputs: Arc<[Output; 2]>,
    visits: Arc<Mutex<Visits>>,
}

#[tonic::async_trait]
impl ByteStream for Storage {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let pins = request.metadata().get_all(REPLICA);
        let mut present = pins.iter();
        let wanted = large_member_pin(&member_header(&self.pin));
        assert_eq!(
            present.next().unwrap().as_encoded_bytes(),
            wanted.as_bytes()
        );
        assert!(present.next().is_none());
        let request = request.into_inner();
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        let index = self
            .outputs
            .iter()
            .position(|output| output.resource == request.resource_name)
            .expect("unexpected dependency request");
        let slot = self.slot;
        let old = self.visits.lock().unwrap()[index][slot].replace(0);
        assert!(
            old.is_none(),
            "duplicate read of dependency {index} on slot {slot}"
        );
        // The smaller dependency is an ordinary complete stream in every
        // responding slot. Faults affect only the other dependency.
        let output = &self.outputs[index];
        let end = if index == 1 {
            match self.behavior {
                OwnerBehavior::Healthy | OwnerBehavior::WrongTail => output.blob.1 as usize,
                OwnerBehavior::Disconnected => unreachable!("no listener on the failed socket"),
                OwnerBehavior::ApplicationUnavailable => {
                    // Same code and text as the local normalizer, but on wire.
                    return Err(Status::unavailable("owner unavailable"));
                }
                OwnerBehavior::Missing => return Err(Status::not_found("fixture payload missing")),
                OwnerBehavior::Truncated => output.blob.1 as usize - 1,
                OwnerBehavior::NotFoundAfterData => FRAME,
            }
        } else {
            output.blob.1 as usize
        };
        let wrong_tail = index == 1 && matches!(self.behavior, OwnerBehavior::WrongTail);
        let frame = output.frame;
        let visits = self.visits.clone();
        let frames = (0..end).step_by(FRAME).map(move |offset| {
            let len = FRAME.min(end - offset);
            let data = if wrong_tail && offset + len == end {
                // This fixture ends in a one-byte frame.
                assert_eq!(len, 1);
                Bytes::from_static(b"\0")
            } else {
                Bytes::from_static(&frame[..len])
            };
            *visits.lock().unwrap()[index][slot].as_mut().unwrap() += data.len();
            Ok(ReadResponse { data })
        });
        let trailers = (index == 1 && matches!(self.behavior, OwnerBehavior::NotFoundAfterData))
            .then(|| Err(Status::not_found("fixture late missing payload")));
        Ok(Response::new(Box::pin(tokio_stream::iter(
            frames.chain(trailers),
        ))))
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Cut {
    revision: i64,
    rows: Vec<Vec<u8>>,
    writes: [usize; 3],
    committed: usize,
}

struct Lab {
    fixture: Fixture,
    outputs: Arc<[Output; 2]>,
    visits: Arc<Mutex<Visits>>,
    spool: SpoolLease,
    _spool_dir: Dir,
    _servers: JoinSet<()>,
    _disconnected: Vec<TcpSocket>,
}

impl Lab {
    async fn start(behavior: &[OwnerBehavior], published: usize) -> Self {
        let outputs = Arc::new([
            Output::new(&SMALL_FRAME, SMALL),
            Output::new(&LARGE_FRAME, LARGE),
        ]);
        // With two groups, these payload hashes fall in different initial
        // buckets. Check the fixture independently of router selection.
        assert_eq!(
            outputs.each_ref().map(|output| output.blob.0[0] & 1),
            [0, 1]
        );
        let visits = Arc::new(Mutex::new([[None; 6]; 2]));
        let mut disconnected = Vec::new();
        let mut ports = Vec::new();
        let mut servers = JoinSet::new();
        for (slot, &behavior) in behavior.iter().enumerate() {
            let bind = (Ipv4Addr::LOCALHOST, 0).into();
            if matches!(behavior, OwnerBehavior::Disconnected) {
                // Keep the port reserved without installing a listener. A
                // real TCP connect is refused without an RPC or a sleep.
                let socket = TcpSocket::new_v4().unwrap();
                socket.bind(bind).unwrap();
                let addr = socket.local_addr().unwrap();
                let error = TcpStream::connect(addr).await.unwrap_err();
                assert_eq!(error.kind(), ErrorKind::ConnectionRefused);
                ports.push(addr.port());
                disconnected.push(socket);
                continue;
            }

            let listener = TcpListener::bind(bind).await.unwrap();
            ports.push(listener.local_addr().unwrap().port());
            let owner = Storage {
                slot,
                pin: [1 + slot as u8; 32],
                behavior,
                outputs: outputs.clone(),
                visits: visits.clone(),
            };
            servers.spawn(async move {
                Server::builder()
                    .add_service(ByteStreamServer::new(owner))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
        }
        let (groups, tail) = ports.as_chunks::<3>();
        assert!(tail.is_empty() && matches!(groups.len(), 1 | 2));
        let ids = (1..=ports.len()).map(|id| [id as u8; 32]).collect();
        let fixture = Fixture::start_roster([0; 3], true, true, groups.to_vec(), ids).await;
        let blobs: Vec<_> = outputs[..published]
            .iter()
            .map(|output| output.blob)
            .collect();
        let catalog = &fixture.catalog;
        catalog.publish(&blobs).await.unwrap();
        let revision = catalog.snapshot(&[]).await.unwrap().epoch.revision;
        assert!(
            catalog
                .put_action_at(ACTION, 1, &prior().encode_to_vec(), Some(revision))
                .await
                .unwrap()
        );
        let dir = Dir::new();
        let spool = SpoolLease::open(&dir.0, 2, 256 << 20).unwrap();
        Self {
            fixture,
            outputs,
            visits,
            spool,
            _spool_dir: dir,
            _servers: servers,
            _disconnected: disconnected,
        }
    }

    fn router(&self, enabled: bool) -> Cluster {
        let mut catalog = Catalog::new(&self.fixture.catalog.base).unwrap();
        if enabled {
            catalog.allow_degraded_actions = true;
        }
        let mut router = base_router(Arc::new(catalog)).unwrap();
        router.spool = Some(self.spool.clone());
        router
    }

    fn cut(&self) -> Cut {
        let ledger = self.fixture.ledger();
        Cut {
            revision: ledger.revision,
            rows: ledger.rows.values().map(Message::encode_to_vec).collect(),
            writes: ledger.calls.writes,
            committed: ledger.calls.committed,
        }
    }

    fn take_visits(&self) -> Visits {
        std::mem::take(&mut *self.visits.lock().unwrap())
    }

    fn result(&self) -> api::ActionResult {
        let output_files = self
            .outputs
            .iter()
            .enumerate()
            .map(|(i, output)| api::OutputFile {
                path: format!("artifact-{i}"),
                digest: Some(output.digest.clone()),
                ..Default::default()
            })
            .collect();
        api::ActionResult {
            output_files,
            ..Default::default()
        }
    }

    async fn publish(&self, enabled: bool) -> Result<api::ActionResult, Status> {
        self.publish_result(enabled, self.result()).await
    }

    async fn publish_result(
        &self,
        enabled: bool,
        result: api::ActionResult,
    ) -> Result<api::ActionResult, Status> {
        self.router(enabled)
            .update_action_result(Request::new(api::UpdateActionResultRequest {
                action_digest: Some(api::Digest {
                    hash: "03".repeat(32),
                    size_bytes: 1,
                }),
                action_result: Some(result),
                digest_function: 1,
                ..Default::default()
            }))
            .await
            .map(Response::into_inner)
    }

    async fn assert_prior(&self) {
        assert_eq!(
            self.fixture.catalog.action_at(ACTION, 1).await.unwrap().0,
            prior().encode_to_vec()
        );
    }
}

fn prior() -> api::ActionResult {
    api::ActionResult {
        exit_code: 17,
        ..Default::default()
    }
}

#[tokio::test]
async fn degraded_file_outputs_require_opt_in_and_refresh_exact_tickets_before_ack() {
    timeout(WAIT, async {
        use OwnerBehavior::{Disconnected, Healthy};
        let lab = Lab::start(&[Healthy, Disconnected, Healthy], 2).await;
        let edges = lab.outputs.each_ref().map(|output| output.blob);
        lab.fixture
            .catalog
            .enqueue_repairs(1, &edges[..1])
            .await
            .unwrap();
        let tickets = edges.map(|(hash, size)| record::ticket(hash, size));
        let (config, receipts, ticket) = {
            let ledger = lab.fixture.ledger();
            ledger.assert_accounting([2, 1, prior().encoded_len() as u64]);
            (
                ledger.rows[CONFIG].encode_to_vec(),
                edges.map(|blob| ledger.rows[&object(blob)].encode_to_vec()),
                ledger.rows[&tickets[0]].clone(),
            )
        };
        let before = lab.cut();

        assert_eq!(
            lab.publish(false).await.unwrap_err().code(),
            Code::Unavailable
        );
        assert_eq!(lab.cut(), before);
        lab.assert_prior().await;
        lab.take_visits();

        assert_eq!(lab.publish(true).await.unwrap(), lab.result());
        assert_eq!(
            lab.take_visits(),
            [SMALL, LARGE].map(|size| [Some(size), None, Some(size), None, None, None])
        );
        let ledger = lab.fixture.ledger();
        let action_key = record::action_key(ACTION, 1);
        let action_row = &ledger.rows[&action_key];
        assert_eq!(action_row.version, 2);
        assert_eq!(
            record::open_action(&action_key, &action_row.value).unwrap(),
            lab.result().encode_to_vec()
        );
        assert_eq!(ledger.rows[CONFIG].encode_to_vec(), config);
        assert_eq!(
            edges.map(|blob| ledger.rows[&object(blob)].encode_to_vec()),
            receipts
        );
        assert_eq!(
            ledger.rows.keys().filter(|key| queue_key(key)).count(),
            tickets.len()
        );
        let [renewed, added] = tickets.each_ref().map(|key| &ledger.rows[key]);
        assert_eq!(renewed.created, ticket.created);
        assert_eq!(renewed.version, ticket.version + 1);
        assert_eq!(added.version, 1);
        assert_eq!(added.created, added.revision);
        for ticket in [renewed, added] {
            assert!(before.revision < ticket.revision && ticket.revision < action_row.revision);
        }
        ledger.assert_accounting([2, 1, lab.result().encoded_len() as u64]);
    })
    .await
    .expect("degraded publication deadline");
}

#[tokio::test]
async fn responding_owner_refusals_are_not_eligible_disconnects() {
    timeout(WAIT, async {
        use OwnerBehavior::{ApplicationUnavailable, Healthy, Missing, Truncated};
        for (fault, offered, code) in [
            (ApplicationUnavailable, 0, Code::Unavailable),
            (Missing, 0, Code::FailedPrecondition),
            (Truncated, LARGE - 1, Code::DataLoss),
        ] {
            let lab = Lab::start(&[Healthy, fault, Healthy], 2).await;
            let before = lab.cut();
            assert_eq!(lab.publish(true).await.unwrap_err().code(), code);
            assert_eq!(lab.take_visits()[1][1], Some(offered));
            assert_eq!(lab.cut(), before);
            lab.assert_prior().await;
        }
    })
    .await
    .expect("responding owner refusal deadline");
}

#[tokio::test]
async fn degraded_action_cannot_omit_an_owner_that_reports_missing_after_data() {
    timeout(WAIT, async {
        use OwnerBehavior::{Healthy, NotFoundAfterData};
        let lab = Lab::start(&[Healthy, NotFoundAfterData, Healthy], 2).await;
        // Keep a real ticket to catch both spurious new debt and a refresh
        // of an existing obligation for the failing dependency.
        lab.fixture
            .catalog
            .enqueue_repairs(1, &[lab.outputs[1].blob])
            .await
            .unwrap();
        let before = lab.cut();

        let error = lab.publish(true).await.unwrap_err();
        assert_eq!(error.code(), Code::DataLoss);
        // A bare NotFound or clean short stream cannot produce this error.
        // This confirms the router consumed DATA before the error trailer.
        assert_eq!(error.message(), "replica disappeared mid-read");
        assert_eq!(lab.take_visits()[1][1], Some(FRAME));
        assert_eq!(lab.cut(), before);
        lab.assert_prior().await;
    })
    .await
    .expect("late trailer refusal deadline");
}

#[tokio::test]
async fn disconnected_owner_does_not_excuse_same_length_corruption_on_a_survivor() {
    timeout(WAIT, async {
        use OwnerBehavior::{Disconnected, Healthy, WrongTail};
        let lab = Lab::start(&[Disconnected, Healthy, WrongTail], 2).await;
        let before = lab.cut();
        assert_eq!(lab.publish(true).await.unwrap_err().code(), Code::DataLoss);
        assert_eq!(lab.take_visits()[1][2], Some(LARGE));
        assert_eq!(lab.cut(), before);
        lab.assert_prior().await;
    })
    .await
    .expect("corrupt survivor refusal deadline");
}

#[tokio::test]
async fn degraded_action_refuses_two_owner_identities_across_the_closure() {
    timeout(WAIT, async {
        use OwnerBehavior::{Disconnected, Healthy};
        // Both gaps are slot zero, but the pins (and endpoints) differ.
        // Each dependency still has two exact copies in its own group.
        let lab = Lab::start(
            &[
                Disconnected,
                Healthy,
                Healthy,
                Disconnected,
                Healthy,
                Healthy,
            ],
            2,
        )
        .await;
        let before = lab.cut();
        lab.publish(true)
            .await
            .expect_err("two distinct owners were omitted");
        assert_eq!(lab.cut(), before);
        lab.assert_prior().await;
    })
    .await
    .expect("closure-wide outage refusal deadline");
}

#[tokio::test]
async fn degraded_action_cannot_mint_a_receipt_for_an_unpublished_dependency() {
    timeout(WAIT, async {
        use OwnerBehavior::{Disconnected, Healthy};
        let lab = Lab::start(&[Healthy, Disconnected, Healthy], 1).await;
        let before = lab.cut();
        assert_eq!(
            lab.publish(true).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        assert_eq!(lab.take_visits(), [[None; 6]; 2]);
        assert_eq!(lab.cut(), before);
        lab.assert_prior().await;
    })
    .await
    .expect("receipt gate deadline");
}

#[tokio::test]
async fn one_missing_owner_allows_cross_group_action_and_tickets_only_its_output() {
    timeout(WAIT, async {
        use OwnerBehavior::{Disconnected, Healthy};
        let lab = Lab::start(
            &[Healthy, Healthy, Disconnected, Healthy, Healthy, Healthy],
            2,
        )
        .await;
        let edges = lab.outputs.each_ref().map(|output| output.blob);
        let (before, receipts, config) = {
            let ledger = lab.fixture.ledger();
            assert!(!ledger.rows.keys().any(|key| queue_key(key)));
            (
                ledger.revision,
                edges.map(|edge| ledger.rows[&object(edge)].encode_to_vec()),
                ledger.rows[CONFIG].encode_to_vec(),
            )
        };

        let result = lab.result();
        assert_eq!(lab.publish(true).await.unwrap(), result);
        assert_eq!(
            lab.take_visits(),
            [
                [Some(SMALL), Some(SMALL), None, None, None, None],
                [None, None, None, Some(LARGE), Some(LARGE), Some(LARGE)],
            ]
        );
        let ledger = lab.fixture.ledger();
        let action_key = record::action_key(ACTION, 1);
        let action = &ledger.rows[&action_key];
        assert_eq!(action.version, 2);
        assert_eq!(
            record::open_action(&action_key, &action.value).unwrap(),
            result.encode_to_vec()
        );
        let ticket_key = record::ticket(edges[0].0, edges[0].1);
        assert_eq!(
            ledger
                .rows
                .keys()
                .filter(|key| queue_key(key))
                .collect::<Vec<_>>(),
            [&ticket_key]
        );
        let ticket = &ledger.rows[&ticket_key];
        assert!(before < ticket.revision && ticket.revision < action.revision);
        assert_eq!(
            edges.map(|edge| ledger.rows[&object(edge)].encode_to_vec()),
            receipts
        );
        assert_eq!(ledger.rows[CONFIG].encode_to_vec(), config);
        ledger.assert_accounting([2, 1, result.encoded_len() as u64]);
    })
    .await
    .expect("cross-group publication deadline");
}

#[tokio::test]
async fn pending_append_and_rebuild_keep_action_proof_strict_in_the_other_group() {
    timeout(WAIT, async {
        use OwnerBehavior::{Disconnected, Healthy};
        for rebuilding in [false, true] {
            let lab = Lab::start(
                &[Healthy, Healthy, Disconnected, Healthy, Healthy, Healthy],
                2,
            )
            .await;
            let catalog = &lab.fixture.catalog;
            let active = catalog.snapshot(&[]).await.unwrap().epoch;
            // Reserve the pending ports to keep other fixtures out. Confirm
            // the dependency stays in group zero so no target failure can
            // account for the rejection.
            let mut pending_sockets = Vec::new();
            let transition = if rebuilding {
                // Replace an owner in group one. The action below needs
                // only group zero, so no RPC can hit the changed pin.
                active
                    .routes
                    .begin_replacement(&catalog.base, 5, [6; 32], [9; 32])
                    .unwrap()
            } else {
                let target = crate::frontend::cluster::placement::Placement::initial(2)
                    .unwrap()
                    .append(1)
                    .unwrap();
                assert_eq!(target.route(&lab.outputs[0].blob.0), 0);
                let ports = std::array::from_fn(|_| {
                    let socket = TcpSocket::new_v4().unwrap();
                    socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
                    let port = socket.local_addr().unwrap().port();
                    pending_sockets.push(socket);
                    port
                });
                active
                    .routes
                    .begin(&catalog.base, ports, [[7; 32], [8; 32], [9; 32]], 1)
                    .unwrap()
            };
            let installed = catalog.advance(&active, &transition, None).await.unwrap();
            assert!(installed.revision > active.revision);
            assert_eq!(installed.routes.rebuilding(), rebuilding.then_some(5));
            assert_eq!(installed.routes.next.is_some(), !rebuilding);
            let before = lab.cut();
            let mut result = lab.result();
            result.output_files.truncate(1);
            for enabled in [false, true] {
                let error = lab
                    .publish_result(enabled, result.clone())
                    .await
                    .expect_err("a transition still requires strict owner proofs");
                assert_eq!(error.code(), Code::Unavailable);
                assert_eq!(
                    lab.take_visits(),
                    [
                        [Some(SMALL), Some(SMALL), None, None, None, None],
                        [None; 6],
                    ]
                );
                assert_eq!(lab.cut(), before);
                lab.assert_prior().await;
            }
        }
    })
    .await
    .expect("strict transition publication deadline");
}

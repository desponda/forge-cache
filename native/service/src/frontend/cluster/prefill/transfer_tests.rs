use super::*;
use crate::{
    cas_dir::Dir,
    frontend::owner::Owner,
    incoming::{AdmissionLayer, member_header},
    wire::{
        forge::migration::v1::{
            Entry, ListResponse,
            migration_server::{Migration, MigrationServer},
        },
        google::bytestream::{
            QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse,
            WriteRequest, WriteResponse,
            byte_stream_server::{ByteStream, ByteStreamServer},
        },
    },
};
use prost::bytes::Bytes;
use std::{
    collections::BTreeMap,
    net::Ipv4Addr,
    sync::{Arc, Mutex},
};
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};
use tonic::{
    Code, Request, Response, Status, Streaming,
    codegen::BoxStream,
    transport::{Channel, Server, server::TcpIncoming},
};

const MEMBER: [u8; 32] = [17; 32];
const WAIT: Duration = Duration::from_secs(8);
type Rpc<T> = std::result::Result<Response<T>, Status>;

#[derive(Clone)]
struct Blob {
    key: [u8; 32],
    data: Bytes,
}

impl Blob {
    fn entry(&self) -> Entry {
        Entry {
            digest: self.key.to_vec(),
            size: self.data.len() as u64,
        }
    }

    fn name(&self) -> String {
        let hash: sha2::digest::Output<Sha256> = self.key.into();
        format!("blobs/{hash:x}/{}", self.data.len())
    }
}

#[derive(Default, Debug, PartialEq, Eq)]
struct Trace {
    cursors: Vec<Vec<u8>>,
    reads: Vec<String>,
}

#[derive(Clone)]
struct Script {
    page: ListResponse,
    replies: Arc<BTreeMap<String, std::result::Result<Bytes, Status>>>,
    trace: Arc<Mutex<Trace>>,
}

#[tonic::async_trait]
impl Migration for Script {
    async fn list_cas(&self, request: Request<ListRequest>) -> Rpc<ListResponse> {
        let mut trace = self.trace.lock().unwrap();
        if trace.cursors.len() >= 2 {
            return Err(Status::data_loss("unexpected migration page"));
        }
        trace.cursors.push(request.into_inner().after);
        Ok(Response::new(self.page.clone()))
    }
}

#[tonic::async_trait]
impl ByteStream for Script {
    async fn read(&self, request: Request<ReadRequest>) -> Rpc<BoxStream<ReadResponse>> {
        let request = request.into_inner();
        let mut trace = self.trace.lock().unwrap();
        if trace.reads.len() >= 3 || request.read_offset != 0 || request.read_limit != 0 {
            return Err(Status::data_loss("unexpected prefill read"));
        }
        trace.reads.push(request.resource_name.clone());
        let data = self
            .replies
            .get(&request.resource_name)
            .ok_or_else(|| Status::data_loss("unexpected prefill digest"))?
            .clone()?;
        Ok(Response::new(Box::pin(tokio_stream::iter([Ok(
            ReadResponse { data },
        )]))))
    }

    async fn write(&self, _: Request<Streaming<WriteRequest>>) -> Rpc<WriteResponse> {
        Err(Status::unimplemented("synthetic source is read-only"))
    }

    async fn query_write_status(
        &self,
        _: Request<QueryWriteStatusRequest>,
    ) -> Rpc<QueryWriteStatusResponse> {
        Err(Status::unimplemented("synthetic source is read-only"))
    }
}

struct Peer {
    frontend: Frontend,
    trace: Arc<Mutex<Trace>>,
    server: JoinHandle<()>,
}

impl Peer {
    async fn start(
        page: ListResponse,
        replies: impl IntoIterator<Item = (String, std::result::Result<Bytes, Status>)>,
        expected_id: [u8; 32],
    ) -> Self {
        let trace = Arc::new(Mutex::new(Trace::default()));
        let script = Script {
            page,
            replies: Arc::new(replies.into_iter().collect()),
            trace: trace.clone(),
        };
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            Server::builder()
                .layer(AdmissionLayer::new(Some(member_header(&MEMBER))))
                .add_service(MigrationServer::new(script.clone()))
                .add_service(ByteStreamServer::new(script))
                .serve_with_incoming(TcpIncoming::from(listener))
                .await
                .unwrap();
        });
        let endpoint = Channel::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_timeout(Duration::from_secs(2))
            .buffer_size(8);
        let mut frontend = Frontend::new(Owner::new(endpoint, addr.port()), false);
        frontend.replica = Some(member_header(&expected_id));
        Self {
            frontend,
            trace,
            server,
        }
    }

    fn assert_trace(&self, cursors: Vec<Vec<u8>>, reads: Vec<String>) {
        assert_eq!(*self.trace.lock().unwrap(), Trace { cursors, reads });
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn targets() -> [Dir; 3] {
    std::array::from_fn(|_| Dir::new())
}

fn job(dirs: &[Dir; 3], pages: u64) -> CopyJob {
    let current = Placement::initial(1).unwrap();
    CopyJob {
        targets: dirs
            .iter()
            .map(|dir| Store::open(&dir.0, 4096, 16, 32).unwrap())
            .collect(),
        next: current.append(1).unwrap(),
        current,
        remaining: 8,
        pages,
        pace: Pacer {
            next: tokio::time::Instant::now(),
            rate: 64 << 20,
        },
        bytes: 0,
    }
}

fn moving(job: &CopyJob) -> [Blob; 3] {
    let mut blobs: Vec<_> = (0..64u32)
        .map(|n| Blob {
            key: Sha256::digest(n.to_le_bytes()).into(),
            data: Bytes::copy_from_slice(&n.to_le_bytes()),
        })
        .filter(|blob| job.current.route(&blob.key) == 0 && job.next.route(&blob.key) == 1)
        .take(3)
        .collect();
    blobs.sort_unstable_by_key(|blob| blob.key);
    blobs.try_into().ok().expect("three moving fixture digests")
}

async fn copy(
    job: &mut CopyJob,
    peer: &Peer,
    cursor: Option<[u8; 32]>,
    defer: bool,
) -> Result<Source> {
    timeout(WAIT, job.source(&peer.frontend, 0, cursor, defer))
        .await
        .expect("synthetic source timed out")
}

fn assert_copies(job: &CopyJob, present: &[&Blob], missing: &[&Blob]) {
    assert_eq!(job.targets.len(), 3);
    for target in &job.targets {
        for blob in present {
            assert_eq!(
                target
                    .get(blob.key, blob.data.len() as u64)
                    .unwrap()
                    .as_deref(),
                Some(blob.data.as_ref())
            );
        }
        for blob in missing {
            assert_eq!(target.get(blob.key, blob.data.len() as u64).unwrap(), None);
        }
    }
}

#[test]
fn page_plan_copies_partial_targets_and_stops_at_each_budget() {
    let dirs = targets();
    let mut job = job(&dirs, 0);
    let [complete, partial, _] = moving(&job);
    for (index, target) in job.targets.iter_mut().enumerate() {
        target.put(complete.key, &complete.data).unwrap();
        if index < 2 {
            target.put(partial.key, &partial.data).unwrap();
        }
    }
    let size = partial.data.len() as u64;
    let malformed = Entry {
        size: 0,
        ..partial.entry()
    };
    let entries = [complete.entry(), partial.entry(), malformed];
    for (remaining, bytes) in [(1, 0), (8, COPY_BYTE_LIMIT - size + 1)] {
        job.remaining = remaining;
        job.bytes = bytes;
        let plan = job.plan_page(0, None, &entries);
        assert_eq!(plan.copies, [(partial.key, size)]);
        assert_eq!(plan.end.unwrap(), Some(partial.key));
    }

    // Presence has to match the length even when every target has the key.
    let wrong_size = Entry {
        size: complete.data.len() as u64 + 1,
        ..complete.entry()
    };
    let plan = job.plan_page(0, None, std::slice::from_ref(&wrong_size));
    assert_eq!(plan.copies, [(complete.key, wrong_size.size)]);
    assert_eq!(plan.end.unwrap(), Some(complete.key));
}

#[tokio::test]
async fn earlier_remote_failure_takes_precedence_over_later_invalid_entry() {
    let dirs = targets();
    let mut job = job(&dirs, 0);
    let [copied, unavailable, later] = moving(&job);
    let peer = Peer::start(
        ListResponse {
            entries: vec![
                copied.entry(),
                unavailable.entry(),
                Entry {
                    size: 0,
                    ..later.entry()
                },
            ],
            more: false,
        },
        [
            (copied.name(), Ok(copied.data.clone())),
            (
                unavailable.name(),
                Err(Status::unavailable("source read unavailable")),
            ),
        ],
        MEMBER,
    )
    .await;
    assert!(matches!(
        copy(&mut job, &peer, None, true).await.unwrap(),
        Source::Deferred
    ));
    assert_copies(&job, &[&copied], &[&unavailable, &later]);
    assert_eq!(
        (job.pages, job.remaining, job.bytes),
        (1, 7, copied.data.len() as u64)
    );
    peer.assert_trace(vec![vec![]], vec![copied.name(), unavailable.name()]);
}

#[tokio::test]
async fn deferred_read_on_page_1024_flushes_and_restarts_at_the_next_member() {
    let dirs = targets();
    let mut first_job = job(&dirs, 1023);
    let id = first_job.targets[0].ensure_member_id().unwrap();
    let [next_blob, copied, unavailable] = moving(&first_job);
    let first = Peer::start(
        ListResponse {
            entries: vec![copied.entry(), unavailable.entry()],
            more: false,
        },
        [
            (copied.name(), Ok(copied.data.clone())),
            (
                unavailable.name(),
                Err(Status::unavailable("source read unavailable")),
            ),
        ],
        MEMBER,
    )
    .await;
    let second = Peer::start(
        ListResponse {
            entries: vec![next_blob.entry()],
            more: false,
        },
        [(next_blob.name(), Ok(next_blob.data.clone()))],
        MEMBER,
    )
    .await;

    // The first source already consumed 1023 pages. Use a nonempty exclusive
    // cursor to distinguish that request from the next member's fresh scan.
    let initial_cursor = Some(next_blob.key);
    assert!(matches!(
        copy(&mut first_job, &first, initial_cursor, true)
            .await
            .unwrap(),
        Source::Deferred
    ));
    assert_eq!(
        (first_job.pages, first_job.remaining, first_job.bytes),
        (1024, 7, copied.data.len() as u64)
    );
    assert_copies(&first_job, &[&copied], &[&unavailable, &next_blob]);

    let next = after_deferral(0, 3);
    assert_eq!(next, Some((0, [u8::MAX; 32])));
    checkpoint(&dirs[0].0, id, next).unwrap();
    drop(first_job);

    let mut resumed = job(&dirs, 0);
    assert_eq!(resumed.targets[0].member_id().unwrap(), Some(id));
    let (index, cursor) = resume(&dirs[0].0, id).unwrap();
    let (index, cursor) = advance_finished(index, cursor);
    assert_eq!((index, cursor), (1, None));
    let peers = [&first, &second];
    assert!(matches!(
        copy(&mut resumed, peers[index], cursor, true)
            .await
            .unwrap(),
        Source::Complete
    ));
    assert_eq!(
        (resumed.pages, resumed.remaining, resumed.bytes),
        (1, 7, next_blob.data.len() as u64)
    );
    assert_copies(&resumed, &[&copied, &next_blob], &[&unavailable]);
    first.assert_trace(
        vec![next_blob.key.to_vec()],
        vec![copied.name(), unavailable.name()],
    );
    second.assert_trace(vec![vec![]], vec![next_blob.name()]);
}

#[tokio::test]
async fn corrupt_bytes_and_strict_unavailability_abort_without_flushing_pending_data() {
    for (defer, code) in [(true, Code::DataLoss), (false, Code::Unavailable)] {
        let dirs = targets();
        let mut job = job(&dirs, 1023);
        let [good, bad, _] = moving(&job);
        let mut corrupt = bad.data.to_vec();
        corrupt[0] ^= 1;
        let bad_reply = if defer {
            Ok(Bytes::from(corrupt))
        } else {
            Err(Status::unavailable("source read unavailable"))
        };
        let peer = Peer::start(
            ListResponse {
                entries: vec![good.entry(), bad.entry()],
                more: false,
            },
            [
                (good.name(), Ok(good.data.clone())),
                (bad.name(), bad_reply),
            ],
            MEMBER,
        )
        .await;

        let Err(error) = copy(&mut job, &peer, None, defer).await else {
            panic!("fatal source read was deferred or accepted");
        };
        assert_eq!(error.downcast_ref::<Status>().unwrap().code(), code);
        assert_eq!(
            (job.pages, job.remaining, job.bytes),
            (1024, 7, good.data.len() as u64)
        );
        assert_copies(&job, &[], &[&good, &bad]);
        peer.assert_trace(vec![vec![]], vec![good.name(), bad.name()]);
    }
}

#[tokio::test]
async fn malformed_catalog_and_wrong_storage_member_never_defer() {
    let dirs = targets();
    let mut job = job(&dirs, 1023);
    let [blob, _, _] = moving(&job);
    let malformed = Peer::start(
        ListResponse {
            entries: vec![blob.entry()],
            more: true,
        },
        [],
        MEMBER,
    )
    .await;
    let wrong_member = Peer::start(
        ListResponse {
            entries: vec![blob.entry()],
            more: false,
        },
        [],
        [23; 32],
    )
    .await;

    let Err(error) = copy(&mut job, &malformed, None, true).await else {
        panic!("malformed page was deferred or accepted");
    };
    assert_eq!(error.to_string(), "invalid migration page length");
    malformed.assert_trace(vec![vec![]], vec![]);

    let Err(error) = copy(&mut job, &wrong_member, None, true).await else {
        panic!("wrong storage member was deferred or accepted");
    };
    let status = error.downcast_ref::<Status>().unwrap();
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(status.message(), "wrong storage member");
    wrong_member.assert_trace(vec![], vec![]);
    assert_eq!((job.pages, job.remaining, job.bytes), (1023, 8, 0));
    assert_copies(&job, &[], &[&blob]);
}

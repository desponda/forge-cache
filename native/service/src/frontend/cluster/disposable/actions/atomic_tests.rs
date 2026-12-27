use super::*;
use crate::frontend::cluster::disposable::handoff::Handoff;
use std::time::Duration;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(3);
const BLOBS: [&[u8]; 2] = [b"one", b"other"];
const HIT_BYTES: u64 = 16 << 20;

enum Answer {
    Exact,
    Missing,
    LateMissing,
    Corrupt,
}

struct Read {
    request: ReadRequest,
    reply: oneshot::Sender<Answer>,
}

#[tonic::async_trait]
impl ByteStream for Script {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let request = request.into_inner();
        let matches = |bytes| {
            let digest = digest(bytes);
            request.resource_name == format!("blobs/{}/{}", digest.hash, digest.size_bytes)
        };
        let bytes = BLOBS
            .into_iter()
            .find(|&bytes| matches(bytes))
            .ok_or_else(|| Status::internal("unexpected fixture resource"))?;
        let (reply, next) = oneshot::channel();
        self.0
            .send(Read { request, reply })
            .await
            .map_err(|_| Status::internal("fixture controller closed"))?;
        let answer = next
            .await
            .map_err(|_| Status::cancelled("fixture released its gate"))?;
        let frame = |bytes| {
            Ok(ReadResponse {
                data: Bytes::from_static(bytes),
            })
        };
        let frames = match answer {
            Answer::Exact => vec![frame(bytes)],
            Answer::Missing => return Err(Status::not_found("fixture dependency absent")),
            Answer::LateMissing => vec![
                frame(&bytes[..1]),
                Err(Status::not_found("late fixture miss")),
            ],
            Answer::Corrupt => {
                // Exact length and normal stream completion. Only the
                // digest can distinguish this from the expected object.
                vec![Ok(ReadResponse {
                    data: Bytes::from(vec![0; bytes.len()]),
                })]
            }
        };
        Ok(Response::new(Box::pin(iter(frames))))
    }

    async fn write(
        &self,
        _: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        Err(Status::unimplemented("fixture peer is read only"))
    }

    async fn query_write_status(
        &self,
        _: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        Err(Status::unimplemented("fixture peer is read only"))
    }
}

struct Script(mpsc::Sender<Read>);
type Action = JoinHandle<Result<Response<ActionResult>, Status>>;

struct Fixture {
    router: Disposable,
    requested: mpsc::Receiver<Read>,
    owner: JoinHandle<()>,
    key: api::Digest,
    result: ActionResult,
    _dir: Dir,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.owner.abort();
    }
}

impl Fixture {
    async fn new() -> Self {
        let (send, requested) = mpsc::channel(1);
        let (frontend, owner) = peer(Script(send)).await;
        let dir = Dir::new();
        let router = Disposable {
            owners: vec![frontend].into(),
            placement: Arc::new(Placement::initial(1).unwrap()),
            local_verify: false,
            handoff: Some(Handoff::new()),
            growth: None,
            spool: None,
            actions: crate::frontend::cluster::disposable::records::Records::Local(Cache::new(
                Store::open(&dir.0, 1 << 20, 16, 32).unwrap(),
            )),
        };
        let key = digest(b"seeded action");
        let result = ActionResult {
            output_files: vec![api::OutputFile {
                path: "file".into(),
                digest: Some(digest(BLOBS[0])),
                ..Default::default()
            }],
            stdout_digest: Some(digest(BLOBS[1])),
            ..Default::default()
        };
        let mut fixture = Self {
            router,
            requested,
            owner,
            key,
            result,
            _dir: dir,
        };
        let router = fixture.router.clone();
        let request = Request::new(UpdateActionResultRequest {
            action_digest: Some(fixture.key.clone()),
            action_result: Some(fixture.result.clone()),
            ..Default::default()
        });
        let mut seed = tokio::spawn(async move { router.update_action_result(request).await });
        fixture
            .second(&mut seed)
            .await
            .send(Answer::Exact)
            .ok()
            .expect("seed second read");
        fixture.positive(seed).await;
        fixture.unpublished();
        fixture
    }

    fn handoff(&self) -> &Handoff {
        self.router.handoff.as_ref().unwrap()
    }

    fn lookup(&self) -> Action {
        let router = self.router.clone();
        let request = Request::new(GetActionResultRequest {
            action_digest: Some(self.key.clone()),
            ..Default::default()
        });
        tokio::spawn(async move { router.get_action_result(request).await })
    }

    async fn receipt(&mut self, action: &mut Action) -> Read {
        timeout(WAIT, async {
            tokio::select! {
                read = self.requested.recv() => read.expect("owner receipt"),
                result = action => panic!("action finished before its required proof read: {result:?}"),
            }
        })
        .await
        .expect("bounded owner receipt")
    }

    async fn second(&mut self, action: &mut Action) -> oneshot::Sender<Answer> {
        // Payload iteration order is unspecified. Accept either first
        // dependency, then require the other exact resource and whole read.
        let first = self.receipt(action).await;
        let first_slot = slot(&first.request);
        first
            .reply
            .send(Answer::Exact)
            .ok()
            .expect("first read pending");
        let second = self.receipt(action).await;
        assert_eq!(slot(&second.request), 1 - first_slot);
        // Reads are serial. Reaching this barrier means the first body
        // finished and verified, with the second response still withheld.
        second.reply
    }

    async fn positive(&self, action: Action) {
        assert_eq!(finish(action).await.unwrap().into_inner(), self.result);
    }

    fn unpublished(&self) {
        for bytes in BLOBS {
            assert!(self.handoff().lookup(edge(bytes)).is_none());
        }
    }

    async fn publish_control(&mut self) {
        let mut control = self.lookup();
        self.second(&mut control)
            .await
            .send(Answer::Exact)
            .ok()
            .expect("control second read");
        self.positive(control).await;
        for bytes in BLOBS {
            assert_eq!(self.handoff().lookup(edge(bytes)).unwrap().as_ref(), bytes);
        }
    }
}

fn slot(request: &ReadRequest) -> usize {
    assert_eq!((request.read_offset, request.read_limit), (0, 0));
    BLOBS
        .iter()
        .position(|bytes| {
            let digest = digest(bytes);
            request.resource_name == format!("blobs/{}/{}", digest.hash, digest.size_bytes)
        })
        .expect("known dependency receipt")
}

async fn finish(action: Action) -> Result<Response<ActionResult>, Status> {
    timeout(WAIT, action)
        .await
        .expect("bounded action completion")
        .expect("action task exit")
}

fn pressure(handoff: &Handoff, leave: u64) -> Vec<Stage> {
    // Charge the real allocator with pending reservations only. This
    // avoids a payload allocation or expiry clock in the oracle.
    (1..=4)
        .map(|id| {
            let size = HIT_BYTES - if id == 4 { leave } else { 0 };
            handoff
                .begin(&[([id; 32], size)])
                .expect("pressure reservation")
        })
        .collect()
}

#[tokio::test]
async fn disposable_handoff_atomic_failure_and_cancellation_discard_staged_bytes() {
    let mut fixture = Fixture::new().await;
    let bytes = BLOBS.map(edge);
    let held = pressure(fixture.handoff(), bytes.iter().map(|edge| edge.1).sum());
    for (failure, code) in [
        (Answer::Missing, Code::NotFound),
        (Answer::LateMissing, Code::DataLoss),
    ] {
        let mut lookup = fixture.lookup();
        let gate = fixture.second(&mut lookup).await;
        fixture.unpublished();
        assert!(fixture.handoff().begin(&[([9; 32], 1)]).is_none());
        gate.send(failure)
            .ok()
            .expect("invalid second proof released");
        assert_eq!(finish(lookup).await.unwrap_err().code(), code);
        fixture.unpublished();
        assert!(
            fixture.handoff().begin(&bytes).is_some(),
            "failed proof leaked reservations"
        );
    }

    let mut lookup = fixture.lookup();
    let gate = fixture.second(&mut lookup).await;
    fixture.unpublished();
    assert!(fixture.handoff().begin(&[([9; 32], 1)]).is_none());
    lookup.abort();
    assert!(
        timeout(WAIT, lookup)
            .await
            .unwrap()
            .unwrap_err()
            .is_cancelled()
    );
    // Releasing a late healthy answer cannot complete the cancelled lookup.
    let _ = gate.send(Answer::Exact);
    fixture.unpublished();
    assert!(
        fixture.handoff().begin(&bytes).is_some(),
        "cancelled proof leaked reservations"
    );
    drop(held);
    fixture.publish_control().await;
}

#[tokio::test]
async fn disposable_handoff_atomic_reservation_refusal_preserves_corrupt_proof_error() {
    let mut fixture = Fixture::new().await;
    let held = pressure(fixture.handoff(), 0);
    assert!(fixture.handoff().begin(&BLOBS.map(edge)).is_none());
    let mut lookup = fixture.lookup();
    let gate = fixture.second(&mut lookup).await;
    fixture.unpublished();
    gate.send(Answer::Corrupt)
        .ok()
        .expect("corrupt second proof released");
    assert_eq!(finish(lookup).await.unwrap_err().code(), Code::DataLoss);
    fixture.unpublished();

    let mut control = fixture.lookup();
    fixture
        .second(&mut control)
        .await
        .send(Answer::Exact)
        .ok()
        .expect("healthy proof under pressure");
    assert_eq!(finish(control).await.unwrap_err().code(), Code::NotFound);
    fixture.unpublished();

    drop(held);
    fixture.publish_control().await;
}

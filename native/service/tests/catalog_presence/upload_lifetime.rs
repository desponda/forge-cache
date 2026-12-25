use super::*;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::sleep,
};
use wire::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, WriteRequest, WriteResponse,
    byte_stream_client::ByteStreamClient,
};

#[path = "upload_lifetime/degraded.rs"]
mod degraded;

const SLOTS: usize = 4;
const LENGTH: usize = 8 * 1024;
const OVERLAP: Duration = Duration::from_millis(750);
const CANCELLATION: Duration = Duration::from_millis(500);

struct Object {
    key: Vec<u8>,
    resource: String,
    upload: String,
    body: Vec<u8>,
}

impl Object {
    fn new(index: usize) -> Self {
        let body = vec![index as u8 + 1; LENGTH];
        let digest = Sha256::digest(&body);
        let mut key = b"/forge/v1/b/".to_vec();
        key.extend(digest);
        key.extend((body.len() as u64).to_be_bytes());
        let resource = format!("blobs/{digest:x}/{}", body.len());
        Self {
            key,
            upload: format!("uploads/quorum-hold-{index}/{resource}"),
            resource,
            body,
        }
    }
}

#[derive(Clone, PartialEq, Message)]
struct Put {
    #[prost(bytes, tag = "1")]
    key: Vec<u8>,
    #[prost(bytes, tag = "2")]
    value: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct Mutation {
    #[prost(message, optional, tag = "2")]
    put: Option<Put>,
}

fn put(key: &[u8], value: &[u8]) -> Vec<u8> {
    Mutation {
        put: Some(Put {
            key: key.to_vec(),
            value: seal(key, value),
        }),
    }
    .encode_to_vec()
}

struct Pause {
    index: usize,
    release: oneshot::Sender<()>,
}

pub(super) struct Publications {
    reads: [Transaction; SLOTS],
    writes: [Transaction; SLOTS],
    pauses: mpsc::Sender<Pause>,
}

impl Publications {
    fn new(
        objects: &[Object; SLOTS],
        fixture: &MetadataFixture,
        pauses: mpsc::Sender<Pause>,
    ) -> Self {
        let config_fingerprint = Sha256::digest(&fixture.config);
        let reads = objects.each_ref().map(|object| {
            let mut read = fixture.ready.clone();
            read.success.insert(0, get(&object.key));
            read
        });
        let writes = objects.each_ref().map(|object| {
            let mut comparisons = fixture.bootstrap.comparisons.clone();
            comparisons.extend(fixture.ready.comparisons.clone());
            comparisons.push(
                Revision {
                    target: 2,
                    key: USAGE.to_vec(),
                    version: None,
                    modified: Some(1),
                }
                .encode_to_vec(),
            );
            comparisons.push(
                Revision {
                    target: 0,
                    key: object.key.clone(),
                    version: Some(0),
                    modified: None,
                }
                .encode_to_vec(),
            );
            let mut usage = [0u8; 24];
            usage[7] = 1;
            Transaction {
                comparisons,
                success: vec![put(&object.key, &config_fingerprint), put(USAGE, &usage)],
                failure: vec![],
            }
        });
        Self {
            reads,
            writes,
            pauses,
        }
    }

    pub(super) fn is_unpublished_read(&self, request: &Transaction) -> bool {
        self.reads.contains(request)
    }

    pub(super) async fn hold(&self, request: &Transaction) -> Option<Status> {
        let index = self.writes.iter().position(|write| write == request)?;
        let (release, held) = oneshot::channel();
        if self.pauses.try_send(Pause { index, release }).is_err() {
            return Some(Status::internal("publication barrier overflow"));
        }
        let _ = held.await;
        Some(Status::unavailable("fixture withheld catalog publication"))
    }
}

type Client = ByteStreamClient<Channel>;
type Writer = JoinHandle<Result<Response<WriteResponse>, Status>>;

async fn client(service: &Service) -> Client {
    let channel = timeout(
        CALL,
        Channel::from_shared(format!("http://{}", service.ready.address))
            .unwrap()
            .connect(),
    )
    .await
    .expect("fixture connection deadline")
    .expect("connect ByteStream fixture");
    ByteStreamClient::new(channel).max_decoding_message_size(LENGTH + 1024)
}

fn start_writes(client: &Client, objects: &[Object; SLOTS]) -> [Writer; SLOTS] {
    objects.each_ref().map(|object| {
        let mut client = client.clone();
        let frame = WriteRequest {
            resource_name: object.upload.clone(),
            write_offset: 0,
            finish_write: true,
            data: object.body.clone(),
        };
        tokio::spawn(async move { client.write(tokio_stream::iter([frame])).await })
    })
}

async fn wait_for_pauses(pauses: &mut mpsc::Receiver<Pause>) -> [oneshot::Sender<()>; SLOTS] {
    timeout(CALL, async {
        let mut gates = [const { None }; SLOTS];
        for _ in 0..SLOTS {
            let Pause { index, release } = pauses.recv().await.expect("catalog entered mutation");
            assert!(gates[index].replace(release).is_none(), "unexpected retry");
        }
        gates.map(Option::unwrap)
    })
    .await
    .expect("all four exact publication mutations reached the barrier")
}

async fn read_exact(client: &mut Client, name: String, expected: &[u8]) {
    let mut stream = client
        .read(ReadRequest {
            resource_name: name,
            read_offset: 0,
            read_limit: 0,
        })
        .await
        .expect("read committed object")
        .into_inner();
    let mut remaining = expected;
    while let Some(frame) = stream.message().await.expect("read completed cleanly") {
        let data: &[u8] = &frame.data;
        assert!(!data.is_empty(), "unexpected empty data frame");
        assert!(remaining.starts_with(data), "incorrect committed bytes");
        remaining = &remaining[data.len()..];
    }
    assert!(remaining.is_empty(), "short committed response");
}

async fn status(client: &mut Client, object: &Object) -> Result<QueryWriteStatusResponse, Status> {
    client
        .query_write_status(QueryWriteStatusRequest {
            resource_name: object.upload.clone(),
        })
        .await
        .map(Response::into_inner)
}

async fn expect_unpublished(client: &mut Client, objects: &[Object; SLOTS]) {
    timeout(CALL, async {
        for object in objects {
            assert_eq!(
                status(client, object)
                    .await
                    .expect_err("router must not report a committed upload")
                    .code(),
                Code::NotFound
            );
            assert_eq!(
                client
                    .read(ReadRequest {
                        resource_name: object.resource.clone(),
                        read_offset: 0,
                        read_limit: 0,
                    })
                    .await
                    .expect_err("router must not serve unpublished owner bytes")
                    .code(),
                Code::NotFound
            );
        }
    })
    .await
    .expect("unpublished status deadline");
}

async fn expect_refused(writer: Writer) {
    let error = timeout(CALL, writer)
        .await
        .expect("catalog wait must end inside the test deadline")
        .expect("writer task")
        .expect_err("unpublished object must not be acknowledged");
    assert!(
        matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded),
        "expected retryable publication failure: {error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocked_catalog_publications_leave_the_transfer_pool_available() {
    let root = TestRoot::new().unwrap();
    let paths = ["first", "second", "third"].map(|name| root.store(name).unwrap());
    let mut owners = paths
        .each_ref()
        .map(|dir| root.start(root.owner(dir, 0), START).unwrap());
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let (first, second, third) = tokio::join!(pin(&owners[0]), pin(&owners[1]), pin(&owners[2]));
    let objects = std::array::from_fn(Object::new);
    let (sender, mut pauses) = mpsc::channel(SLOTS);
    let mut metadata = start_metadata(&root, ports, [first, second, third], |bytes| {
        let mut fixture = catalog_fixture(bytes);
        fixture.uploads = Some(Publications::new(&objects, &fixture, sender));
        fixture
    })
    .await;
    let mut router = start_router(&root, &metadata.config);
    let mut routed = client(&router).await;

    let writers = start_writes(&routed, &objects);
    let gates = wait_for_pauses(&mut pauses).await;

    // The canonical empty blob still requires a ByteStream transfer slot.
    // Its implicit receipt avoids contending with the four held metadata RPCs.
    let empty = format!("blobs/{:x}/0", Sha256::digest([]));
    timeout(OVERLAP, read_exact(&mut routed, empty, &[]))
        .await
        .expect("all four catalog waits were holding the shared transfer pool");
    assert!(
        gates.iter().all(|gate| !gate.is_closed())
            && writers.iter().all(|writer| !writer.is_finished()),
        "the read must finish while all four mutations are still waiting"
    );

    let [cancelled, one, two, three] = writers;
    cancelled.abort();
    assert!(cancelled.await.unwrap_err().is_cancelled());
    timeout(CANCELLATION, async {
        loop {
            let error = status(&mut routed, &objects[0])
                .await
                .expect_err("cancelled write has no publication receipt");
            match error.code() {
                Code::NotFound => break,
                Code::ResourceExhausted => sleep(Duration::from_millis(10)).await,
                _ => panic!("unexpected post-cancellation status: {error}"),
            }
        }
    })
    .await
    .expect("cancellation must free a catalog slot");
    assert!(
        gates[1..].iter().all(|gate| !gate.is_closed())
            && [&one, &two, &three].iter().all(|task| !task.is_finished()),
        "the cancellation probe must finish before any other mutation times out"
    );
    tokio::join!(
        expect_refused(one),
        expect_refused(two),
        expect_refused(three)
    );
    drop(gates);
    expect_unpublished(&mut routed, &objects).await;

    // A second router has no local publication history. Physical copies
    // alone must never satisfy a read, completion or action dependency.
    let mut reader = start_router(&root, &metadata.config);
    let object = &objects[0];
    super::unpublished::verify(
        &reader,
        &owners,
        &object.upload,
        &object.resource,
        &object.body,
    )
    .await;
    stop(&mut reader);

    // Every owner persisted the four uploads before the fake saw a mutation.
    // Verify exact bytes directly while the router still reports no receipts.
    for owner in &owners {
        timeout(CALL, async {
            let mut direct = client(owner).await;
            for object in &objects {
                read_exact(&mut direct, object.resource.clone(), &object.body).await;
            }
        })
        .await
        .expect("direct owner readback deadline");
    }

    // Require all four slots again after one cancellation and three deadlines.
    // The fake never commits, so these controlled replays still reach mutation.
    let writers = start_writes(&routed, &objects);
    for gate in wait_for_pauses(&mut pauses).await {
        gate.send(())
            .expect("retry mutation reached its live barrier");
    }
    let [one, two, three, four] = writers;
    tokio::join!(
        expect_refused(one),
        expect_refused(two),
        expect_refused(three),
        expect_refused(four)
    );
    expect_unpublished(&mut routed, &objects).await;

    stop(&mut router);
    for owner in &mut owners {
        stop(owner);
    }
    metadata.tasks.shutdown().await;
}

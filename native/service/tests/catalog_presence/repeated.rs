//! Exact metadata accounting for steady-state quorum batch retries.

use super::*;
use forge_service::store::Store;
use std::sync::Mutex;
use wire::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, BatchReadBlobsResponse, BatchUpdateBlobsRequest,
    BatchUpdateBlobsResponse, Digest as ApiDigest, batch_update_blobs_request,
};

const WRITE: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs";
const READ: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";
const BODIES: [&[u8]; 2] = [
    b"original replicated contents",
    b"fresh content in a mixed batch",
];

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

fn object_key(data: &[u8]) -> Vec<u8> {
    let mut key = b"/forge/v1/b/".to_vec();
    key.extend(Sha256::digest(data));
    key.extend((data.len() as u64).to_be_bytes());
    key
}

#[derive(Debug, PartialEq, Eq)]
enum Event {
    Bootstrap,
    Lookup(Vec<usize>),
    Publish(usize),
    Offline(u64),
    MutationAttempt(u64),
    LostReply(u64),
}

enum Interruption {
    AfterPreflight,
    DropCommitReply { offline: u64 },
    ReplyDropped { offline: u64 },
}

struct State {
    revision: i64,
    rows: [Option<i64>; 2],
    events: Vec<Event>,
    interruption: Option<Interruption>,
}

impl State {
    fn record(&mut self, event: Event) -> Result<(), Status> {
        if self.events.len() >= 16 {
            return Err(Status::internal("fixture metadata event limit exceeded"));
        }
        self.events.push(event);
        Ok(())
    }
}

pub(super) struct Repeated {
    config: Vec<u8>,
    fingerprint: [u8; 32],
    keys: [Vec<u8>; 2],
    bootstrap: Transaction,
    ready: Transaction,
    state: Mutex<State>,
}

impl Repeated {
    fn new(fixture: &MetadataFixture) -> Self {
        Self {
            config: fixture.config.clone(),
            fingerprint: Sha256::digest(&fixture.config).into(),
            keys: BODIES.map(object_key),
            bootstrap: fixture.bootstrap.clone(),
            ready: fixture.ready.clone(),
            state: Mutex::new(State {
                revision: 1,
                rows: [None; 2],
                events: Vec::new(),
                interruption: None,
            }),
        }
    }

    fn take_events(&self) -> Vec<Event> {
        std::mem::take(&mut self.state.lock().unwrap().events)
    }

    fn committed(&self) -> (i64, [Option<i64>; 2]) {
        let state = self.state.lock().unwrap();
        (state.revision, state.rows)
    }

    fn interrupt_after_preflight(&self) {
        let mut state = self.state.lock().unwrap();
        assert!(state.interruption.is_none());
        assert_eq!(state.rows, [None; 2]);
        state.interruption = Some(Interruption::AfterPreflight);
    }

    pub(super) fn transact(
        &self,
        voter: u64,
        request: &Transaction,
    ) -> Result<TransactionReply, Status> {
        let mut state = self.state.lock().unwrap();
        let mutation = request.success.iter().any(|op| {
            Mutation::decode(op.as_slice()).is_ok_and(|operation| operation.put.is_some())
        });
        if state.interruption.is_some() && mutation {
            // Include rejected attempts, including a replay sent to another voter.
            state.record(Event::MutationAttempt(voter))?;
        }
        if matches!(
            state.interruption.as_ref(),
            Some(Interruption::DropCommitReply { offline } | Interruption::ReplyDropped { offline })
                if *offline == voter
        ) {
            state.record(Event::Offline(voter))?;
            return Err(Status::unavailable("fixture voter is offline"));
        }
        let rows = if *request == self.bootstrap {
            state.record(Event::Bootstrap)?;
            vec![
                range(Some(Row {
                    key: CONFIG.to_vec(),
                    created: 1,
                    revision: 1,
                    version: 1,
                    value: self.config.clone(),
                })),
                usage(&state),
            ]
        } else if request.comparisons == self.ready.comparisons {
            let rows = self.lookup(request, &mut state)?;
            if matches!(state.interruption, Some(Interruption::AfterPreflight)) {
                assert_eq!(state.events.last(), Some(&Event::Lookup(vec![0])));
                assert_eq!(state.revision, 1);
                // Return the clean preflight snapshot, then keep this voter
                // unavailable for the publication snapshot and later reads.
                state.interruption = Some(Interruption::DropCommitReply { offline: voter });
            }
            rows
        } else {
            let rows = self.publish(request, &mut state)?;
            if let Some(Interruption::DropCommitReply { offline }) = &state.interruption {
                let offline = *offline;
                // The shared ledger already includes the receipt and usage
                // update. Only the successful mutation response is lost.
                state.interruption = Some(Interruption::ReplyDropped { offline });
                state.record(Event::LostReply(voter))?;
                return Err(Status::unavailable(
                    "fixture lost committed mutation response",
                ));
            }
            rows
        };
        Ok(TransactionReply {
            header: Some(Header {
                revision: state.revision,
                ..header(voter)
            }),
            applied: true,
            responses: rows,
        })
    }

    fn lookup(&self, request: &Transaction, state: &mut State) -> Result<Vec<ReadReply>, Status> {
        let invalid = || Status::invalid_argument("unexpected object snapshot");
        let (last, ops) = request.success.split_last().ok_or_else(invalid)?;
        if *last != get(USAGE) || !request.failure.is_empty() || ops.len() > self.keys.len() {
            return Err(invalid());
        }
        let mut seen = Vec::new();
        let mut rows = Vec::new();
        for op in ops {
            let index = self
                .keys
                .iter()
                .position(|key| *op == get(key))
                .ok_or_else(invalid)?;
            if seen.contains(&index) {
                return Err(invalid());
            }
            seen.push(index);
            rows.push(range(state.rows[index].map(|revision| Row {
                key: self.keys[index].clone(),
                created: revision,
                revision,
                version: 1,
                value: seal(&self.keys[index], &self.fingerprint),
            })));
        }
        rows.push(usage(state));
        state.record(Event::Lookup(seen))?;
        Ok(rows)
    }

    fn publish(&self, request: &Transaction, state: &mut State) -> Result<Vec<ReadReply>, Status> {
        let current = state.rows.iter().flatten().count() as u64;
        for (index, key) in self.keys.iter().enumerate() {
            if state.rows[index].is_some() {
                continue;
            }
            let mut comparisons = self.bootstrap.comparisons.clone();
            comparisons.extend(self.ready.comparisons.clone());
            comparisons.push(
                Revision {
                    target: 2,
                    key: USAGE.to_vec(),
                    version: None,
                    modified: Some(state.revision),
                }
                .encode_to_vec(),
            );
            comparisons.push(
                Revision {
                    target: 0,
                    key: key.clone(),
                    version: Some(0),
                    modified: None,
                }
                .encode_to_vec(),
            );
            let expected = Transaction {
                comparisons,
                success: vec![
                    put(key, &self.fingerprint),
                    put(USAGE, &usage_body(current + 1)),
                ],
                failure: vec![],
            };
            if *request == expected {
                state.record(Event::Publish(index))?;
                state.revision += 1;
                state.rows[index] = Some(state.revision);
                return Ok(vec![
                    ReadReply {
                        range: None,
                        written: Some(Empty {}),
                    },
                    ReadReply {
                        range: None,
                        written: Some(Empty {}),
                    },
                ]);
            }
        }
        Err(Status::invalid_argument("unexpected receipt publication"))
    }
}

fn usage_body(blobs: u64) -> [u8; 24] {
    let mut payload = [0; 24];
    payload[..8].copy_from_slice(&blobs.to_be_bytes());
    payload
}

fn usage(state: &State) -> ReadReply {
    range(Some(Row {
        key: USAGE.to_vec(),
        created: 1,
        revision: state.revision,
        version: state.revision,
        value: seal(
            USAGE,
            &usage_body(state.rows.iter().flatten().count() as u64),
        ),
    }))
}

fn range(row: Option<Row>) -> ReadReply {
    ReadReply {
        range: Some(RangeReply {
            count: i64::from(row.is_some()),
            rows: row.into_iter().collect(),
        }),
        written: None,
    }
}

fn digest(data: &[u8]) -> ApiDigest {
    ApiDigest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

async fn batch_reply(
    router: &Service,
    items: &[usize],
) -> Result<BatchUpdateBlobsResponse, Status> {
    let requests = items
        .iter()
        .map(|&index| {
            let data = BODIES[index];
            batch_update_blobs_request::Request {
                digest: Some(digest(data)),
                data: data.to_vec(),
                ..Default::default()
            }
        })
        .collect();
    unary::<_, BatchUpdateBlobsResponse>(
        router.ready.address,
        WRITE,
        BatchUpdateBlobsRequest {
            requests,
            digest_function: 1,
            ..Default::default()
        },
    )
    .await
    .map(Response::into_inner)
}

async fn write_batch(router: &Service, items: &[usize]) {
    let reply = batch_reply(router, items)
        .await
        .expect("quorum batch write");
    assert_eq!(reply.responses.len(), items.len());
    for (row, &index) in reply.responses.iter().zip(items) {
        assert_eq!(row.digest.as_ref(), Some(&digest(BODIES[index])));
        assert_eq!(
            row.status.as_ref().map_or(0, |status| status.code),
            Code::Ok as i32
        );
    }
}

async fn owner_bytes(owner: &Service, index: usize, present: bool) {
    let data = BODIES[index];
    let item = digest(data);
    let [row]: [_; 1] = unary::<_, BatchReadBlobsResponse>(
        owner.ready.address,
        READ,
        BatchReadBlobsRequest {
            digests: vec![item.clone()],
            digest_function: 1,
            ..Default::default()
        },
    )
    .await
    .expect("direct owner read")
    .into_inner()
    .responses
    .try_into()
    .expect("one owner response");
    assert_eq!(row.digest, Some(item));
    assert_eq!(row.compressor, 0);
    let expected = if present { Code::Ok } else { Code::NotFound };
    assert_eq!(
        row.status.as_ref().map_or(0, |status| status.code),
        expected as i32,
    );
    assert_eq!(row.data.as_ref(), if present { data } else { &[] });
}

async fn repeat_stream(router: &Service, data: &[u8]) {
    use wire::google::bytestream::{WriteRequest, byte_stream_client::ByteStreamClient};

    let channel = Channel::from_shared(format!("http://{}", router.ready.address))
        .unwrap()
        .connect_lazy();
    let key = digest(data);
    let request = WriteRequest {
        resource_name: format!("uploads/repeat/blobs/{}/{}", key.hash, key.size_bytes),
        data: data.to_vec(),
        finish_write: true,
        ..Default::default()
    };
    let response = timeout(
        CALL,
        ByteStreamClient::new(channel).write(tokio_stream::once(request)),
    )
    .await
    .expect("duplicate upload deadline")
    .expect("duplicate upload")
    .into_inner();
    assert_eq!(response.committed_size, key.size_bytes);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_recreates_owner_copy_without_an_extra_catalog_lookup() {
    let root = TestRoot::new().unwrap();
    let paths = ["first", "second", "third"].map(|name| root.store(name).unwrap());
    let mut owners = paths
        .each_ref()
        .map(|dir| root.start(root.owner(dir, 0), START).unwrap());
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let (first, second, third) = tokio::join!(pin(&owners[0]), pin(&owners[1]), pin(&owners[2]));
    let mut metadata = start_metadata(&root, ports, [first, second, third], |config| {
        let mut fixture = catalog_fixture(config);
        fixture.repeated = Some(Repeated::new(&fixture));
        fixture
    })
    .await;
    let catalog = metadata.fixture.repeated.as_ref().unwrap();
    let mut router = start_router(&root, &metadata.config);
    assert_eq!(catalog.take_events(), [Event::Bootstrap]);

    write_batch(&router, &[0]).await;
    let fresh = catalog.take_events();
    assert_eq!(
        fresh,
        [
            Event::Lookup(vec![0]),
            Event::Lookup(vec![0]),
            Event::Publish(0)
        ]
    );
    assert_eq!(catalog.committed(), (2, [Some(2), None]));
    for owner in &owners {
        owner_bytes(owner, 0, true).await;
    }

    // Each protocol must independently restore the missing copy. Use a
    // fresh router after each owner restart to avoid stale TCP.
    for stream in [false, true] {
        stop(&mut router);
        stop(&mut owners[1]);
        {
            let mut store = Store::open_existing(&paths[1], 16 << 20, 1024, 4096).unwrap();
            let key = Sha256::digest(BODIES[0]).into();
            let (actions, _) = store
                .evict(key, |_| panic!("fixture has no actions"))
                .unwrap()
                .expect("evict previously visible local blob");
            assert_eq!(actions, 0);
        }
        let mut reopen = root.owner(&paths[1], ports[1]);
        reopen.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        owners[1] = root.start(reopen, START).unwrap();
        assert_eq!(pin(&owners[1]).await, second);
        owner_bytes(&owners[1], 0, false).await;

        router = start_router(&root, &metadata.config);
        assert_eq!(catalog.take_events(), [Event::Bootstrap]);
        if stream {
            repeat_stream(&router, BODIES[0]).await;
        } else {
            write_batch(&router, &[0]).await;
        }
        assert_eq!(
            catalog.take_events(),
            [Event::Lookup(vec![0])],
            "duplicate stream={stream}"
        );
        for owner in &owners {
            owner_bytes(owner, 0, true).await;
        }
        assert_eq!(catalog.committed(), (2, [Some(2), None]));
    }

    write_batch(&router, &[0, 1, 0]).await;
    let mixed = catalog.take_events();
    assert_eq!(
        mixed,
        [
            Event::Lookup(vec![0, 1]),
            Event::Lookup(vec![1]),
            Event::Publish(1)
        ]
    );
    assert_eq!(catalog.committed(), (3, [Some(2), Some(3)]));
    for owner in &owners {
        owner_bytes(owner, 0, true).await;
        owner_bytes(owner, 1, true).await;
    }

    stop(&mut router);
    for owner in &mut owners {
        stop(owner);
    }
    metadata.tasks.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn voter_outage_and_lost_publication_reply_preserve_one_blob_receipt() {
    let root = TestRoot::new().unwrap();
    let paths = ["first", "second", "third"].map(|name| root.store(name).unwrap());
    let mut owners = paths
        .each_ref()
        .map(|dir| root.start(root.owner(dir, 0), START).unwrap());
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let (first, second, third) = tokio::join!(pin(&owners[0]), pin(&owners[1]), pin(&owners[2]));
    let mut metadata = start_metadata(&root, ports, [first, second, third], |config| {
        let mut fixture = catalog_fixture(config);
        fixture.repeated = Some(Repeated::new(&fixture));
        fixture
    })
    .await;
    let catalog = metadata.fixture.repeated.as_ref().unwrap();
    let mut router = start_router(&root, &metadata.config);
    assert_eq!(catalog.take_events(), [Event::Bootstrap]);
    catalog.interrupt_after_preflight();

    let error = batch_reply(&router, &[0])
        .await
        .expect_err("the client must not receive success after an ambiguous commit");
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    assert_eq!(
        catalog.take_events(),
        [
            Event::Lookup(vec![0]),
            Event::Offline(VOTERS[0]),
            Event::Lookup(vec![0]),
            Event::MutationAttempt(VOTERS[1]),
            Event::Publish(0),
            Event::LostReply(VOTERS[1]),
        ],
        "the publication read can fail over, but the ambiguous mutation must never replay",
    );
    assert_eq!(catalog.committed(), (2, [Some(2), None]));
    for owner in &owners {
        owner_bytes(owner, 0, true).await;
    }

    stop(&mut router);
    let mut recovered = start_router(&root, &metadata.config);
    // A different process reads the receipt from a surviving voter and
    // validates the physical bytes. The first voter is still unavailable.
    owner_bytes(&recovered, 0, true).await;
    assert_eq!(
        catalog.take_events(),
        [
            Event::Offline(VOTERS[0]),
            Event::Bootstrap,
            Event::Lookup(vec![0])
        ],
    );
    write_batch(&recovered, &[0]).await;
    assert_eq!(catalog.take_events(), [Event::Lookup(vec![0])]);
    assert_eq!(catalog.committed(), (2, [Some(2), None]));

    // Independently query the voter that received neither the preflight
    // nor the mutation and verify both candidate receipt rows and usage.
    let keys = BODIES.map(object_key);
    let mut audit = metadata.fixture.ready.clone();
    audit.success = vec![get(&keys[0]), get(&keys[1]), get(USAGE)];
    let reply = unary::<_, TransactionReply>(metadata.voters[2], TXN, audit)
        .await
        .expect("surviving voter exposes committed metadata")
        .into_inner();
    assert!(reply.applied);
    assert_eq!(reply.header.unwrap().revision, 2);
    let [receipt, unexpected, usage]: [_; 3] = reply.responses.try_into().expect("audit rows");
    let receipt = receipt.range.unwrap();
    assert_eq!(receipt.count, 1);
    let fingerprint: [u8; 32] = Sha256::digest(&metadata.fixture.config).into();
    assert_eq!(
        receipt.rows,
        [Row {
            key: keys[0].clone(),
            created: 2,
            revision: 2,
            version: 1,
            value: seal(&keys[0], &fingerprint),
        }]
    );
    let unexpected = unexpected.range.unwrap();
    assert_eq!(unexpected.count, 0);
    assert!(unexpected.rows.is_empty());
    let usage = usage.range.unwrap();
    assert_eq!(usage.count, 1);
    let [row]: [_; 1] = usage.rows.try_into().expect("one usage row");
    assert_eq!(
        row,
        Row {
            key: USAGE.to_vec(),
            created: 1,
            revision: 2,
            version: 2,
            value: seal(USAGE, &usage_body(1)),
        }
    );
    assert_eq!(catalog.take_events(), [Event::Lookup(vec![0, 1])]);

    stop(&mut recovered);
    for owner in &mut owners {
        stop(owner);
    }
    metadata.tasks.shutdown().await;
}

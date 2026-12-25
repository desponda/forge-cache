//! Paused two-copy publication with a real storage owner offline.

use super::*;

const DEBT_COUNT: &[u8] = b"/forge/v1/debt";
const BLOB_PREFIX: &[u8] = b"/forge/v1/b/";
const DEBT_PREFIX: &[u8] = b"/forge/v1/d/";
const TWO_COPY_MAGIC: &[u8] = b"forge-catalog-config-2a\0";

fn snapshot(guard: &Transaction, keys: &[&[u8]]) -> Transaction {
    let mut request = guard.clone();
    request.success = keys
        .iter()
        .map(|key| get(key))
        .chain(request.success)
        .collect();
    request
}

fn revision(key: &[u8], modified: Option<i64>) -> Vec<u8> {
    Revision {
        target: if modified.is_some() { 2 } else { 0 },
        key: key.to_vec(),
        version: modified.is_none().then_some(0),
        modified,
    }
    .encode_to_vec()
}

struct Ledger {
    fixture: MetadataFixture,
    publications: Publications,
    snapshots: [Transaction; SLOTS],
}

impl Ledger {
    fn new(config: Vec<u8>, objects: &[Object; SLOTS], pauses: mpsc::Sender<Pause>) -> Self {
        let fixture = catalog_fixture(config);
        let fingerprint = Sha256::digest(&fixture.config);
        let tickets = objects.each_ref().map(|object| {
            let mut ticket = DEBT_PREFIX.to_vec();
            ticket.extend_from_slice(object.key.strip_prefix(BLOB_PREFIX).unwrap());
            ticket
        });
        let snapshots = std::array::from_fn(|i| {
            snapshot(&fixture.ready, &[DEBT_COUNT, &objects[i].key, &tickets[i]])
        });
        let reads = objects
            .each_ref()
            .map(|object| snapshot(&fixture.ready, &[&object.key]));
        let writes = std::array::from_fn(|i| {
            let key = &objects[i].key;
            let ticket = &tickets[i];
            let mut comparisons = fixture.bootstrap.comparisons.clone();
            comparisons.extend(fixture.ready.comparisons.clone());
            comparisons.extend([
                revision(USAGE, Some(1)),
                revision(key, None),
                revision(ticket, None),
                revision(DEBT_COUNT, Some(1)),
            ]);
            let mut usage = [0; 24];
            usage[7] = 1;
            Transaction {
                comparisons,
                success: vec![
                    put(key, &fingerprint),
                    put(ticket, &fingerprint),
                    put(DEBT_COUNT, &1u64.to_be_bytes()),
                    put(USAGE, &usage),
                ],
                failure: vec![],
            }
        });
        Self {
            fixture,
            publications: Publications {
                reads,
                writes,
                pauses,
            },
            snapshots,
        }
    }
}

#[derive(Clone)]
struct VoterCatalog(u64, Arc<Ledger>);

#[tonic::async_trait]
impl Endpoint for VoterCatalog {
    type Input = Transaction;
    type Output = TransactionReply;
    const SERVICE: &'static str = <Catalog as Endpoint>::SERVICE;
    const PATH: &'static str = TXN;

    async fn reply(&self, request: Transaction) -> Result<TransactionReply, Status> {
        let ledger = &self.1;
        if let Some(error) = ledger.publications.hold(&request).await {
            return Err(error);
        }
        let fixture = &ledger.fixture;
        let debt = || range(Some(row(DEBT_COUNT, seal(DEBT_COUNT, &0u64.to_be_bytes()))));
        let mut responses = if request == snapshot(&fixture.bootstrap, &[DEBT_COUNT]) {
            vec![debt(), range(Some(row(CONFIG, fixture.config.clone())))]
        } else if request == snapshot(&fixture.ready, &[DEBT_COUNT]) {
            // The background worker observes an empty queue for the whole test.
            vec![debt()]
        } else if ledger.snapshots.contains(&request) {
            vec![debt(), range(None), range(None)]
        } else if ledger.publications.is_unpublished_read(&request) {
            vec![range(None)]
        } else {
            return Err(Status::invalid_argument(
                "unexpected two-copy catalog transaction",
            ));
        };
        responses.push(range(Some(row(USAGE, fixture.usage.clone()))));
        Ok(TransactionReply {
            header: Some(header(self.0)),
            applied: true,
            responses,
        })
    }
}

fn row(key: &[u8], value: Vec<u8>) -> Row {
    Row {
        key: key.to_vec(),
        created: 1,
        revision: 1,
        version: 1,
        value,
    }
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

async fn start_voters(
    root: &TestRoot,
    ports: [u16; 3],
    pins: [[u8; 32]; 3],
    objects: &[Object; SLOTS],
    pauses: mpsc::Sender<Pause>,
) -> (PathBuf, JoinSet<()>) {
    let mut listeners = Vec::new();
    for _ in VOTERS {
        listeners.push(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
    }
    let voter_ports = std::array::from_fn(|i| listeners[i].local_addr().unwrap().port());
    let mut bytes = configuration(voter_ports, ports, pins);
    bytes.truncate(bytes.len() - 32);
    bytes[..TWO_COPY_MAGIC.len()].copy_from_slice(TWO_COPY_MAGIC);
    let checksum = Sha256::digest(&bytes);
    bytes.extend(checksum);
    let path = root.path().join("catalog.conf");
    fs::write(&path, &bytes).unwrap();

    let ledger = Arc::new(Ledger::new(bytes, objects, pauses));
    let mut tasks = JoinSet::new();
    for (voter, listener) in VOTERS.into_iter().zip(listeners) {
        let catalog = VoterCatalog(voter, ledger.clone());
        tasks.spawn(async move {
            Server::builder()
                .add_service(Unary(Membership(voter)))
                .add_service(Unary(catalog))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
    }
    (path, tasks)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocked_degraded_stream_publications_leave_the_transfer_pool_available() {
    let root = TestRoot::new().unwrap();
    let mut owners = ["first", "second", "third"].map(|name| {
        let dir = root.store(name).unwrap();
        root.start(root.owner(&dir, 0), START).unwrap()
    });
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let (first, second, third) = tokio::join!(pin(&owners[0]), pin(&owners[1]), pin(&owners[2]));
    let objects = std::array::from_fn(Object::new);
    let (send, mut pauses) = mpsc::channel(SLOTS);
    let (config, mut voters) =
        start_voters(&root, ports, [first, second, third], &objects, send).await;
    let mut router = start_router_with_policy(&root, &config, 2);
    let mut routed = client(&router).await;
    stop(&mut owners[2]);

    let writers = start_writes(&routed, &objects);
    let gates = wait_for_pauses(&mut pauses).await;

    // This response requires a shared transfer permit and skips the busy metadata pool.
    let empty = format!("blobs/{:x}/0", Sha256::digest([]));
    timeout(OVERLAP, read_exact(&mut routed, empty, &[]))
        .await
        .expect("degraded ByteStream writes held all transfer permits during catalog publication");
    assert!(
        gates.iter().all(|gate| !gate.is_closed())
            && writers.iter().all(|writer| !writer.is_finished()),
        "the read must complete while all four repair-and-receipt mutations are still paused"
    );

    for gate in gates {
        gate.send(()).expect("refuse a still-pending mutation");
    }
    let [one, two, three, four] = writers;
    tokio::join!(
        expect_refused(one),
        expect_refused(two),
        expect_refused(three),
        expect_refused(four)
    );
    expect_unpublished(&mut routed, &objects).await;

    for owner in &owners[..2] {
        timeout(CALL, async {
            let mut direct = client(owner).await;
            for object in &objects {
                read_exact(&mut direct, object.resource.clone(), &object.body).await;
            }
        })
        .await
        .expect("surviving owner readback deadline");
    }

    stop(&mut router);
    for owner in &mut owners[..2] {
        stop(owner);
    }
    voters.shutdown().await;
}

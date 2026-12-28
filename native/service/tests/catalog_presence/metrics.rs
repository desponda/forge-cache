//! The two live routers must expose only their locally observed active groups.
use super::*;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{Read, pipe},
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

const WORKER: &[u8] = b"/forge/v1/worker";
const MAX_SCRAPE: u64 = 16 << 10;
const FAMILIES: [&str; 4] = [
    "forge_mirror_degraded_write_items_total",
    "forge_mirror_repair_completions_total",
    "forge_mirror_repair_failures_total",
    "forge_mirror_repair_transfer_deferrals_total",
];

#[derive(Clone, PartialEq, Message)]
struct CompareResult {
    #[prost(int32, tag = "1")]
    result: i32,
}

#[derive(Clone, PartialEq, Message)]
struct Range {
    #[prost(bytes, tag = "1")]
    key: Vec<u8>,
    #[prost(bytes, tag = "2")]
    end: Vec<u8>,
    #[prost(int64, tag = "3")]
    limit: i64,
    #[prost(int32, tag = "5")]
    order: i32,
}

#[derive(Clone, PartialEq, Message)]
struct Put {
    #[prost(bytes, tag = "1")]
    key: Vec<u8>,
    #[prost(bytes, tag = "2")]
    value: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct Op {
    #[prost(message, optional, tag = "1")]
    get: Option<Range>,
    #[prost(message, optional, tag = "2")]
    put: Option<Put>,
}

struct State {
    revision: i64,
    rows: BTreeMap<Vec<u8>, Row>,
}

impl State {
    fn bootstrap(config: Vec<u8>) -> Self {
        Self {
            revision: 1,
            rows: [(CONFIG, config), (USAGE, seal(USAGE, &[0; 24]))]
                .into_iter()
                .map(|(key, value)| {
                    let key = key.to_vec();
                    (
                        key.clone(),
                        Row {
                            key,
                            created: 1,
                            revision: 1,
                            version: 1,
                            value,
                        },
                    )
                })
                .collect(),
        }
    }

    fn matches(&self, bytes: &[u8]) -> Result<bool, Status> {
        let result = CompareResult::decode(bytes).map_err(bad)?.result;
        let compare = Revision::decode(bytes).map_err(bad)?;
        let row = self.rows.get(&compare.key);
        match (compare.target, result) {
            (0, 0) if compare.version == Some(0) => Ok(row.is_none()),
            (0, 1) if compare.version == Some(0) => Ok(row.is_some()),
            (2, 0) => Ok(row.is_some_and(|r| Some(r.revision) == compare.modified)),
            (3, 0) => {
                let compare = ConfigComparison::decode(bytes).map_err(bad)?;
                Ok(row.is_some_and(|r| r.value == compare.value))
            }
            _ => Err(bad("unsupported comparison target")),
        }
    }

    fn transact(&mut self, voter: u64, request: Transaction) -> Result<TransactionReply, Status> {
        if !request.failure.is_empty() || request.comparisons.len() > 3 || request.success.len() > 3
        {
            return Err(bad("unexpected catalog fixture transaction shape"));
        }
        let mut applied = true;
        for compare in &request.comparisons {
            applied &= self.matches(compare)?;
        }
        let mut responses = Vec::new();
        if applied {
            for raw in request.success {
                let op = Op::decode(raw.as_slice()).map_err(bad)?;
                responses.push(match (op.get, op.put) {
                    (Some(get), None) => {
                        let rows: Vec<_> = match (get.end.as_slice(), get.limit, get.order) {
                            ([], 0, 0) => self.rows.get(&get.key).cloned().into_iter().collect(),
                            (b"/forge/v1/b0", 64, 1) if get.key == b"/forge/v1/b/" => {
                                // No fixture objects are committed. Grow must still check
                                // the real receipt page and publish under its worker fence.
                                Vec::new()
                            }
                            _ => return Err(bad("unexpected catalog range")),
                        };
                        ReadReply {
                            range: Some(RangeReply {
                                count: rows.len() as i64,
                                rows,
                            }),
                            written: None,
                        }
                    }
                    (None, Some(put))
                        if matches!(put.key.as_slice(), CONFIG | WORKER)
                            && put.value.len() <= 2048 =>
                    {
                        self.revision += 1;
                        let revision = self.revision;
                        let row = self.rows.entry(put.key.clone()).or_insert_with(|| Row {
                            key: put.key,
                            created: revision,
                            ..Default::default()
                        });
                        row.revision = revision;
                        row.version += 1;
                        row.value = put.value;
                        ReadReply {
                            range: None,
                            written: Some(Empty {}),
                        }
                    }
                    _ => return Err(bad("unexpected catalog operation")),
                });
            }
        }
        Ok(TransactionReply {
            header: Some(Header {
                revision: self.revision,
                ..header(voter)
            }),
            applied,
            responses,
        })
    }
}

fn bad(error: impl std::fmt::Display) -> Status {
    Status::invalid_argument(error.to_string())
}

struct Observation {
    state: Mutex<State>,
    calls: AtomicUsize,
    offline: AtomicBool,
}

#[derive(Clone)]
struct Transactions(u64, Arc<Observation>);

#[tonic::async_trait]
impl Endpoint for Transactions {
    type Input = Transaction;
    type Output = TransactionReply;
    const SERVICE: &'static str = "etcdserverpb.KV";
    const PATH: &'static str = TXN;

    async fn reply(&self, request: Transaction) -> Result<TransactionReply, Status> {
        self.1.record_call()?;
        self.1.state.lock().unwrap().transact(self.0, request)
    }
}

#[derive(Clone)]
struct Members(u64, Arc<Observation>);

#[tonic::async_trait]
impl Endpoint for Members {
    type Input = ListRequest;
    type Output = ListReply;
    const SERVICE: &'static str = "etcdserverpb.Cluster";
    const PATH: &'static str = MEMBERS;

    async fn reply(&self, request: ListRequest) -> Result<ListReply, Status> {
        self.1.record_call()?;
        Membership(self.0).reply(request).await
    }
}

impl Observation {
    fn record_call(&self) -> Result<(), Status> {
        self.calls.fetch_add(1, Relaxed);
        if self.offline.load(Relaxed) {
            return Err(Status::unavailable("fixture catalog offline"));
        }
        Ok(())
    }
}

async fn metadata(
    root: &TestRoot,
    ports: [u16; 3],
    pins: [[u8; 32]; 3],
) -> (PathBuf, Arc<Observation>, JoinSet<()>) {
    let mut listeners = Vec::new();
    for _ in VOTERS {
        listeners.push(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
    }
    let voter_ports = std::array::from_fn(|i| listeners[i].local_addr().unwrap().port());
    let config = configuration(voter_ports, ports, pins);
    let path = root.path().join("metrics-catalog.conf");
    fs::write(&path, &config).unwrap();
    let observation = Arc::new(Observation {
        state: Mutex::new(State::bootstrap(config)),
        calls: AtomicUsize::new(0),
        offline: AtomicBool::new(false),
    });
    let mut tasks = JoinSet::new();
    for (id, listener) in VOTERS.into_iter().zip(listeners) {
        let members = Members(id, observation.clone());
        let transactions = Transactions(id, observation.clone());
        tasks.spawn(async move {
            Server::builder()
                .add_service(Unary(members))
                .add_service(Unary(transactions))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
    }
    (path, observation, tasks)
}

fn router_command(config: &Path, metrics_port: u16) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_INVENTORY_PORT", metrics_port.to_string())
        .arg("quorum-router")
        .arg(config)
        .arg("0");
    command
}

fn router(root: &TestRoot, config: &Path) -> Service {
    let service = root
        .start(router_command(config, 0), START)
        .expect("metrics-enabled router");
    assert!(
        service.ready.inventory.is_some(),
        "metrics endpoint missing"
    );
    service
}

fn refuse_metrics_port(root: &TestRoot, config: &Path, port: u16, diagnostic: &str) {
    let error = match root.start(router_command(config, port), START) {
        Ok(service) => panic!(
            "metrics on reserved port {port} announced {:?}",
            service.ready
        ),
        Err(error) => error,
    };
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error
        .exit
        .as_ref()
        .expect("router must exit before readiness");
    assert_eq!(exit.status.code(), Some(1), "{error}");
    assert!(exit.stdout.is_empty(), "{error}");
    assert!(exit.stderr.contains(diagnostic), "port {port}: {error}");
}

#[test]
fn quorum_metrics_reject_offline_bootstrap_owner_and_voter_ports() {
    let root = TestRoot::new().unwrap();
    let listeners: [_; 6] = restart_ports::reserve().unwrap();
    let [v1, v2, v3, a, b, c] = listeners
        .each_ref()
        .map(|socket| socket.local_addr().unwrap().port());
    let mut listeners = listeners.map(Some);
    let config = root.path().join("reserved-metrics.conf");
    fs::write(
        &config,
        configuration([v1, v2, v3], [a, b, c], [[1; 32], [2; 32], [3; 32]]),
    )
    .unwrap();

    for (slot, port, diagnostic) in [
        (
            5,
            c,
            "replica ports must be distinct, nonzero and external to the router",
        ),
        (
            2,
            v3,
            "catalog ports must be distinct, nonzero and separate from owners and listener",
        ),
    ] {
        // Release the chosen endpoint so the refusal has to come from the
        // bootstrap policy rather than the operating system's bind check.
        assert_eq!(
            restart_ports::release(listeners[slot].take().unwrap()),
            port
        );
        refuse_metrics_port(&root, &config, port, diagnostic);
    }
}

fn refuse_appended_metrics_port(root: &TestRoot, config: &Path, catalog: &Observation, port: u16) {
    let before = catalog.calls.load(Relaxed);
    refuse_metrics_port(
        root,
        config,
        port,
        "catalog placement does not match the pinned history",
    );
    // Startup must ask the catalog for the route: the bootstrap has no
    // record of appended members. Membership and a KV read are both needed.
    assert!(catalog.calls.load(Relaxed) >= before + 2);
}

fn operator(root: &TestRoot, config: &Path, verb: &str, arguments: &[&str]) -> String {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(verb)
        .arg(config)
        .args(arguments);
    let (stdout, writer) = pipe().unwrap();
    let exit = root
        .start_report(command, writer)
        .unwrap()
        .wait(START)
        .expect("operator deadline");
    assert!(exit.status.success(), "{verb}: {exit:?}");
    let mut report = String::new();
    stdout.take(1024).read_to_string(&mut report).unwrap();
    assert!(report.len() < 1024, "operator report exceeded cap");
    report
}

async fn scrape(service: &Service, catalog: &Observation, groups: usize) {
    let calls = catalog.calls.load(Relaxed);
    let address = service.ready.inventory.unwrap();
    let response = timeout(CALL, async {
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream
            .write_all(
                format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = String::new();
        stream
            .take(MAX_SCRAPE)
            .read_to_string(&mut response)
            .await
            .unwrap();
        response
    })
    .await
    .expect("metrics deadline");
    assert!(response.len() < MAX_SCRAPE as usize);
    assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
    let (_, body) = response.split_once("\r\n\r\n").expect("HTTP headers");
    for family in FAMILIES {
        let mut observed = BTreeSet::new();
        for line in body.lines().filter_map(|line| line.strip_prefix(family)) {
            let (group, samples) = line
                .strip_prefix("{group=\"")
                .and_then(|line| line.split_once("\"} "))
                .unwrap_or_else(|| panic!("malformed {family} sample: {line}"));
            assert_eq!(samples.parse::<u64>().unwrap(), 0, "{family} {group}");
            assert!(
                observed.insert(group.parse::<usize>().unwrap()),
                "{family}: duplicate group {group}"
            );
        }
        assert_eq!(
            observed.into_iter().collect::<Vec<_>>(),
            (0..groups).collect::<Vec<_>>(),
            "{family}"
        );
    }
    assert_eq!(
        catalog.calls.load(Relaxed),
        calls,
        "metrics performed catalog RPCs"
    );
}

async fn observe_route(service: &Service) {
    assert_eq!(
        probe(service).await.expect("live route snapshot").digests,
        [probe_digest()]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_metrics_show_only_the_committed_group_prefix_without_catalog_rpc() {
    let root = TestRoot::new().unwrap();
    let paths: [_; 6] = std::array::from_fn(|i| root.store(&format!("metrics-owner-{i}")).unwrap());
    let mut owners: [Service; 6] = start_restartable_owners(&root, |slot, port| {
        let mut command = root.owner(&paths[slot], port);
        command.env("TOKIO_WORKER_THREADS", "2");
        command
    });
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let (a, b, c) = tokio::join!(pin(&owners[0]), pin(&owners[1]), pin(&owners[2]));
    let (config, catalog, _tasks) =
        metadata(&root, [ports[0], ports[1], ports[2]], [a, b, c]).await;
    let mut left = router(&root, &config);
    let mut right = router(&root, &config);
    assert_ne!(left.ready.inventory, right.ready.inventory);
    let [d, e, f] = ports[3..].try_into().unwrap();
    let triple = format!("{d},{e},{f}");
    let arguments = ["1", "1", &triple];

    for service in [&left, &right] {
        scrape(service, &catalog, 1).await;
    }
    let prepare = operator(&root, &config, "quorum-prepare", &arguments);
    assert_eq!(
        prepare.trim(),
        "state=copying generation=1 weight=1 revision=2"
    );
    for service in [&left, &right] {
        observe_route(service).await;
        scrape(service, &catalog, 1).await;
    }
    stop(&mut owners[3]);
    refuse_appended_metrics_port(&root, &config, &catalog, d);
    let mut reopened = root.owner(&root.path().join("metrics-owner-3"), d);
    reopened
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1");
    owners[3] = root.start(reopened, START).expect("reopen prepared owner");

    let abort = operator(
        &root,
        &config,
        "quorum-abort",
        &[arguments[0], arguments[1], arguments[2], "2"],
    );
    assert_eq!(
        abort.trim(),
        "state=active generation=1 revision=3 aborted=2"
    );
    for service in [&left, &right] {
        observe_route(service).await;
        scrape(service, &catalog, 1).await;
    }

    let grow = operator(&root, &config, "quorum-grow", &arguments);
    assert_eq!(
        grow.trim(),
        "state=active generation=2 covered=0 scanned=0 moving=0 logical_bytes=0"
    );
    // Each listener follows the last epoch learned by its own router.
    scrape(&left, &catalog, 1).await;
    scrape(&right, &catalog, 1).await;
    observe_route(&left).await;
    scrape(&left, &catalog, 2).await;
    scrape(&right, &catalog, 1).await;
    observe_route(&right).await;
    scrape(&right, &catalog, 2).await;

    catalog.offline.store(true, Relaxed);
    let before = catalog.calls.load(Relaxed);
    refused(
        "ordinary RPC must still require catalog",
        probe(&left).await,
    );
    assert!(catalog.calls.load(Relaxed) > before);

    catalog.offline.store(false, Relaxed);
    stop(&mut owners[5]);
    refuse_appended_metrics_port(&root, &config, &catalog, f);
    for owner in &mut owners[..5] {
        stop(owner);
    }
    catalog.offline.store(true, Relaxed);
    for service in [&left, &right] {
        scrape(service, &catalog, 2).await;
        scrape(service, &catalog, 2).await;
    }
    stop(&mut left);
    stop(&mut right);
}

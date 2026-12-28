//! Shared setup for testing catalog writes during loss of a pending owner.

#[path = "rollback_fixture/active.rs"]
mod active;
#[path = "rollback_fixture/concurrent.rs"]
mod concurrent;
#[path = "rollback_fixture/directory.rs"]
mod directory;
#[path = "rollback_fixture/disconnect.rs"]
mod disconnect;
#[path = "rollback_fixture/health.rs"]
mod health;
#[path = "rollback_fixture/health_epoch.rs"]
mod health_epoch;
#[path = "rollback_fixture/identity.rs"]
mod identity;
#[path = "rollback_fixture/mixed.rs"]
mod mixed;
#[path = "rollback_fixture/upload.rs"]
mod upload;

use super::*;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    io::{self, Read},
    sync::Mutex,
};
use wire::build::bazel::remote::execution::v2 as api;

const DEBT: &[u8] = b"/forge/v1/debt";
const WORKER: &[u8] = b"/forge/v1/worker";
const READ: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";
const WRITE: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs";
const GET_ACTION: &str = "/build.bazel.remote.execution.v2.ActionCache/GetActionResult";
const UPDATE_ACTION: &str = "/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult";

// Both digests move in the first equal-weight append. Their ranks from
// catalog::operations::tests::status exceed the last retained bucket's rank.
const SEED: &[u8] = b"before-prepare-1";
const MOVING: &[u8] = b"after-prepare-0";
const MAX_ROWS: usize = 32;

#[derive(Clone, Message)]
struct Compare {
    #[prost(int32, tag = "1")]
    result: i32,
    #[prost(int32, tag = "2")]
    target: i32,
    #[prost(bytes, tag = "3")]
    key: Vec<u8>,
    #[prost(int64, optional, tag = "4")]
    version: Option<i64>,
    #[prost(int64, optional, tag = "6")]
    modified: Option<i64>,
    #[prost(bytes, optional, tag = "7")]
    value: Option<Vec<u8>>,
}

#[derive(Clone, Message)]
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

#[derive(Clone, Message)]
struct Put {
    #[prost(bytes, tag = "1")]
    key: Vec<u8>,
    #[prost(bytes, tag = "2")]
    value: Vec<u8>,
}

#[derive(Clone, Message)]
struct Op {
    #[prost(message, optional, tag = "1")]
    get: Option<Range>,
    #[prost(message, optional, tag = "2")]
    put: Option<Put>,
}

fn unsupported() -> Status {
    Status::invalid_argument("unsupported rollback fixture transaction")
}

fn known_key(key: &[u8]) -> bool {
    [CONFIG, USAGE, DEBT, WORKER].contains(&key)
        || [b"/forge/v1/a/", b"/forge/v1/b/", b"/forge/v1/d/"]
            .iter()
            .any(|prefix| key.starts_with(*prefix) && key.len() == prefix.len() + 40)
}

// All three test voters share one linearization point. Only the small exact
// snapshots and conditional puts used by the scenario are supported.
struct Ledger {
    revision: i64,
    rows: BTreeMap<Vec<u8>, Row>,
}

impl Ledger {
    fn bootstrap(config: Vec<u8>, two_copy: bool) -> Self {
        Self {
            revision: 1,
            rows: [(CONFIG, config), (USAGE, seal(USAGE, &[0; 24]))]
                .into_iter()
                .chain(two_copy.then(|| (DEBT, seal(DEBT, &[0; 8]))))
                .map(|(key, value)| {
                    (
                        key.to_vec(),
                        Row {
                            key: key.to_vec(),
                            value,
                            created: 1,
                            revision: 1,
                            version: 1,
                        },
                    )
                })
                .collect(),
        }
    }

    fn read(&self, key: &[u8]) -> ReadReply {
        let rows: Vec<_> = self.rows.get(key).cloned().into_iter().collect();
        ReadReply {
            range: Some(RangeReply {
                count: rows.len() as i64,
                rows,
            }),
            written: None,
        }
    }

    fn transact(&mut self, voter: u64, request: Transaction) -> Result<TransactionReply, Status> {
        if request.success.is_empty() || request.failure.len() > 64 + 2 {
            return Err(unsupported());
        }
        let mut applied = true;
        for encoded in request.comparisons {
            let compare = Compare::decode(encoded.as_slice()).map_err(|_| unsupported())?;
            if !known_key(&compare.key) {
                return Err(unsupported());
            }
            let row = self.rows.get(&compare.key);
            applied &= match (
                compare.target,
                compare.result,
                compare.version,
                compare.modified,
                compare.value,
            ) {
                (0, 0, Some(0), None, None) => row.is_none(),
                (0, 1, Some(0), None, None) => row.is_some(),
                (2, 0, None, Some(revision), None) if revision > 0 => {
                    row.is_some_and(|row| row.revision == revision)
                }
                (3, 0, None, None, Some(value)) => row.is_some_and(|row| row.value == value),
                _ => return Err(unsupported()),
            };
        }

        let mut puts = BTreeMap::new();
        let mut responses = Vec::new();
        for encoded in request.success {
            let op = Op::decode(encoded.as_slice()).map_err(|_| unsupported())?;
            match (op.get, op.put) {
                (Some(get), None)
                    if known_key(&get.key)
                        && get.end.is_empty()
                        && get.limit == 0
                        && get.order == 0 =>
                {
                    responses.push(self.read(&get.key));
                }
                (None, Some(put)) if known_key(&put.key) && !put.value.is_empty() => {
                    if puts.insert(put.key, put.value).is_some() {
                        return Err(unsupported());
                    }
                }
                _ => return Err(unsupported()),
            }
        }
        if !puts.is_empty()
            && (!responses.is_empty()
                || self.rows.len()
                    + puts
                        .keys()
                        .filter(|key| !self.rows.contains_key(*key))
                        .count()
                    > MAX_ROWS)
        {
            return Err(unsupported());
        }
        // A contended receipt put may request its next snapshot on compare
        // failure. Validate both branches, even when this voter wins the race.
        if !request.failure.is_empty()
            && (puts.is_empty()
                || request.failure.len() < 3
                || !request.failure.ends_with(&[get(CONFIG), get(USAGE)]))
        {
            return Err(unsupported());
        }
        if !applied {
            responses.clear();
        }
        for encoded in request.failure {
            let key = Operation::decode(encoded.as_slice())
                .map_err(|_| unsupported())?
                .get
                .ok_or_else(unsupported)?
                .key;
            if !known_key(&key) || encoded != get(&key) {
                return Err(unsupported());
            }
            if !applied {
                responses.push(self.read(&key));
            }
        }
        // Failed comparisons read the current locked revision without
        // applying staged puts or advancing the ledger.
        if applied && !puts.is_empty() {
            self.revision += 1;
            for (key, value) in puts {
                let row = self.rows.entry(key.clone()).or_insert_with(|| Row {
                    key,
                    created: self.revision,
                    ..Default::default()
                });
                row.revision = self.revision;
                row.version += 1;
                row.value = value;
                responses.push(ReadReply {
                    range: None,
                    written: Some(Empty {}),
                });
            }
        }

        let mut header = header(voter);
        header.revision = self.revision;
        Ok(TransactionReply {
            header: Some(header),
            applied,
            responses,
        })
    }
}

#[test]
fn failed_receipt_compare_reads_the_winners_revision_without_applying_puts() {
    let mut ledger = Ledger::bootstrap(vec![9], true);
    let mut key = b"/forge/v1/b/".to_vec();
    key.extend(Sha256::digest(MOVING));
    key.extend((MOVING.len() as u64).to_be_bytes());
    let request = |value| Transaction {
        comparisons: vec![
            Revision {
                target: 2,
                key: USAGE.to_vec(),
                version: None,
                modified: Some(1),
            }
            .encode_to_vec(),
        ],
        success: vec![
            Op {
                get: None,
                put: Some(Put {
                    key: USAGE.to_vec(),
                    value: vec![value],
                }),
            }
            .encode_to_vec(),
        ],
        failure: vec![get(&key), get(CONFIG), get(USAGE)],
    };
    let winner = ledger.transact(1, request(7)).unwrap();
    assert!(winner.applied);
    assert_eq!(winner.responses.len(), 1);
    assert!(winner.responses[0].written.is_some());
    let loser = ledger.transact(2, request(8)).unwrap();
    assert!(!loser.applied);
    assert_eq!(loser.header.unwrap().revision, 2);
    assert_eq!(loser.responses.len(), 3);
    let mut replies = loser.responses.into_iter().map(|r| r.range.unwrap());
    assert_eq!(replies.next().unwrap().count, 0);
    assert_eq!(replies.next().unwrap().rows, [ledger.rows[CONFIG].clone()]);
    assert_eq!(replies.next().unwrap().rows, [ledger.rows[USAGE].clone()]);
    assert_eq!(ledger.rows[USAGE].revision, 2);
    assert_eq!(ledger.rows[USAGE].value, [7]);
}

#[derive(Clone)]
struct VoterKv(u64, Arc<Mutex<Ledger>>);

#[tonic::async_trait]
impl Endpoint for VoterKv {
    type Input = Transaction;
    type Output = TransactionReply;
    const SERVICE: &'static str = "etcdserverpb.KV";
    const PATH: &'static str = TXN;

    async fn reply(&self, request: Transaction) -> Result<TransactionReply, Status> {
        self.1.lock().unwrap().transact(self.0, request)
    }
}

pub(super) struct Fixture {
    pub(super) routers: [Service; 2],
    owners: [Option<Service>; 6],
    tasks: JoinSet<()>,
    root: TestRoot,
    config: PathBuf,
    acks: u8,
    pub(super) groups: [[u16; 3]; 2],
}

impl Fixture {
    pub(super) async fn start() -> Self {
        Self::start_with_policy(2).await
    }

    async fn start_with_policy(acks: u8) -> Self {
        assert!(matches!(acks, 2 | 3));
        let root = TestRoot::new().unwrap();
        let paths: [_; 6] =
            std::array::from_fn(|index| root.store(&format!("rollback-owner-{index}")).unwrap());
        let owners =
            start_restartable_owners(&root, |slot, port| root.owner(&paths[slot], port)).map(Some);
        let groups = std::array::from_fn(|group| {
            std::array::from_fn(|slot| {
                owners[group * 3 + slot]
                    .as_ref()
                    .unwrap()
                    .ready
                    .address
                    .port()
            })
        });
        let mut pins = [[0; 32]; 3];
        for (pin_bytes, owner) in pins.iter_mut().zip(&owners[..3]) {
            *pin_bytes = pin(owner.as_ref().unwrap()).await;
        }

        let mut listeners = Vec::new();
        for _ in VOTERS {
            listeners.push(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
        }
        let voter_ports =
            std::array::from_fn(|index| listeners[index].local_addr().unwrap().port());
        let mut bytes = configuration(voter_ports, groups[0], pins);
        if acks == 2 {
            let magic = b"forge-catalog-config-2a\0";
            bytes[..magic.len()].copy_from_slice(magic);
            let body = bytes.len() - 32;
            let checksum = Sha256::digest(&bytes[..body]);
            bytes[body..].copy_from_slice(&checksum);
        }
        let config = root.path().join("rollback.conf");
        fs::write(&config, &bytes).unwrap();
        let ledger = Arc::new(Mutex::new(Ledger::bootstrap(bytes, acks == 2)));
        let mut tasks = JoinSet::new();
        for (voter, listener) in VOTERS.into_iter().zip(listeners) {
            let kv = VoterKv(voter, ledger.clone());
            tasks.spawn(async move {
                Server::builder()
                    .add_service(Unary(Membership(voter)))
                    .add_service(Unary(kv))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
        }
        let routers = std::array::from_fn(|_| start_router_with_policy(&root, &config, acks));
        let fixture = Self {
            routers,
            owners,
            tasks,
            root,
            config,
            acks,
            groups,
        };
        fixture.seed().await;
        fixture
    }

    /// Enroll real pending owners through listeners the fixture keeps for
    /// scripted replies after prepare. Stopping an owner and rebinding its
    /// ephemeral port would let a concurrent test acquire that port first.
    async fn prepare_gated<const N: usize>(
        &mut self,
        slots: [usize; N],
    ) -> (Value, [TcpListener; N]) {
        let mut relays = JoinSet::<()>::new();
        let mut listeners = Vec::with_capacity(N);
        for slot in slots {
            let address = self.owners[3 + slot].as_ref().unwrap().ready.address;
            assert_eq!(self.groups[1][slot], address.port(), "duplicate gate");
            let listener = Arc::new(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
            self.groups[1][slot] = listener.local_addr().unwrap().port();
            listeners.push(Arc::clone(&listener));
            relays.spawn(async move {
                // Preparation is a synchronous command with a deadline.
                // Bound outstanding probe connections independently per owner.
                let mut peers = JoinSet::new();
                loop {
                    tokio::select! {
                        socket = listener.accept(), if peers.len() < 8 => {
                            let (mut front, _) = socket.unwrap();
                            peers.spawn(async move {
                                let mut owner = tokio::net::TcpStream::connect(address).await.unwrap();
                                let _ = tokio::io::copy_bidirectional(&mut front, &mut owner).await;
                            });
                        }
                        Some(done) = peers.join_next(), if !peers.is_empty() => done.unwrap(),
                    }
                }
            });
        }
        let prepared = self.prepare();
        // The command has exited. Stop accepting before transferring the
        // same bound sockets to the fault handlers, never vacating the ports.
        relays.shutdown().await;
        let listeners: [Arc<TcpListener>; N] = listeners.try_into().unwrap();
        (prepared, listeners.map(|s| Arc::try_unwrap(s).unwrap()))
    }

    pub(super) fn prepare(&self) -> Value {
        let [a, b, c] = self.groups[1];
        let report = self.command("quorum-prepare", &["1", "1", &format!("{a},{b},{c}")]);
        assert!(
            report.starts_with("state=copying generation=1 weight=1 revision="),
            "{report}"
        );
        let status = self.status();
        assert_eq!(status["state"], "copying");
        assert_eq!(status["generation"], 1);
        assert_eq!(status["groups"], serde_json::json!([self.groups[0]]));
        assert_eq!(status["destination"], serde_json::json!(self.groups[1]));
        assert_eq!(status["weight"], 1);
        assert_eq!(status["acks"], self.acks);
        assert_eq!(status["repairs"], 0);
        status
    }

    pub(super) fn status(&self) -> Value {
        serde_json::from_str(&self.command("quorum-status", &[])).expect("catalog status JSON")
    }

    pub(super) fn stop_target(&mut self, slot: usize) {
        assert!(slot < 3);
        stop(&mut self.owners[3 + slot].take().expect("running pending owner"));
    }

    pub(super) async fn shutdown(mut self) {
        for router in &mut self.routers {
            stop(router);
        }
        for owner in self.owners.iter_mut().flatten() {
            stop(owner);
        }
        self.tasks.shutdown().await;
    }

    pub(super) fn command(&self, verb: &str, args: &[&str]) -> String {
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command
            .env_clear()
            .env("FORGE_MIRROR_ACKS", self.acks.to_string())
            .arg(verb)
            .arg(&self.config)
            .args(args);
        let (reader, writer) = io::pipe().unwrap();
        let report = self
            .root
            .start_report(command, writer)
            .expect("start catalog command");
        let exit = report.wait(START).expect("catalog command completed");
        assert!(exit.status.success(), "{verb}: {exit:?}");
        let mut stdout = String::new();
        reader.take(1024).read_to_string(&mut stdout).unwrap();
        assert!(stdout.len() < 1024, "{verb} report exceeds fixture bound");
        stdout
    }

    async fn seed(&self) {
        let address = self.routers[0].ready.address;
        write_blob(address, SEED).await.expect("publish seed blob");

        let action = seed_action();
        let reply = unary::<_, api::ActionResult>(
            address,
            UPDATE_ACTION,
            api::UpdateActionResultRequest {
                action_digest: Some(api_digest(b"rollback-fixture-action")),
                action_result: Some(action.clone()),
                digest_function: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(reply, action);
    }

    pub(super) async fn assert_seed_on_opposite_router(&self) {
        let address = self.routers[1].ready.address;
        assert_blob(address, SEED, Code::Ok).await;

        let reply = unary::<_, api::ActionResult>(
            address,
            GET_ACTION,
            api::GetActionResultRequest {
                action_digest: Some(api_digest(b"rollback-fixture-action")),
                digest_function: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(reply, seed_action());
    }
}

async fn write_blob(address: SocketAddrV4, bytes: &[u8]) -> Result<(), Status> {
    let digest = api_digest(bytes);
    let reply = unary::<_, api::BatchUpdateBlobsResponse>(
        address,
        WRITE,
        api::BatchUpdateBlobsRequest {
            requests: vec![api::batch_update_blobs_request::Request {
                digest: Some(digest.clone()),
                data: bytes.to_vec(),
                ..Default::default()
            }],
            digest_function: 1,
            ..Default::default()
        },
    )
    .await?
    .into_inner();
    let [item] = reply.responses.as_slice() else {
        panic!("expected one blob receipt");
    };
    assert_eq!(item.digest.as_ref(), Some(&digest));
    if let Some(status) = &item.status
        && status.code != Code::Ok as i32
    {
        let code = Code::from_i32(status.code);
        assert_eq!(status.code, code as i32, "invalid item status: {item:?}");
        return Err(Status::new(code, status.message.clone()));
    }
    Ok(())
}

async fn assert_blob(address: SocketAddrV4, bytes: &[u8], expected: Code) {
    let digest = api_digest(bytes);
    let reply = unary::<_, api::BatchReadBlobsResponse>(
        address,
        READ,
        api::BatchReadBlobsRequest {
            digests: vec![digest.clone()],
            digest_function: 1,
            ..Default::default()
        },
    )
    .await
    .expect("read fixture blob")
    .into_inner();
    let [item] = reply.responses.as_slice() else {
        panic!("expected one blob response");
    };
    assert_eq!(item.digest.as_ref(), Some(&digest));
    assert_eq!(
        item.status.as_ref().map_or(0, |s| s.code),
        expected as i32,
        "{item:?}"
    );
    assert_eq!(item.compressor, 0);
    if expected == Code::Ok {
        assert_eq!(item.data.as_ref(), bytes);
    } else {
        assert!(item.data.is_empty(), "{item:?}");
    }
}

fn api_digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn seed_action() -> api::ActionResult {
    api::ActionResult {
        exit_code: 17,
        stdout_digest: Some(api_digest(SEED)),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn moving_seed_stays_readable_with_a_pending_owner_down() {
    let mut fixture = Fixture::start().await;
    fixture.assert_seed_on_opposite_router().await;
    let before = fixture.prepare();
    assert_eq!(before["objects"], 1);
    assert_eq!(before["actions"], 1);
    fixture.stop_target(1);
    fixture.assert_seed_on_opposite_router().await;
    assert_eq!(fixture.status(), before);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn moving_batch_write_aborts_pending_append_when_target_is_down() {
    let mut fixture = Fixture::start().await;
    let writer = fixture.routers[0].ready.address;
    let reader = fixture.routers[1].ready.address;
    assert_blob(reader, MOVING, Code::NotFound).await;
    let before = fixture.prepare();
    assert_eq!(before["aborts"], 0);
    assert_eq!(before["objects"], 1);
    fixture.stop_target(1);

    write_blob(writer, MOVING)
        .await
        .expect("acknowledge moving write on active placement");

    let after = fixture.status();
    assert_eq!(after["state"], "active");
    assert_eq!(after["generation"], 1);
    assert_eq!(after["groups"], serde_json::json!([fixture.groups[0]]));
    assert_eq!(after["acks"], 2);
    assert!(after["revision"].as_i64().unwrap() > before["revision"].as_i64().unwrap());
    assert_eq!(after["aborts"], 1);
    for field in ["destination", "weight", "worker_revision"] {
        assert_eq!(after.get(field), Some(&Value::Null), "{field}");
    }
    assert_eq!(after["repairs"], 0);
    assert_eq!(after["objects"], 2);
    assert_eq!(after["actions"], 1);

    assert_blob(reader, MOVING, Code::Ok).await;
    for port in fixture.groups[0] {
        assert_blob(
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, port),
            MOVING,
            Code::Ok,
        )
        .await;
    }
    fixture.assert_seed_on_opposite_router().await;
    assert_eq!(fixture.status(), after);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_moving_batch_write_refuses_without_aborting_pending_append() {
    let mut fixture = Fixture::start_with_policy(3).await;
    let writer = fixture.routers[0].ready.address;
    let reader = fixture.routers[1].ready.address;
    let before = fixture.prepare();
    assert_eq!(before["aborts"], 0);
    assert_eq!(before["objects"], 1);
    assert_eq!(before["actions"], 1);
    fixture.stop_target(1);

    let failed = write_blob(writer, MOVING)
        .await
        .expect_err("strict write must refuse");
    assert_eq!(failed.code(), Code::Unavailable, "{failed}");

    assert_blob(reader, MOVING, Code::NotFound).await;
    fixture.assert_seed_on_opposite_router().await;
    assert_eq!(fixture.status(), before);
    fixture.shutdown().await;
}

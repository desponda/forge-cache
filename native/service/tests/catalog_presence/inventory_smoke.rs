//! Wire fixture for the historical operator scan. No owner reads are expected.
use super::*;
use serde_json::Value;
use std::{
    io::{self, Read},
    sync::atomic::{AtomicUsize, Ordering::SeqCst},
};

#[derive(Clone, Message)]
struct ReadRange {
    #[prost(bytes, tag = "1")]
    key: Vec<u8>,
    #[prost(bytes, tag = "2")]
    end: Vec<u8>,
    #[prost(int64, tag = "3")]
    limit: i64,
    #[prost(int64, tag = "4")]
    revision: i64,
    #[prost(int32, tag = "5")]
    order: i32,
}

#[derive(Message)]
struct RangeOperation {
    #[prost(message, optional, tag = "1")]
    range: Option<ReadRange>,
}

#[derive(Message)]
struct RangeResult {
    #[prost(message, repeated, tag = "2")]
    rows: Vec<Row>,
    #[prost(bool, tag = "3")]
    more: bool,
    #[prost(int64, tag = "4")]
    count: i64,
}

#[derive(Message)]
struct RangeResponse {
    #[prost(message, optional, tag = "1")]
    read: Option<RangeResult>,
}

#[derive(Message)]
struct InventoryReply {
    #[prost(message, optional, tag = "1")]
    header: Option<Header>,
    #[prost(bool, tag = "2")]
    applied: bool,
    #[prost(message, repeated, tag = "3")]
    responses: Vec<RangeResponse>,
}

#[derive(Clone)]
struct InventoryVoter {
    voter: u64,
    config: Arc<Vec<u8>>,
    stage: Arc<AtomicUsize>,
}

fn row(key: &[u8], payload: &[u8], revision: i64) -> Row {
    Row {
        key: key.into(),
        value: seal(key, payload),
        created: revision,
        revision,
        version: 1,
    }
}

fn exact(rows: Vec<Row>) -> RangeResponse {
    RangeResponse {
        read: Some(RangeResult {
            count: rows.len() as i64,
            rows,
            more: false,
        }),
    }
}

#[tonic::async_trait]
impl Endpoint for InventoryVoter {
    type Input = Transaction;
    type Output = InventoryReply;
    const SERVICE: &'static str = "etcdserverpb.KV";
    const PATH: &'static str = TXN;

    async fn reply(&self, txn: Transaction) -> Result<InventoryReply, Status> {
        let stage = self.stage.load(SeqCst);
        let revision = if stage == 0 { 10 } else { 11 };
        let mut reply = InventoryReply {
            header: Some(Header {
                revision,
                ..header(self.voter)
            }),
            applied: true,
            responses: Vec::new(),
        };
        assert!(txn.failure.is_empty());
        let bootstrap = catalog_fixture(self.config.to_vec()).bootstrap;
        if txn == bootstrap {
            reply.responses.push(exact(vec![Row {
                key: CONFIG.to_vec(),
                value: self.config.to_vec(),
                created: 1,
                revision: 1,
                version: 1,
            }]));
            let count = if stage == 0 { 2_u64 } else { 3 };
            let action_count = 2_u64;
            let action_bytes = if stage == 0 { 4_u64 } else { 5 };
            let usage: Vec<_> = [count, action_count, action_bytes]
                .into_iter()
                .flat_map(u64::to_be_bytes)
                .collect();
            let mut usage = row(USAGE, &usage, revision);
            usage.created = 1;
            reply.responses.push(exact(vec![usage]));
            return Ok(reply);
        }
        assert_eq!(
            txn.comparisons,
            catalog_fixture(self.config.to_vec()).ready.comparisons
        );
        let [request] = txn.success.as_slice() else {
            panic!("expected one range");
        };
        let request = RangeOperation::decode(request.as_slice())
            .unwrap()
            .range
            .unwrap();
        assert_eq!(request.order, 0, "inventory must avoid a server-side sort");
        assert!((10..=revision).contains(&request.revision));
        if stage == 2 {
            return Err(Status::out_of_range(
                "etcdserver: mvcc: required revision has been compacted",
            ));
        }
        if stage == 3 {
            reply.applied = false;
            return Ok(reply);
        }
        let (prefix, receipt, maximum) = match request.end.as_slice() {
            b"/forge/v1/b0" => (b"/forge/v1/b/".as_slice(), true, 64),
            b"/forge/v1/a0" => (b"/forge/v1/a/".as_slice(), false, 1),
            _ => panic!("unexpected inventory range"),
        };
        assert!((1..=maximum).contains(&request.limit));
        let fingerprint = Sha256::digest(self.config.as_slice());
        let keys: &[u8] = if receipt && request.revision == 11 {
            &[0x11, 0x22, 0x33]
        } else {
            &[0x11, 0x22]
        };
        let mut rows: Vec<_> = keys
            .iter()
            .copied()
            .filter_map(|byte| {
                let mut key = prefix.to_vec();
                key.extend([byte; 32]);
                key.extend(8_u64.to_be_bytes());
                if key < request.key {
                    return None;
                }
                let created = match byte {
                    0x11 => 6,
                    0x22 => 8,
                    _ => 11,
                };
                if receipt {
                    Some(row(&key, &fingerprint, created))
                } else if byte == 0x22 && request.revision == 11 {
                    // A replacement of the same exact action key. The old
                    // value remains visible to a reader pinned to cut 10.
                    Some(Row {
                        created,
                        version: 2,
                        ..row(&key, b"\x20\x80\x01", 11)
                    })
                } else {
                    Some(row(&key, b"\x20\x01", created))
                }
            })
            .collect();
        let count = rows.len() as i64;
        rows.truncate(request.limit as usize);
        reply.responses.push(RangeResponse {
            read: Some(RangeResult {
                rows,
                count,
                more: count > request.limit,
            }),
        });
        Ok(reply)
    }
}

fn command(
    root: &TestRoot,
    config: &Path,
    args: [&str; 3],
    expected_code: i32,
) -> (String, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .arg("quorum-inventory")
        .arg(config)
        .args(args);
    let (read, write) = io::pipe().unwrap();
    let exit = root
        .start_report(command, write)
        .unwrap()
        .wait(START)
        .unwrap();
    assert_eq!(exit.status.code(), Some(expected_code), "{exit:?}");
    let mut stdout = String::new();
    read.take(4097).read_to_string(&mut stdout).unwrap();
    assert!(stdout.len() <= 4096);
    (stdout, exit.stderr)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_inventory_stays_on_its_cut_and_refuses_stale_history() {
    let root = TestRoot::new().unwrap();
    let listeners = async {
        let mut ports = Vec::new();
        for _ in 0..6 {
            ports.push(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
        }
        <[TcpListener; 6]>::try_from(ports).unwrap()
    }
    .await;
    let ports = listeners
        .each_ref()
        .map(|listener| listener.local_addr().unwrap().port());
    let [a, b, c, x, y, z] = ports;
    let config = Arc::new(configuration(
        [a, b, c],
        [x, y, z],
        [[1; 32], [2; 32], [3; 32]],
    ));
    let path = root.path().join("inventory.conf");
    fs::write(&path, config.as_slice()).unwrap();
    let stage = Arc::new(AtomicUsize::new(0));
    let mut tasks = JoinSet::new();
    let [one, two, three, _x, _y, _z] = listeners;
    for (voter, listener) in VOTERS.into_iter().zip([one, two, three]) {
        let kv = InventoryVoter {
            voter,
            config: config.clone(),
            stage: stage.clone(),
        };
        tasks.spawn(async move {
            Server::builder()
                .add_service(Unary(Membership(voter)))
                .add_service(Unary(kv))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
    }
    let read = |kind, limit, cursor| {
        serde_json::from_str::<Value>(&command(&root, &path, [kind, limit, cursor], 0).0).unwrap()
    };
    let first = read("receipts", "1", "-");
    assert_eq!(first["revision"], 10);
    assert_eq!(first["placement_revision"], 1);
    assert_eq!(first["remaining"], 1);
    assert_eq!(first["entries"][0]["sha256"], "11".repeat(32));
    assert_eq!(first["entries"][0]["mod_revision"], "6");
    let cursor = first["next_cursor"].as_str().unwrap();
    let actions = read("actions", "2", "-");
    assert_eq!(actions["entries"].as_array().unwrap().len(), 2);
    assert_eq!(actions["entries"][0]["record_bytes"], "35");
    assert_eq!(actions["entries"][0]["dependency_count"], 0);
    assert_eq!(actions["entries"][0]["mod_revision"], "6");
    assert_eq!(actions["entries"][1]["mod_revision"], "8");
    assert!(actions["next_cursor"].is_null());
    let first_action = read("actions", "1", "-");
    assert_eq!(first_action["entries"][0], actions["entries"][0]);
    let action_cursor = first_action["next_cursor"].as_str().unwrap();

    stage.store(1, SeqCst);
    let last = read("receipts", "64", cursor);
    assert_eq!(last["revision"], 10);
    assert_eq!(last["entries"][0]["sha256"], "22".repeat(32));
    assert_eq!(last["entries"][0]["mod_revision"], "8");
    assert!(last["next_cursor"].is_null());
    let old_action = read("actions", "2", action_cursor);
    assert_eq!(old_action["revision"], 10);
    assert_eq!(old_action["entries"][0], actions["entries"][1]);
    assert!(old_action["next_cursor"].is_null());
    let latest_actions = read("actions", "2", "-");
    assert_eq!(latest_actions["revision"], 11);
    assert_eq!(latest_actions["placement_revision"], 1);
    assert_eq!(latest_actions["entries"][0], actions["entries"][0]);
    let latest = &latest_actions["entries"][1];
    assert_eq!(latest["sha256"], old_action["entries"][0]["sha256"]);
    assert_eq!(latest["size"], old_action["entries"][0]["size"]);
    assert_eq!(latest["mod_revision"], "11");
    assert_eq!(latest["result_bytes"], "3");
    for (kind, mode, reason) in [
        ("actions", 1, "invalid quorum-inventory cursor"),
        ("receipts", 2, "inventory revision compacted"),
        ("receipts", 3, "metadata configuration revision changed"),
    ] {
        stage.store(mode, SeqCst);
        let (stdout, stderr) = command(&root, &path, [kind, "2", cursor], 1);
        assert!(stdout.is_empty());
        assert!(stderr.contains(reason), "{stderr}");
    }
    tasks.shutdown().await;
}

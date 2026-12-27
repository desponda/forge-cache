//! Two-ack striped receipt retirement against real Linux voters.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "quorum_pool/child.rs"]
mod child;
#[allow(dead_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;
#[path = "quorum_large/voters.rs"]
mod voters;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use prost::Message as _;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::{collections::BTreeMap, fs, path::Path, process::Command, time::Duration};
use support::{Service, TestRoot};
use tonic::Code;
use wire_client::{Blob, Client, action_result, digest};

const START: Duration = Duration::from_secs(15);
const RPC: Duration = Duration::from_secs(8);
const CAPTURE: usize = 8192;
const CONFIG: &[u8] = b"/forge/v1/config";
const USAGE: &[u8] = b"/forge/v1/usage";
const DEBT: &[u8] = b"/forge/v1/debt";
const LANE_LIMIT: u64 = 8192;

fn command(verb: &str) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    cmd.env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", "2")
        .arg(verb);
    cmd
}

fn success(cmd: &mut Command) -> Vec<u8> {
    let output = process::output(cmd, START, CAPTURE).expect("bounded CLI");
    assert!(output.status.success(), "{cmd:?}: {output:?}");
    output.stdout
}

fn ports(value: [u16; 3]) -> String {
    value.map(|port| port.to_string()).join(",")
}

fn turnover(operation: &str, config: &Path, revision: i64) -> Command {
    let mut cmd = command("quorum-turnover");
    cmd.arg(operation)
        .arg(config)
        .arg("1")
        .arg(revision.to_string());
    cmd
}

fn mark(config: &Path, revision: i64, selected: &[(&Blob, i64)]) -> Command {
    let mut cmd = turnover("mark", config, revision);
    for &(blob, birth) in selected {
        cmd.args([
            digest(&blob.data).hash,
            blob.data.len().to_string(),
            birth.to_string(),
        ]);
    }
    cmd
}

fn status(config: &Path, objects: u64, revision: i64) {
    let value: Value =
        serde_json::from_slice(&success(command("quorum-status").arg(config))).unwrap();
    assert_eq!(value["generation"], 1);
    assert_eq!(value["state"], "active");
    assert_eq!(value["acks"], 2);
    assert_eq!(value["objects"], objects);
    assert_eq!(value["actions"], 1);
    assert_eq!(value["repairs"], 0);
    assert_eq!(value["revision"], revision);
}

fn receipts(config: &Path, revision: i64) -> BTreeMap<String, (String, i64)> {
    let page: Value = serde_json::from_slice(&success(
        command("quorum-inventory")
            .arg(config)
            .args(["receipts", "16", "-"]),
    ))
    .unwrap();
    assert_eq!(page["schema"], "forge-quorum-inventory-v1");
    assert_eq!(page["kind"], "receipts");
    assert_eq!(page["placement_revision"], revision);
    assert_eq!(page["remaining"], 0);
    assert_eq!(page["next_cursor"], Value::Null);
    let entries = page["entries"].as_array().unwrap();
    let rows: BTreeMap<_, _> = entries
        .iter()
        .map(|row| {
            (
                row["sha256"].as_str().unwrap().to_owned(),
                (
                    row["size"].as_str().unwrap().to_owned(),
                    row["mod_revision"].as_str().unwrap().parse().unwrap(),
                ),
            )
        })
        .collect();
    assert_eq!(rows.len(), entries.len());
    rows
}

// etcdctl publishes binary keys and values as standard base64. Compare the
// complete wire value without importing the catalog's key or seal codecs.
fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut text = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let a = usize::from(chunk[0]);
        let b = usize::from(chunk.get(1).copied().unwrap_or(0));
        let c = usize::from(chunk.get(2).copied().unwrap_or(0));
        text.push(ALPHABET[a >> 2] as char);
        text.push(ALPHABET[((a & 3) << 4) | (b >> 4)] as char);
        text.push(if chunk.len() > 1 {
            ALPHABET[((b & 15) << 2) | (c >> 6)] as char
        } else {
            '='
        });
        text.push(if chunk.len() > 2 {
            ALPHABET[c & 63] as char
        } else {
            '='
        });
    }
    text
}

fn seal(key: &[u8], payload: &[u8]) -> String {
    let checksum = Sha256::new()
        .chain_update(b"forge-catalog-record\0\x01")
        .chain_update((key.len() as u64).to_be_bytes())
        .chain_update(key)
        .chain_update((payload.len() as u64).to_be_bytes())
        .chain_update(payload)
        .finalize();
    base64(&[&[1][..], &checksum, payload].concat())
}

#[derive(Debug, PartialEq, Eq)]
struct Ledger {
    cut: i64,
    rows: BTreeMap<String, Value>,
}

impl Ledger {
    fn read(port: u16) -> Self {
        let cli = Path::new(&std::env::var_os("FORGE_TEST_ETCDCTL").unwrap()).to_owned();
        assert!(cli.is_absolute() && cli.is_file());
        let page: Value = serde_json::from_slice(&success(Command::new(cli).env_clear().args([
            &format!("--endpoints=http://127.0.0.1:{port}"),
            "--dial-timeout=1s",
            "--command-timeout=4s",
            "--write-out=json",
            "get",
            "/forge/v1/",
            "--prefix",
            "--consistency=l",
            "--limit=32",
        ])))
        .unwrap();
        assert!(!page["more"].as_bool().unwrap_or(false));
        let kvs = page["kvs"].as_array().unwrap();
        let rows: BTreeMap<_, _> = kvs
            .iter()
            .map(|row| (row["key"].as_str().unwrap().to_owned(), row.clone()))
            .collect();
        assert_eq!(rows.len(), kvs.len());
        Self {
            cut: page["header"]["revision"].as_i64().unwrap(),
            rows,
        }
    }

    fn row(&self, key: &[u8]) -> &Value {
        &self.rows[&base64(key)]
    }

    fn config_revision(&self, origin: i64) -> i64 {
        let row = self.row(CONFIG);
        assert_eq!(row["create_revision"], origin);
        row["mod_revision"].as_i64().unwrap()
    }

    fn accounting(&self, origin: i64, counts: [u64; 8], actions: u64, bytes: u64) {
        for (lane, used) in counts.into_iter().enumerate() {
            let key = lane_key(lane);
            let row = self.row(key.as_bytes());
            assert_eq!(row["create_revision"], origin);
            let payload = [used.to_be_bytes(), LANE_LIMIT.to_be_bytes()].concat();
            assert_eq!(row["value"], seal(key.as_bytes(), &payload));
        }
        let usage = self.row(USAGE);
        assert_eq!(usage["create_revision"], origin);
        assert_eq!(
            usage["value"],
            seal(
                USAGE,
                &[actions.to_be_bytes(), bytes.to_be_bytes()].concat()
            )
        );
        assert_eq!(self.row(DEBT)["value"], seal(DEBT, &0u64.to_be_bytes()));
    }

    fn birth(&self, blob: &Blob) -> i64 {
        let row = &self.rows[&receipt_key(blob)];
        let birth = row["create_revision"].as_i64().unwrap();
        assert_eq!(row["mod_revision"], birth);
        assert_eq!(row["version"], 1);
        assert!(birth <= self.cut);
        birth
    }
}

fn lane_key(lane: usize) -> String {
    format!("/forge/v1/slots/{lane}")
}

fn receipt_key(blob: &Blob) -> String {
    let hash = Sha256::digest(&blob.data);
    base64(
        &[
            b"/forge/v1/b/".as_slice(),
            &hash,
            &(blob.data.len() as u64).to_be_bytes(),
        ]
        .concat(),
    )
}

fn payload(lane: u8, prefix: &str) -> Blob {
    for nonce in 0..256 {
        let bytes = format!("{prefix}-{nonce}");
        if Sha256::digest(bytes.as_bytes())[0] & 7 == lane {
            return Blob::new(bytes.as_bytes());
        }
    }
    panic!("fixture could not find a digest on lane {lane}");
}

fn entry(blob: &Blob, birth: i64) -> (String, (String, i64)) {
    let digest = digest(&blob.data);
    (digest.hash, (digest.size_bytes.to_string(), birth))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL binaries"]
async fn striped_turnover_refunds_exact_lanes_and_rejects_a_stale_receipt_birth() {
    let root = TestRoot::new().unwrap();
    let voters = voters::Voters::start(&root).await;
    let port = voters.ports[0];
    let owners = ["a", "b", "c"].map(|name| {
        let dir = root.store(name).unwrap();
        root.start(root.owner(&dir, 0), START)
            .expect("standard owner")
    });
    let owner_ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let config = root.path().join("striped.conf");
    success(
        command("quorum-init-striped")
            .arg(&config)
            .args([ports(voters.ports), ports(owner_ports)]),
    );
    let bootstrap = fs::read(&config).unwrap();
    let initial = Ledger::read(port);
    let origin = initial.row(CONFIG)["create_revision"].as_i64().unwrap();
    assert_eq!(initial.config_revision(origin), origin);
    assert_eq!(initial.row(CONFIG)["value"], base64(&bootstrap));
    initial.accounting(origin, [0; 8], 0, 0);

    let mut router = root
        .start(
            {
                let mut cmd = command("quorum-router");
                cmd.arg(&config).arg("0");
                cmd
            },
            START,
        )
        .expect("striped router");
    let client = Client::new(&router);
    let left = payload(0, "withdraw-left");
    let right = payload(7, "withdraw-right");
    let keeper = payload(0, "live-action-closure");
    client.put(&[&left, &right, &keeper]).await;
    let action = action_result(&[&keeper], None);
    let action_key = digest(b"striped surviving action");
    assert_eq!(client.update(&action_key, &action).await.unwrap(), action);
    let action_bytes = action.encoded_len() as u64;
    let mut full = [0; 8];
    full[0] = 2;
    full[7] = 1;
    let mut withdrawn = [0; 8];
    withdrawn[0] = 1;

    let seeded = Ledger::read(port);
    seeded.accounting(origin, full, 1, action_bytes);
    let left_birth = seeded.birth(&left);
    let right_birth = seeded.birth(&right);
    let keeper_birth = seeded.birth(&keeper);
    assert!(left_birth > origin && right_birth > origin && keeper_birth > origin);
    assert_eq!(
        success(&mut turnover("enable", &config, origin)),
        b"enabled\n"
    );
    let enabled = Ledger::read(port);
    let enabled_revision = enabled.config_revision(origin);
    assert_eq!(
        receipts(&config, enabled_revision),
        BTreeMap::from([
            entry(&left, left_birth),
            entry(&right, right_birth),
            entry(&keeper, keeper_birth)
        ])
    );

    let cohort = [(&left, left_birth), (&right, right_birth)];
    assert_eq!(
        success(&mut mark(&config, enabled_revision, &cohort)),
        b"marked=2\n"
    );
    let marked = Ledger::read(port);
    let mark_revision = marked.config_revision(origin);
    marked.accounting(origin, full, 1, action_bytes);
    assert_eq!(client.action(&action_key).await.unwrap(), action);

    assert_eq!(
        success(&mut turnover("retire", &config, mark_revision)),
        b"retired=2\n"
    );
    let retired = Ledger::read(port);
    let retired_revision = retired.config_revision(origin);
    assert!(retired_revision > mark_revision);
    retired.accounting(origin, withdrawn, 1, action_bytes);
    for lane in 0..8 {
        let key = lane_key(lane);
        let row = retired.row(key.as_bytes());
        if matches!(lane, 0 | 7) {
            assert_eq!(row["mod_revision"], retired_revision);
        } else {
            assert_eq!(row, marked.row(key.as_bytes()));
        }
    }
    assert_eq!(retired.row(USAGE), seeded.row(USAGE));
    assert_eq!(retired.row(DEBT), seeded.row(DEBT));
    assert!(!retired.rows.contains_key(&receipt_key(&left)));
    assert!(!retired.rows.contains_key(&receipt_key(&right)));
    assert_eq!(retired.birth(&keeper), keeper_birth);
    status(&config, 1, retired_revision);
    assert_eq!(
        receipts(&config, retired_revision),
        BTreeMap::from([entry(&keeper, keeper_birth)])
    );
    client
        .read(
            &[&left, &right, &keeper],
            &[Code::NotFound, Code::NotFound, Code::Ok],
        )
        .await;
    for owner in &owners {
        Client::new(owner)
            .read(&[&left, &right], &[Code::Ok, Code::Ok])
            .await;
    }

    client.put(&[&left, &right]).await;
    let republished = Ledger::read(port);
    let left_new = republished.birth(&left);
    let right_new = republished.birth(&right);
    assert!(left_new > retired_revision && right_new > retired_revision);
    for (lane, birth) in [(0, left_new), (7, right_new)] {
        assert_eq!(
            republished.row(lane_key(lane).as_bytes())["mod_revision"],
            birth
        );
    }
    republished.accounting(origin, full, 1, action_bytes);
    for lane in 1..7 {
        let key = lane_key(lane);
        assert_eq!(republished.row(key.as_bytes()), retired.row(key.as_bytes()));
    }
    assert_eq!(republished.row(USAGE), seeded.row(USAGE));
    assert_eq!(republished.row(DEBT), seeded.row(DEBT));
    assert_eq!(republished.config_revision(origin), retired_revision);
    status(&config, 3, retired_revision);
    assert_eq!(
        receipts(&config, retired_revision),
        BTreeMap::from([
            entry(&left, left_new),
            entry(&right, right_new),
            entry(&keeper, keeper_birth)
        ])
    );

    // Use the current CONFIG revision with one old and one current birth.
    // The stale half must prevent the entire mark from being published.
    let stale = [(&left, left_birth), (&right, right_new)];
    let refuse =
        process::output(&mut mark(&config, retired_revision, &stale), START, CAPTURE).unwrap();
    assert_eq!(refuse.status.code(), Some(1), "{refuse:?}");
    assert!(refuse.stdout.is_empty(), "{refuse:?}");
    assert!(
        String::from_utf8_lossy(&refuse.stderr)
            .contains("receipt differs from the selected revision"),
        "{refuse:?}"
    );
    assert_eq!(Ledger::read(port), republished);
    client.put(&[&left, &right]).await;
    assert_eq!(
        Ledger::read(port),
        republished,
        "duplicate upload changed accounting"
    );
    client.read(&[&left, &right, &keeper], &[Code::Ok; 3]).await;
    assert_eq!(client.action(&action_key).await.unwrap(), action);
    assert_eq!(fs::read(&config).unwrap(), bootstrap);

    assert!(router.terminate(START).unwrap().status.success());
    for mut owner in owners {
        assert!(owner.terminate(START).unwrap().status.success());
    }
    voters.stop().await;
}

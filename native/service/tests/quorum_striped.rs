//! Real local voter drill. Set FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL to trusted
//! absolute paths (etcd 3.7.5) and run on Linux with disposable TMPDIR:
//! cargo test --offline --locked --manifest-path native/service/Cargo.toml
//!   --test quorum_striped -- --ignored --exact striped_receipts_and_action_usage
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "quorum_pool/child.rs"]
mod child;
#[allow(dead_code)]
#[path = "../examples/quorum-audit/format.rs"]
mod format;
#[allow(dead_code, unsafe_code)] // Existing bounded CLI subprocess watchdog.
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;
#[allow(dead_code)]
#[path = "quorum_large_loss/voters.rs"]
mod voters;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use api::{
    action_cache_client::ActionCacheClient as Actions,
    content_addressable_storage_client::ContentAddressableStorageClient as Cas,
};
use prost::Message;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap, fs, net::SocketAddrV4, path::Path, process::Command, time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{Code, Request, Status, transport::Endpoint};
use voters::Voters;
use wire::build::bazel::remote::execution::v2 as api;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const START: Duration = Duration::from_secs(15);
const RPC: Duration = Duration::from_secs(5);
const CAPTURE: usize = 16 << 10;
const MAX_CONFIG: usize = 4096;
const CONFIG: &[u8] = b"/forge/v1/config";
const USAGE: &[u8] = b"/forge/v1/usage";
const SLOTS: usize = 8;

fn triple(ports: [u16; 3]) -> String {
    ports.map(|port| port.to_string()).join(",")
}

fn command(verb: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", "3")
        .arg(verb);
    command
}

fn router(config: &Path) -> Command {
    let mut command = command("quorum-router");
    command.arg(config).arg("0");
    command
}

struct Ledger(Command);

impl Ledger {
    fn new(voters: &Voters) -> Self {
        let ports = voters.ports();
        let first = ports.split(',').next().unwrap();
        let mut command = Command::new(std::env::var_os("FORGE_TEST_ETCDCTL").unwrap());
        command.env_clear().args([
            &format!("--endpoints=http://127.0.0.1:{first}"),
            "--dial-timeout=500ms",
            "--command-timeout=1500ms",
        ]);
        Self(command)
    }

    fn run(&self, args: &[&str]) -> Result<Vec<u8>> {
        let output = process::output(
            Command::new(self.0.get_program())
                .env_clear()
                .args(self.0.get_args())
                .args(args),
            Duration::from_secs(3),
            CAPTURE,
        )?;
        assert!(
            output.status.success() && output.stderr.is_empty(),
            "{output:?}"
        );
        Ok(output.stdout)
    }

    fn read(&self) -> Result<Cut> {
        let page: Value = serde_json::from_slice(&self.run(&[
            "--write-out=json",
            "get",
            "/forge/v1/",
            "--prefix",
            "--limit=24",
        ])?)?;
        let revision = positive(&page["header"]["revision"]);
        assert!(page["more"].is_null() || page["more"] == false);
        let values = page["kvs"].as_array().expect("etcd key/value array");
        assert!(values.len() < 24);
        assert_eq!(page["count"], values.len());
        let mut rows = BTreeMap::new();
        for entry in values {
            let key = format::base64(entry["key"].as_str().unwrap(), 64)?;
            let row = Row {
                created: positive(&entry["create_revision"]),
                modified: positive(&entry["mod_revision"]),
                version: positive(&entry["version"]),
                bytes: format::base64(entry["value"].as_str().unwrap(), 4096)?,
            };
            assert!(row.created <= row.modified && row.modified <= revision);
            assert!(rows.insert(key, row).is_none());
        }
        Ok(Cut { revision, rows })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Row {
    created: i64,
    modified: i64,
    version: i64,
    bytes: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq)]
struct Cut {
    revision: i64,
    rows: BTreeMap<Vec<u8>, Row>,
}

fn positive(value: &Value) -> i64 {
    value
        .as_i64()
        .filter(|&n| n > 0)
        .expect("positive MVCC field")
}

fn slot_key(lane: usize) -> [u8; 17] {
    let mut key = *b"/forge/v1/slots/0";
    key[16] += lane as u8;
    key
}

impl Cut {
    fn slot(&self, lane: usize) -> &Row {
        &self.rows[slot_key(lane).as_slice()]
    }

    fn accounting(&self, key: &[u8]) -> Result<[u64; 2]> {
        let payload: &[u8; 16] = format::payload(key, &self.rows[key].bytes)?.try_into()?;
        Ok(std::array::from_fn(|i| {
            u64::from_be_bytes(payload[i * 8..i * 8 + 8].try_into().unwrap())
        }))
    }
}

struct Blob {
    bytes: Vec<u8>,
    hash: [u8; 32],
}

impl Blob {
    fn new(bytes: Vec<u8>) -> Self {
        Self {
            hash: Sha256::digest(&bytes).into(),
            bytes,
        }
    }

    fn in_lane(lane: usize) -> Self {
        (0..256)
            .map(|nonce| {
                Self::new(format!("striped CAS witness lane {lane}, nonce {nonce}").into_bytes())
            })
            .find(|blob| blob.lane() == lane)
            .expect("deterministic corpus covers the lane")
    }

    fn lane(&self) -> usize {
        usize::from(self.hash[0] & 7)
    }

    fn digest(&self) -> api::Digest {
        api::Digest {
            hash: format::hex(self.hash),
            size_bytes: self.bytes.len() as i64,
        }
    }

    fn key(&self, prefix: &[u8]) -> Vec<u8> {
        [prefix, &self.hash, &(self.bytes.len() as u64).to_be_bytes()].concat()
    }
}

async fn connect(address: SocketAddrV4) -> tonic::transport::Channel {
    Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(RPC)
        .timeout(RPC)
        .connect()
        .await
        .expect("router client connected")
}

async fn upload(
    channel: tonic::transport::Channel,
    blobs: &[&Blob],
) -> std::result::Result<(), Status> {
    let response = Cas::new(channel)
        .batch_update_blobs(Request::new(api::BatchUpdateBlobsRequest {
            requests: blobs
                .iter()
                .map(|blob| api::batch_update_blobs_request::Request {
                    digest: Some(blob.digest()),
                    data: blob.bytes.clone(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }))
        .await?
        .into_inner();
    assert_eq!(response.responses.len(), blobs.len());
    for (item, blob) in response.responses.into_iter().zip(blobs) {
        assert_eq!(item.digest, Some(blob.digest()));
        assert_eq!(item.status.unwrap_or_default().code, Code::Ok as i32);
    }
    Ok(())
}

async fn verify_cas(channel: tonic::transport::Channel, blobs: &[&Blob]) -> Result<()> {
    let response = Cas::new(channel)
        .batch_read_blobs(api::BatchReadBlobsRequest {
            digests: blobs.iter().map(|blob| blob.digest()).collect(),
            ..Default::default()
        })
        .await?
        .into_inner();
    assert_eq!(response.responses.len(), blobs.len());
    for (item, blob) in response.responses.into_iter().zip(blobs) {
        assert_eq!(item.digest, Some(blob.digest()));
        assert_eq!(item.status.unwrap_or_default().code, Code::Ok as i32);
        assert_eq!(item.data, blob.bytes);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL binaries"]
async fn striped_receipts_and_action_usage() -> Result<()> {
    timeout(Duration::from_secs(120), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let voters = Voters::start(&root).await?;
    let ledger = Ledger::new(&voters);
    let owners: [Service; 3] = std::array::from_fn(|i| {
        let dir = root.store(&format!("owner-{i}")).unwrap();
        let mut command = root.owner(&dir, 0);
        command.env("TOKIO_WORKER_THREADS", "2");
        root.start(command, START).expect("standard owner ready")
    });
    let config = root.path().join("striped.conf");
    let init = process::output(
        command("quorum-init-striped")
            .arg(&config)
            .arg(voters.ports())
            .arg(triple(
                owners.each_ref().map(|owner| owner.ready.address.port()),
            )),
        START,
        CAPTURE,
    )?;
    assert!(init.status.success() && init.stdout.is_empty(), "{init:?}");
    let bootstrap = fs::read(&config)?;
    assert!(bootstrap.len() <= MAX_CONFIG);
    let fingerprint = Sha256::digest(&bootstrap);
    let empty = ledger.read()?;
    let origin = empty.rows[CONFIG].created;
    assert_eq!(empty.rows[CONFIG].bytes, bootstrap);
    assert_eq!(empty.rows.len(), SLOTS + 2);
    assert_eq!(empty.accounting(USAGE)?, [0, 0]);
    assert!(
        empty
            .rows
            .values()
            .all(|row| row.created == origin && row.modified == origin && row.version == 1)
    );

    let first = root.start(router(&config), START)?;
    let second = root.start(router(&config), START)?;
    let (a, b) = tokio::join!(connect(first.ready.address), connect(second.ready.address));
    let blobs = [0, 2, 4, 1, 3, 6].map(Blob::in_lane);
    let all = blobs.iter().collect::<Vec<_>>();
    let (left, right) = tokio::join!(upload(a.clone(), &all[..3]), upload(b.clone(), &all[3..]),);
    left?;
    right?;

    let published = ledger.read()?;
    assert_eq!(published.rows.len(), empty.rows.len() + blobs.len());
    assert_eq!(published.rows[CONFIG], empty.rows[CONFIG]);
    assert_eq!(published.rows[USAGE], empty.rows[USAGE]);
    for lane in 0..SLOTS {
        let [used, limit] = empty.accounting(&slot_key(lane))?;
        assert_eq!(used, 0);
        assert!(limit > 0);
        let stripe = published.slot(lane);
        if let Some(blob) = blobs.iter().find(|blob| blob.lane() == lane) {
            assert_eq!(published.accounting(&slot_key(lane))?, [1, limit]);
            let key = blob.key(b"/forge/v1/b/");
            let receipt = &published.rows[&key];
            assert_eq!(format::payload(&key, &receipt.bytes)?, &fingerprint[..]);
            assert!(receipt.created > origin);
            assert_eq!(receipt.created, receipt.modified);
            assert_eq!(receipt.version, 1);
            assert_eq!(stripe.created, origin);
            assert_eq!(
                stripe.modified, receipt.created,
                "receipt and stripe must commit together"
            );
            assert_eq!(stripe.version, 2);
        } else {
            assert_eq!(stripe, empty.slot(lane));
        }
    }

    let duplicates = [&blobs[5], &blobs[1], &blobs[5], &blobs[3], &blobs[0]];
    upload(b.clone(), &duplicates).await?;
    upload(a.clone(), &all).await?;
    assert_eq!(
        ledger.read()?,
        published,
        "duplicate publication changed a ledger row"
    );

    let key = Blob::new(b"striped action key witness".to_vec());
    let result = api::ActionResult {
        output_files: [0, 3, 5]
            .map(|index| api::OutputFile {
                path: format!("out-{index}.bin"),
                digest: Some(blobs[index].digest()),
                ..Default::default()
            })
            .to_vec(),
        ..Default::default()
    };
    let stored = Actions::new(a.clone())
        .update_action_result(api::UpdateActionResultRequest {
            action_digest: Some(key.digest()),
            action_result: Some(result.clone()),
            ..Default::default()
        })
        .await?
        .into_inner();
    assert_eq!(stored, result);
    let mut expected = published;
    let with_action = ledger.read()?;
    let action_key = key.key(b"/forge/v1/a/");
    let action = &with_action.rows[&action_key];
    assert_eq!(
        format::payload(&action_key, &action.bytes)?,
        result.encode_to_vec().as_slice()
    );
    assert_eq!(action.version, 1);
    assert!(action.created > expected.revision);
    assert_eq!(action.created, action.modified);
    let usage = &with_action.rows[USAGE];
    assert_eq!(usage.created, origin);
    assert_eq!(usage.modified, action.created);
    assert_eq!(usage.version, 2);
    assert_eq!(
        with_action.accounting(USAGE)?,
        [1, result.encoded_len() as u64]
    );
    expected.revision = with_action.revision;
    expected.rows.insert(action_key, action.clone());
    expected.rows.insert(USAGE.to_vec(), usage.clone());
    assert_eq!(
        with_action, expected,
        "action publication touched CAS accounting"
    );

    drop((a, b));
    stop(first)?;
    stop(second)?;
    let cold = root.start(router(&config), START)?;
    let c = connect(cold.ready.address).await;
    verify_cas(c.clone(), &all).await?;
    let readback = Actions::new(c.clone())
        .get_action_result(api::GetActionResultRequest {
            action_digest: Some(key.digest()),
            ..Default::default()
        })
        .await?
        .into_inner();
    assert_eq!(readback, result);
    assert_eq!(ledger.read()?, with_action);

    // Corrupt an unused lane. Even an otherwise-valid publication to a
    // different lane must fail because accounting is read at one cut.
    let poison = "/forge/v1/slots/7";
    assert_eq!(ledger.run(&["put", poison, "bad-seal"])?, b"OK\n");
    let poisoned = ledger.read()?;
    assert_eq!(poisoned.rows[poison.as_bytes()].bytes, b"bad-seal");
    let fresh = Blob::in_lane(5);
    let error = upload(c, &[&fresh])
        .await
        .expect_err("malformed accounting must refuse publication");
    assert_eq!(error.code(), Code::DataLoss, "{error}");
    assert_eq!(
        ledger.read()?,
        poisoned,
        "refused publication mutated the ledger"
    );
    stop(cold)?;
    let recheck = process::output(&mut router(&config), START, CAPTURE)?;
    assert_eq!(recheck.status.code(), Some(1), "{recheck:?}");
    assert!(
        recheck.stdout.is_empty(),
        "corrupt catalog announced readiness"
    );
    assert_eq!(ledger.read()?, poisoned, "failed reopen mutated the ledger");
    for owner in owners {
        stop(owner)?;
    }
    voters.stop().await;
    Ok(())
}

fn stop(mut service: Service) -> Result<()> {
    let exit = service.terminate(START)?;
    assert!(exit.status.success(), "{exit:?}");
    Ok(())
}

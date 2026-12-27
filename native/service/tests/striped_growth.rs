//! Real-voter append across striped receipt and action revision boundaries.
//! Requires trusted local FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL on Linux.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "quorum_pool/child.rs"]
mod child;
#[allow(dead_code)]
#[path = "../examples/quorum-audit/format.rs"]
mod format;
#[allow(dead_code)]
#[path = "live_growth/gate.rs"]
mod gate;
#[allow(dead_code, unsafe_code)] // Reuse the bounded subprocess watchdog.
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
#[path = "../examples/prefill-load/oracle.rs"]
mod reference;
#[allow(dead_code)]
#[path = "../examples/forge-verify/operator/rpc.rs"]
mod rpc;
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

use rpc::{Blob, Client};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, path::Path, process::Command, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use voters::Voters;
use wire::build::bazel::remote::execution::v2 as api;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const START: Duration = Duration::from_secs(15);
const CAPTURE: usize = 16 << 10;
const MAX_CONFIG: usize = 4096; // Used by the shared independent wire decoder.
const CONFIG: &[u8] = b"/forge/v1/config";
const USAGE: &[u8] = b"/forge/v1/usage";

fn triple(ports: [u16; 3]) -> String {
    ports.map(|port| port.to_string()).join(",")
}

fn command(verb: &str, config: &Path, acks: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", acks)
        .arg(verb)
        .arg(config);
    command
}

fn run(command: &mut Command) -> Result<Vec<u8>> {
    Ok(process::run_with_limit(command, START, CAPTURE)?)
}

fn status(config: &Path, acks: &str, phase: &str, objects: usize) -> Result<Value> {
    let status: Value = serde_json::from_slice(&run(&mut command("quorum-status", config, acks))?)?;
    assert_eq!(status["state"], phase);
    assert_eq!(status["acks"], acks.parse::<u64>()?);
    assert_eq!(status["actions"], 1);
    assert_eq!(status["objects"], objects);
    assert_eq!(status["repairs"], 0);
    Ok(status)
}

#[derive(Debug, PartialEq, Eq)]
struct Row {
    created: i64,
    modified: i64,
    version: i64,
    bytes: Vec<u8>,
}

struct Cut {
    rows: BTreeMap<Vec<u8>, Row>,
}

fn digest_key(prefix: &[u8], digest: &api::Digest) -> Vec<u8> {
    assert_eq!(digest.hash.len(), 64);
    let hash = digest.hash.as_bytes().as_chunks::<2>().0;
    let hash: Vec<_> = hash
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    [prefix, &hash, &digest.size_bytes.to_be_bytes()].concat()
}

impl Cut {
    fn read(voters: &Voters) -> Result<Self> {
        let endpoints = voters.ports();
        let voter = endpoints.split(',').next().expect("first voter");
        let ctl = std::env::var_os("FORGE_TEST_ETCDCTL").expect("trusted etcdctl");
        let page: Value = serde_json::from_slice(&run(Command::new(ctl).env_clear().args([
            &format!("--endpoints=http://127.0.0.1:{voter}"),
            "--dial-timeout=500ms",
            "--command-timeout=1500ms",
            "--write-out=json",
            "get",
            "/forge/v1/",
            "--consistency=l",
            "--prefix",
            "--limit=32",
        ]))?)?;
        let revision = page["header"]["revision"].as_i64().expect("etcd revision");
        let values = page["kvs"].as_array().expect("exact catalog rows");
        assert!(values.len() < 32 && page["more"] != true);
        assert_eq!(page["count"], values.len());
        let mut rows = BTreeMap::new();
        for entry in values {
            let row = Row {
                created: entry["create_revision"].as_i64().unwrap(),
                modified: entry["mod_revision"].as_i64().unwrap(),
                version: entry["version"].as_i64().unwrap(),
                bytes: format::base64(entry["value"].as_str().unwrap(), MAX_CONFIG)?,
            };
            assert!(row.created > 0 && row.created <= row.modified && row.modified <= revision);
            assert!(row.version > 0 && entry["lease"].as_i64().unwrap_or(0) == 0);
            let key = format::base64(entry["key"].as_str().unwrap(), 64)?;
            assert!(rows.insert(key, row).is_none());
        }
        Ok(Self { rows })
    }

    fn receipt(&self, blob: &Blob) -> &Row {
        &self.rows[&digest_key(b"/forge/v1/b/", &blob.digest)]
    }

    fn verify(&self, bootstrap: &[u8], action: &api::Digest, objects: &[&Blob]) -> Result<()> {
        let action_key = digest_key(b"/forge/v1/a/", action);
        let action_bytes = format::payload(&action_key, &self.rows[&action_key].bytes)?;
        let usage = format::payload(USAGE, &self.rows[USAGE].bytes)?;
        assert_eq!(
            usage,
            [
                1u64.to_be_bytes(),
                (action_bytes.len() as u64).to_be_bytes()
            ]
            .concat()
        );
        assert_eq!(
            self.rows
                .keys()
                .filter(|key| key.starts_with(b"/forge/v1/b/"))
                .count(),
            objects.len()
        );
        assert_eq!(
            self.rows
                .keys()
                .filter(|key| key.starts_with(b"/forge/v1/a/"))
                .count(),
            1
        );

        let mut expected_lanes = [0u64; 8];
        let fingerprint = Sha256::digest(bootstrap);
        for blob in objects {
            let key = digest_key(b"/forge/v1/b/", &blob.digest);
            let row = self.receipt(blob);
            assert!(row.modified == row.created && row.version == 1);
            assert_eq!(format::payload(&key, &row.bytes)?, &fingerprint[..]);
            expected_lanes[usize::from(Sha256::digest(&blob.bytes)[0] & 7)] += 1;
        }
        assert_eq!(
            self.rows
                .keys()
                .filter(|key| key.starts_with(b"/forge/v1/slots/"))
                .count(),
            8
        );
        let mut capacity = 0;
        for (lane, expected) in expected_lanes.into_iter().enumerate() {
            let key = format!("/forge/v1/slots/{lane}");
            let row = &self.rows[key.as_bytes()];
            assert_eq!(row.created, self.rows[CONFIG].created);
            let payload = format::payload(key.as_bytes(), &row.bytes)?;
            assert_eq!(payload.len(), 16);
            let used = u64::from_be_bytes(payload[..8].try_into()?);
            let limit = u64::from_be_bytes(payload[8..].try_into()?);
            assert_eq!(used, expected);
            assert!(used <= limit && limit <= 65_536);
            capacity += limit;
        }
        assert_eq!(capacity, 65_536);
        Ok(())
    }
}

fn blob(label: &str, placement: &reference::Placement, group: usize) -> Blob {
    (0..64)
        .map(|i| format!("striped growth {label} {i}").into_bytes())
        .find(|bytes| placement.route(&Sha256::digest(bytes).into()) == group)
        .map(Blob::new)
        .expect("bounded corpus search")
}

fn start_router(root: &TestRoot, config: &Path, acks: &str) -> Result<Service> {
    let mut router = command("quorum-router", config, acks);
    router.arg("0");
    Ok(root.start(router, START)?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires three real Linux voters and disposable storage"]
async fn striped_append_covers_receipts_newer_than_action_usage() -> Result<()> {
    timeout(Duration::from_secs(100), async {
        for acks in ["3", "2"] {
            exercise(acks).await?;
        }
        Ok(())
    })
    .await?
}

async fn exercise(acks: &str) -> Result<()> {
    let root = TestRoot::new()?;
    let voters = Voters::start(&root).await?;
    let mut owners = Vec::new();
    for slot in 0..6 {
        let dir = root.store(&format!("owner-{slot}"))?;
        owners.push(root.start(root.owner(&dir, 0), START)?);
    }
    let port = |slot: usize| owners[slot].ready.address.port();
    let origin = [port(0), port(1), port(2)];
    let gate = gate::Gate::start(owners[5].ready.address).await;
    let destination = [port(3), port(4), gate.port];
    let config = root.path().join("quorum.conf");
    run(command("quorum-init-striped", &config, acks).args([voters.ports(), triple(origin)]))?;
    let bootstrap = fs::read(&config)?;
    let magic = if acks == "2" {
        b"forge-catalog-config-2S\0"
    } else {
        b"forge-catalog-config-1S\0"
    };
    assert!(bootstrap.starts_with(magic));
    let initial = Cut::read(&voters)?;
    assert_eq!(initial.rows[CONFIG].bytes, bootstrap);

    let mut router = start_router(&root, &config, acks)?;
    let live = Client::connect(&router).await?;
    let placement = reference::Placement::initial(1)?.append(1)?;
    let stay = blob("stay", &placement, 0);
    let output = blob("action", &placement, 1);
    let late = blob("late", &placement, 1);
    let pending = blob("pending", &placement, 1);
    let key = rpc::digest(b"striped growth action");
    let action = api::ActionResult {
        stdout_digest: Some(output.digest.clone()),
        ..Default::default()
    };
    live.put(&[&stay, &output]).await?;
    assert_eq!(live.update(&key, &action).await?, action);
    let active = status(&config, acks, "active", 2)?;
    assert_eq!(active["generation"], 1);
    assert_eq!(active["groups"], json!([origin]));
    let action_cut = Cut::read(&voters)?;
    let action_key = digest_key(b"/forge/v1/a/", &key);
    let last_action = &action_cut.rows[&action_key];
    assert_eq!(action_cut.rows[USAGE].modified, last_action.modified);

    // Publish without writing another action. The action accounting row
    // cannot supply a barrier that includes this moving receipt.
    live.put(&[&late]).await?;
    let later = Cut::read(&voters)?;
    assert!(later.receipt(&late).created > last_action.modified);
    assert_eq!(later.rows[USAGE], action_cut.rows[USAGE]);
    later.verify(&bootstrap, &key, &[&stay, &output, &late])?;

    let append = |verb| {
        let mut command = command(verb, &config, acks);
        command.args(["1", "1", &triple(destination)]);
        command
    };
    run(&mut append("quorum-prepare"))?;
    let prepared = status(&config, acks, "copying", 3)?;
    assert_eq!(prepared["destination"], json!(destination));
    assert_eq!(prepared["groups"], json!([origin]));
    let prepared_revision = prepared["revision"].as_i64().expect("prepared revision");
    assert!(prepared_revision > active["revision"].as_i64().expect("active revision"));
    for owner in &owners[3..] {
        Client::connect(owner)
            .await?
            .read(&[], &[&stay, &output, &late])
            .await?;
    }

    live.put(&[&pending]).await?;
    let before = Cut::read(&voters)?;
    let all = [&stay, &output, &late, &pending];
    before.verify(&bootstrap, &key, &all)?;
    assert!(before.receipt(&pending).created > prepared_revision);
    assert_eq!(before.rows[USAGE], action_cut.rows[USAGE]);
    live.read(&all, &[]).await?;

    // Hold a real destination write while using the same live client. The
    // bounded gate makes overlap independent of the speed of this machine.
    let (arrived, release) = gate.arm();
    let mut grow = append("quorum-grow");
    let worker =
        tokio::task::spawn_blocking(move || run(&mut grow).map_err(|error| error.to_string()));
    let arrival = timeout(START, arrived).await;
    if !matches!(&arrival, Ok(Ok(_))) {
        panic!(
            "append failed to reach the copy gate: {arrival:?}; worker {:?}",
            worker.await
        );
    }
    timeout(Duration::from_secs(3), async {
        live.read(&all, &[]).await?;
        assert_eq!(live.action(&key).await?, action);
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await??;
    release.send(()).expect("copy worker remained gated");
    let report = String::from_utf8(worker.await??)?;
    let moving_bytes: usize = [&output, &late, &pending]
        .iter()
        .map(|blob| blob.bytes.len())
        .sum();
    assert_eq!(
        report.trim_end(),
        format!(
            "state=active generation=2 covered=4 scanned=4 moving=3 logical_bytes={moving_bytes}"
        )
    );

    let active = status(&config, acks, "active", 4)?;
    assert_eq!(active["generation"], 2);
    assert_eq!(active["groups"], json!([origin, destination]));
    assert!(active["destination"].is_null() && active["worker_revision"].is_null());
    let after = Cut::read(&voters)?;
    after.verify(&bootstrap, &key, &all)?;
    assert_eq!(after.rows[CONFIG].created, initial.rows[CONFIG].created);
    assert_eq!(active["revision"], after.rows[CONFIG].modified);
    assert!(after.rows[CONFIG].modified > prepared_revision);
    assert_eq!(after.rows[USAGE], action_cut.rows[USAGE]);
    assert_eq!(&after.rows[&action_key], last_action);
    for object in all {
        assert_eq!(after.receipt(object), before.receipt(object));
    }
    for lane in 0..8 {
        let key = format!("/forge/v1/slots/{lane}");
        assert_eq!(after.rows[key.as_bytes()], before.rows[key.as_bytes()]);
    }
    assert_eq!(fs::read(&config)?, bootstrap);

    live.verify(&all, &[]).await?;
    assert_eq!(live.action(&key).await?, action);
    for owner in &owners[..3] {
        Client::connect(owner).await?.read(&all, &[]).await?;
    }
    for owner in &owners[3..] {
        Client::connect(owner)
            .await?
            .read(&[&output, &late, &pending], &[&stay])
            .await?;
    }
    assert!(router.terminate(START)?.status.success());
    let mut reopened = start_router(&root, &config, acks)?;
    let cold = Client::connect(&reopened).await?;
    cold.verify(&all, &[]).await?;
    assert_eq!(cold.action(&key).await?, action);
    assert!(reopened.terminate(START)?.status.success());
    for mut owner in owners {
        assert!(owner.terminate(START)?.status.success());
    }
    voters.stop().await;
    Ok(())
}

//! Linux with trusted absolute FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL paths.
//! cargo test --offline --locked --manifest-path native/service/Cargo.toml
//!   --test striped_profile_guard -- --ignored --exact striped_bootstrap_refuses_foreign_slot_origin
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "quorum_pool/child.rs"]
mod child;
#[allow(dead_code)]
#[path = "../src/frontend/cluster/catalog/wire.rs"]
mod etcd;
#[allow(dead_code)]
#[path = "../examples/quorum-audit/format.rs"]
mod format;
#[allow(dead_code, unsafe_code)] // Reuse the existing bounded subprocess watchdog.
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;
#[allow(dead_code)]
#[path = "quorum_large_loss/voters.rs"]
mod voters;

use etcd::{Compare, Op, ResponseOp, Txn, TxnReply};
use serde_json::Value;
use std::{collections::BTreeMap, fs, path::Path, process::Command, time::Duration};
use support::TestRoot;
use tonic::{Request, client::Grpc, codegen::http::uri::PathAndQuery, transport::Endpoint};
use voters::Voters;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const START: Duration = Duration::from_secs(15);
const RPC: Duration = Duration::from_secs(4);
const CAPTURE: usize = 16 << 10;
const MAX_CONFIG: usize = 4096;
const CONFIG: &[u8] = b"/forge/v1/config";
const SLOT: &[u8] = b"/forge/v1/slots/7";

fn triple(ports: [u16; 3]) -> String {
    ports.map(|port| port.to_string()).join(",")
}

fn service(verb: &str, acks: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", acks)
        .arg(verb);
    command
}

fn init(verb: &str, file: &Path, voters: &Voters, owners: &str) -> Command {
    let mut command = service(verb, "2");
    command.arg(file).arg(voters.ports()).arg(owners);
    command
}

fn router(file: &Path, acks: &str) -> Command {
    let mut command = service("quorum-router", acks);
    command.arg(file).arg("0");
    command
}

fn refused(command: &mut Command) -> Result<String> {
    let output = process::output(command, START, CAPTURE)?;
    assert_eq!(output.status.code(), Some(1), "{command:?}: {output:?}");
    assert!(
        output.stdout.is_empty(),
        "refusal printed stdout: {output:?}"
    );
    let stderr = String::from_utf8(output.stderr)?;
    assert!(!stderr.is_empty(), "refusal has no diagnostic");
    Ok(stderr)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Row {
    created: i64,
    modified: i64,
    version: i64,
    value: Vec<u8>,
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

fn cut(voters: &Voters) -> Result<Cut> {
    let page: Value = serde_json::from_slice(&voters.snapshot()?)?;
    let revision = positive(&page["header"]["revision"]);
    assert!(page["more"].is_null() || page["more"] == false);
    let entries = page["kvs"].as_array().expect("catalog rows");
    assert!(entries.len() < 12, "incomplete fixture cut");
    assert_eq!(page["count"], entries.len());
    let mut rows = BTreeMap::new();
    for entry in entries {
        let key = format::base64(entry["key"].as_str().unwrap(), 64)?;
        let row = Row {
            created: positive(&entry["create_revision"]),
            modified: positive(&entry["mod_revision"]),
            version: positive(&entry["version"]),
            value: format::base64(entry["value"].as_str().unwrap(), MAX_CONFIG)?,
        };
        assert!(row.created <= row.modified && row.modified <= revision);
        assert!(rows.insert(key, row).is_none());
    }
    Ok(Cut { revision, rows })
}

// Use etcd's binary transaction API for the controlled fault. The original
// sealed value contains NULs and must survive exactly as read from etcdctl.
async fn fault(voters: &Voters, compare: Compare, op: Op) -> Result<(i64, ResponseOp)> {
    let ports = voters.ports();
    let first = ports.split(',').next().unwrap();
    let channel = Endpoint::from_shared(format!("http://127.0.0.1:{first}"))?
        .connect_timeout(RPC)
        .timeout(RPC)
        .connect()
        .await?;
    let mut grpc = Grpc::new(channel).max_decoding_message_size(CAPTURE);
    let response: tonic::Response<TxnReply> = tokio::time::timeout(RPC, async {
        grpc.ready()
            .await
            .map_err(|err| tonic::Status::unavailable(err.to_string()))?;
        let mut request = Request::new(Txn {
            conditions: vec![compare],
            ops: vec![op],
            failure: vec![],
        });
        request.set_timeout(RPC);
        grpc.unary(
            request,
            PathAndQuery::from_static("/etcdserverpb.KV/Txn"),
            tonic_prost::ProstCodec::default(),
        )
        .await
    })
    .await??;
    let reply = response.into_inner();
    assert!(reply.applied);
    let [result]: [_; 1] = reply
        .responses
        .try_into()
        .ok()
        .expect("one fault operation");
    Ok((reply.header.unwrap().revision, result.op.unwrap()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires three real local voters and three standard owners"]
async fn striped_bootstrap_refuses_foreign_slot_origin() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(120), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let voters = Voters::start(&root).await?;
    let owners = (0..3)
        .map(|i| {
            let dir = root.store(&format!("striped-owner-{i}")).unwrap();
            let mut command = root.owner(&dir, 0);
            command.env("TOKIO_WORKER_THREADS", "2");
            root.start(command, START).expect("standard owner ready")
        })
        .collect::<Vec<_>>();
    let roster = triple(std::array::from_fn(|i| owners[i].ready.address.port()));
    let config = root.path().join("striped.conf");

    let usage = refused(service("quorum-init-striped", "2").arg(&config))?;
    assert!(
        usage.contains("missing or invalid quorum-init-striped arguments"),
        "{usage}"
    );
    assert!(!config.exists());

    let output = process::output(
        &mut init("quorum-init-striped", &config, &voters, &roster),
        START,
        CAPTURE,
    )?;
    assert!(
        output.status.success() && output.stdout.is_empty(),
        "{output:?}"
    );
    let bootstrap = fs::read(&config)?;
    assert!(bootstrap.len() <= MAX_CONFIG);
    for legacy in [
        b"forge-catalog-config-v1\0".as_slice(),
        b"forge-catalog-config-2a\0",
        b"forge-catalog-config-2L\0",
    ] {
        assert!(
            !bootstrap.starts_with(legacy),
            "striped bootstrap uses legacy magic"
        );
    }
    let initial = cut(&voters)?;
    assert_eq!(
        initial.rows.len(),
        11,
        "CONFIG, usage, debt and eight slots"
    );
    let origin = initial.rows[CONFIG].created;
    assert_eq!(initial.rows[CONFIG].value, bootstrap);
    let saved = initial.rows[SLOT].clone();
    assert_eq!(
        (saved.created, saved.modified, saved.version),
        (origin, origin, 1)
    );
    let counters: [u8; 16] = format::payload(SLOT, &saved.value)?.try_into()?;
    assert_eq!(counters[..8], 0_u64.to_be_bytes());

    // Positive cold bootstrap, then a mismatched acknowledgement profile
    // and a legacy initializer presented with the same already-claimed voters.
    let mut live = root.start(router(&config, "2"), START)?;
    assert!(live.terminate(START)?.status.success());
    let mismatch = refused(&mut router(&config, "3"))?;
    assert!(mismatch.contains("FORGE_MIRROR_ACKS"), "{mismatch}");
    let legacy = root.path().join("legacy.conf");
    refused(&mut init("quorum-init", &legacy, &voters, &roster))?;
    assert!(!legacy.exists());
    assert_eq!(cut(&voters)?, initial);

    let (deleted, reply) = fault(
        &voters,
        Compare::revision(SLOT, saved.modified),
        Op::delete(SLOT.to_vec()),
    )
    .await?;
    assert!(matches!(reply, ResponseOp::Deleted(body) if body.deleted == 1));
    let missing = cut(&voters)?;
    let mut expected = initial.rows;
    expected.remove(SLOT);
    assert_eq!(
        missing,
        Cut {
            revision: deleted,
            rows: expected.clone()
        }
    );
    refused(&mut router(&config, "2"))?;
    assert_eq!(cut(&voters)?, missing);

    let (created, reply) = fault(
        &voters,
        Compare::missing(SLOT),
        Op::put(SLOT.to_vec(), saved.value.clone()),
    )
    .await?;
    assert!(matches!(reply, ResponseOp::Written(_)));
    assert!(created > deleted && deleted > origin);
    expected.insert(
        SLOT.to_vec(),
        Row {
            created,
            modified: created,
            ..saved
        },
    );
    let recreated = cut(&voters)?;
    assert_eq!(
        recreated,
        Cut {
            revision: created,
            rows: expected
        }
    );
    assert_eq!(
        format::payload(SLOT, &recreated.rows[SLOT].value)?,
        counters.as_slice()
    );
    refused(&mut router(&config, "2"))?;
    assert_eq!(cut(&voters)?, recreated);

    // Check both the original path and an absent alternate path. A retry
    // must neither reseal the replacement nor adopt this namespace.
    refused(&mut init("quorum-init-striped", &config, &voters, &roster))?;
    let alternate = root.path().join("alternate-striped.conf");
    refused(&mut init(
        "quorum-init-striped",
        &alternate,
        &voters,
        &roster,
    ))?;
    assert!(!alternate.exists());
    assert_eq!(fs::read(&config)?, bootstrap);
    assert_eq!(cut(&voters)?, recreated);
    for mut owner in owners {
        assert!(owner.terminate(START)?.status.success());
    }
    voters.stop().await;
    Ok(())
}

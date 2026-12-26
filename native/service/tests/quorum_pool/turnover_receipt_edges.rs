//! Disposable Linux drill with three real voters. Set FORGE_TEST_ETCD and
//! FORGE_TEST_ETCDCTL to trusted absolute local paths before running the ignored test.

use super::{
    CAPTURE, Result, START, TestRoot, api, catalog::Catalog, process, refusal, rpc, service,
};
use prost::Message;
use rpc::{Blob, Client};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::Path, process::Command, time::Duration};
use tokio::time::timeout;
use tonic::{Request, client::Grpc, codegen::http::uri::PathAndQuery, transport::Endpoint};

const HOT: usize = 520;
const PAGE: usize = 48;
const ELIGIBLE: [usize; 10] = [1, 63, 64, 127, 128, 255, 256, 511, 512, 519];
const LATE_ONLY: [usize; 2] = [0, 518];
const COUNT: usize = HOT + 1;
const FAULT_TIMEOUT: Duration = Duration::from_secs(5);
type Revisions = BTreeMap<String, i64>;

fn operator(verb: &str) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2");
    command
}

fn run(command: &mut Command) -> Vec<u8> {
    let output = process::output(command, START, CAPTURE).expect("bounded operator command");
    assert!(output.status.success(), "{command:?}: {output:?}");
    output.stdout
}

fn status(config: &Path, ports: [u16; 3], actions: usize) -> Value {
    let report: Value =
        serde_json::from_slice(&run(operator("quorum-status").arg(config))).unwrap();
    assert_eq!(report["state"], "active");
    assert_eq!(report["generation"], 1);
    assert_eq!(report["acks"], 2);
    assert_eq!(report["groups"], json!([ports]));
    assert_eq!(report["objects"], COUNT);
    assert_eq!(report["actions"], actions);
    assert_eq!(report["repairs"], 0);
    report
}

fn fixture() -> Vec<Blob> {
    let mut hot = Vec::with_capacity(HOT);
    let mut terminal = None;
    for seed in 0..(1_u64 << 20) {
        let payload = seed.to_be_bytes();
        match Sha256::digest(payload)[0] {
            0x42 if hot.len() < HOT => hot.push(Blob::new(payload.to_vec())),
            0xff if terminal.is_none() => terminal = Some(Blob::new(payload.to_vec())),
            _ => {}
        }
        if hot.len() == HOT && terminal.is_some() {
            break;
        }
    }
    assert_eq!(hot.len(), HOT, "bounded search for a dense key prefix");
    hot.sort_unstable_by(|a, b| a.digest.hash.cmp(&b.digest.hash));
    hot.push(terminal.expect("bounded search for a terminal receipt"));
    assert!(
        hot.windows(2)
            .all(|pair| pair[0].digest.hash < pair[1].digest.hash)
    );
    assert!(
        hot[..HOT]
            .iter()
            .all(|blob| blob.digest.hash.starts_with("42"))
    );
    assert!(hot[HOT].digest.hash.starts_with("ff"));
    hot
}

fn inventory_page(config: &Path, cursor: &str) -> Value {
    serde_json::from_slice(&run(operator("quorum-inventory").arg(config).args([
        "receipts",
        &PAGE.to_string(),
        cursor,
    ])))
    .unwrap()
}

fn inventory(config: &Path, epoch: i64, blobs: &[Blob]) -> (i64, Revisions) {
    let mut cursor = "-".to_owned();
    let mut cut = None;
    let mut revisions = Revisions::new();
    for expected in blobs.chunks(PAGE) {
        let page = inventory_page(config, &cursor);
        assert_eq!(page["schema"], "forge-quorum-inventory-v1");
        assert_eq!(page["kind"], "receipts");
        assert_eq!(page["generation"], 1);
        assert_eq!(page["placement_revision"], epoch);
        let revision = page["revision"].as_i64().unwrap();
        assert!(revision >= epoch);
        assert_eq!(*cut.get_or_insert(revision), revision);
        let rows = page["entries"].as_array().unwrap();
        assert_eq!(rows.len(), expected.len());
        for (row, blob) in rows.iter().zip(expected) {
            assert_eq!(row["sha256"], blob.digest.hash);
            assert_eq!(row["size"], blob.digest.size_bytes.to_string());
            let created = row["mod_revision"].as_str().unwrap().parse().unwrap();
            assert!((1..epoch).contains(&created));
            assert!(
                revisions
                    .insert(blob.digest.hash.clone(), created)
                    .is_none()
            );
        }
        let remaining = blobs.len() - revisions.len();
        assert_eq!(page["remaining"], remaining);
        if remaining == 0 {
            assert!(page["next_cursor"].is_null());
        } else {
            let next = page["next_cursor"].as_str().unwrap();
            assert_ne!(next, cursor);
            cursor = next.to_owned();
        }
    }
    (cut.unwrap(), revisions)
}

fn select(config: &Path, limit: usize) -> Command {
    let mut command = operator("quorum-turnover");
    command.arg("candidates").arg(config).arg(limit.to_string());
    command
}

fn candidates(
    config: &Path,
    ports: [u16; 3],
    cut: (i64, i64),
    limit: usize,
    expected: impl Iterator<Item = Value>,
) {
    let report: Value = serde_json::from_slice(&run(&mut select(config, limit))).unwrap();
    assert_eq!(
        report,
        json!({
            "schema": "forge-quorum-turnover-candidates-v1",
            "revision": cut.1,
            "placement_revision": cut.0,
            "generation": 1,
            "entries": expected.take(limit).collect::<Vec<_>>(),
        })
    );
}

fn witness(blob: &Blob, created: &Revisions, ports: [u16; 3]) -> Value {
    json!({
        "sha256": blob.digest.hash,
        "size": blob.digest.size_bytes.to_string(),
        "created_revision": created[&blob.digest.hash].to_string(),
        "group": 0,
        "ports": ports,
    })
}

// Exact binary receipt keys include zero bytes and cannot be passed through
// etcdctl argv. Use the public etcd v3 Put RPC for one deliberate fault only.
#[derive(Clone, Message)]
struct Put {
    #[prost(bytes = "vec", tag = "1")]
    key: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    value: Vec<u8>,
}

#[derive(Clone, Message)]
struct PutReply {
    #[prost(message, optional, tag = "1")]
    header: Option<Header>,
}

#[derive(Clone, Message)]
struct Header {
    #[prost(int64, tag = "3")]
    revision: i64,
}

async fn corrupt_terminal(port: u16, blob: &Blob) -> Result<i64> {
    timeout(FAULT_TIMEOUT, async {
        let digest: [u8; 32] = Sha256::digest(&blob.bytes).into();
        let key = [
            b"/forge/v1/b/".as_slice(),
            &digest,
            &blob.digest.size_bytes.to_be_bytes(),
        ]
        .concat();
        let channel = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?
            .connect()
            .await?;
        let mut grpc = Grpc::new(channel)
            .max_encoding_message_size(1024)
            .max_decoding_message_size(1024);
        grpc.ready()
            .await
            .map_err(|error| format!("fault injection transport is unavailable: {error}"))?;
        let mut request = Request::new(Put {
            key,
            // Preserve the value length and row cardinality. Only the last
            // receipt's immutable version and authenticated content change.
            value: vec![0; 65],
        });
        request.set_timeout(FAULT_TIMEOUT);
        let reply: tonic::Response<PutReply> = grpc
            .unary(
                request,
                PathAndQuery::from_static("/etcdserverpb.KV/Put"),
                tonic_prost::ProstCodec::default(),
            )
            .await?;
        Ok(reply
            .into_inner()
            .header
            .expect("real voter put header")
            .revision)
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on disposable Linux"]
async fn receipt_selection_walks_dense_prefix_and_refuses_terminal_damage() -> Result<()> {
    timeout(Duration::from_secs(180), exercise()).await?
}

async fn exercise() -> Result<()> {
    let blobs = fixture();
    let root = TestRoot::new()?;
    let catalog = Catalog::start(&root).await;
    let config = &catalog.config;
    let ports = std::array::from_fn(|i| catalog.owners[i].ready.address.port());
    let mut router = root.start(
        {
            let mut command = operator("quorum-router");
            command.arg(config).arg("0");
            command
        },
        START,
    )?;
    let client = Client::connect(&router).await?;
    for batch in blobs.chunks(32) {
        client.put(&batch.iter().collect::<Vec<_>>()).await?;
    }

    // The action keys share the hot prefix too. Actions for the eligible
    // indices refer to a known protected receipt, leaving those indices free.
    for (i, blob) in blobs[..HOT].iter().enumerate() {
        let output = if ELIGIBLE.contains(&i) || LATE_ONLY.contains(&i) {
            &blobs[2]
        } else {
            blob
        };
        let action = api::ActionResult {
            stdout_digest: Some(output.digest.clone()),
            ..Default::default()
        };
        assert_eq!(client.update(&blob.digest, &action).await?, action);
    }
    let initial = status(config, ports, HOT);
    assert_eq!(
        run(operator("quorum-turnover")
            .arg("enable")
            .arg(config)
            .args(["1", &initial["revision"].as_i64().unwrap().to_string(),])),
        b"enabled\n"
    );
    let enabled = status(config, ports, HOT);
    let epoch = enabled["revision"].as_i64().unwrap();
    assert!(epoch > initial["revision"].as_i64().unwrap());
    assert_eq!(enabled["receipt_serial"], 1);
    assert_eq!(enabled["marked_receipts"], json!([]));
    let (cut, created) = inventory(config, epoch, &blobs);
    let mut before = ELIGIBLE.to_vec();
    before.extend(LATE_ONLY);
    before.push(HOT);
    before.sort_unstable();
    candidates(
        config,
        ports,
        (epoch, cut),
        16,
        before
            .into_iter()
            .map(|i| witness(&blobs[i], &created, ports)),
    );

    // The last action range protects the smallest receipt and two late
    // receipts. Comparing before and after proves this action changes selection.
    let late = api::ActionResult {
        stdout_digest: Some(blobs[LATE_ONLY[0]].digest.clone()),
        stderr_digest: Some(blobs[LATE_ONLY[1]].digest.clone()),
        output_files: vec![api::OutputFile {
            path: "terminal".into(),
            digest: Some(blobs[HOT].digest.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert_eq!(client.update(&blobs[HOT].digest, &late).await?, late);
    assert_eq!(client.action(&blobs[HOT].digest).await?, late);
    client
        .verify(&[&blobs[0], &blobs[518], &blobs[HOT]], &[])
        .await?;
    let after = status(config, ports, COUNT);
    assert_eq!(after["revision"], epoch);
    assert_eq!(after["receipt_serial"], 1);
    assert_eq!(after["marked_receipts"], json!([]));
    let healthy = inventory_page(config, "-");
    let final_cut = healthy["revision"].as_i64().unwrap();
    assert!(final_cut > cut);
    for limit in [1, 6, 16] {
        candidates(
            config,
            ports,
            (epoch, final_cut),
            limit,
            ELIGIBLE
                .into_iter()
                .map(|i| witness(&blobs[i], &created, ports)),
        );
    }
    assert_eq!(inventory_page(config, "-"), healthy);

    let bad_cut = corrupt_terminal(catalog.endpoints[0], &blobs[HOT]).await?;
    assert_eq!(
        bad_cut,
        final_cut + 1,
        "the fault must replace exactly one row"
    );
    let before_refusal = inventory_page(config, "-");
    assert_eq!(before_refusal["revision"], bad_cut);
    assert_eq!(before_refusal["entries"], healthy["entries"]);
    assert_eq!(before_refusal["remaining"], COUNT - PAGE);
    // Even --limit 1 must walk to the damaged receipt before printing anything.
    let error = refusal(&mut select(config, 1));
    assert!(error.contains("invalid inventory row"), "{error}");
    assert_eq!(status(config, ports, COUNT), after);
    assert_eq!(
        inventory_page(config, "-"),
        before_refusal,
        "refusal must not mutate the voter"
    );
    assert_eq!(
        client.action(&blobs[0].digest).await?.stdout_digest,
        Some(blobs[2].digest.clone())
    );

    drop(client);
    assert!(router.terminate(START)?.status.success());
    catalog.stop().await;
    Ok(())
}

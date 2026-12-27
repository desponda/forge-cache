//! Quiescent historical scan on a disposable three-voter Linux catalog.
//! Use the same local etcd and etcdctl binaries (with client-port /metrics),
//! filesystem and host for both runs. Leave 1 GiB free in TMPDIR and run
//! this test by itself.
//!
//! For the legacy run, use a separate checkout at `c5a905e1`. Copy this file
//! into its `native/service/tests/quorum_pool/` directory and add
//! `#[path = "turnover_trace.rs"] mod turnover_trace;` to that directory's
//! `turnover_actions.rs`. The legacy server keeps its original eight-row
//! scanner. The adaptive server uses the release 64-row compact scanner.
//!
//! Run from the selected checkout root, setting the mode on this command
//! only. Use `legacy` for the original scanner and `adaptive` for the release.
//!
//! ```sh
//! export FORGE_TEST_ETCD=/absolute/path/to/etcd
//! export FORGE_TEST_ETCDCTL=/absolute/path/to/etcdctl
//! FORGE_TEST_TURNOVER_TRACE=legacy cargo test --locked --offline -j 1 \
//!   --manifest-path native/service/Cargo.toml --test quorum_pool -- \
//!   --ignored --exact turnover_actions::turnover_trace::full_cheap_action_scan --nocapture
//! ```
//!
//! Alternate baseline/candidate order on fresh temporary volumes. Compare
//! successful JSON lines for each operation separately. `elapsed_us` includes
//! process startup and catalog RPCs. Txn counts exclude metric reads, fixture
//! fill and validation. This v3 measurement excludes the v4 wait.

use super::*;
use hyper::http::uri::PathAndQuery;
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tonic::{Request, Response, client::Grpc, transport::Endpoint};

const KEY_ROWS: u64 = ACTIONS / 256;
const BATCH: usize = 64;
const METRICS_LIMIT: u64 = 1 << 20;
const NON_ACTION_TXNS: u64 = 5;
const PREFIX: &[u8] = b"/forge/v1/a/";
const USAGE: &[u8] = b"/forge/v1/usage";

// The existing binary Put fixture cannot pass NUL through etcdctl argv.
// This is the public etcd v3 Txn/Put wire subset, used only on fresh voters.
#[derive(Clone, Message)]
struct Put {
    #[prost(bytes = "vec", tag = "1")]
    key: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    value: Vec<u8>,
}

#[derive(Clone, Message)]
struct PutOp {
    #[prost(message, optional, tag = "2")]
    put: Option<Put>,
}

#[derive(Clone, Message)]
struct Txn {
    #[prost(message, repeated, tag = "2")]
    success: Vec<PutOp>,
}

#[derive(Clone, Message)]
struct TxnReply {
    #[prost(bool, tag = "2")]
    applied: bool,
    #[prost(message, repeated, tag = "3")]
    responses: Vec<PutResponse>,
}

#[derive(Clone, Message)]
struct PutResponse {
    #[prost(message, optional, tag = "2")]
    put: Option<PutHeader>,
}

#[derive(Clone, Message)]
struct PutHeader {}

fn sealed(key: Vec<u8>, payload: &[u8]) -> PutOp {
    let mut hash = Sha256::new();
    hash.update(b"forge-catalog-record\0");
    hash.update([1]);
    hash.update((key.len() as u64).to_be_bytes());
    hash.update(&key);
    hash.update((payload.len() as u64).to_be_bytes());
    hash.update(payload);
    let digest: [u8; 32] = hash.finalize().into();
    let value = [&[1][..], &digest, payload].concat();
    PutOp {
        put: Some(Put { key, value }),
    }
}

fn action_key(index: u64) -> Vec<u8> {
    let mut digest = [0; 32];
    digest[0] = u8::try_from(index / KEY_ROWS).unwrap();
    digest[24..].copy_from_slice(&index.to_be_bytes());
    [PREFIX, &digest, &8u64.to_be_bytes()].concat()
}

async fn prefill(port: u16, terminal: &api::ActionResult) -> Result<u64> {
    let cheap = api::ActionResult {
        exit_code: 1,
        ..Default::default()
    }
    .encode_to_vec();
    let terminal = terminal.encode_to_vec();
    let charged = (ACTIONS - 1) * cheap.len() as u64 + terminal.len() as u64;
    assert_eq!(charged, 32_836);

    // No router remains open during the fill. Maintain one bounded queue and
    // set sealed usage in the same transaction as the final action batch.
    let channel = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?
        .connect_timeout(CALL)
        .connect()
        .await?;
    let mut grpc = Grpc::new(channel)
        .max_encoding_message_size(16 << 10)
        .max_decoding_message_size(16 << 10);
    for start in (0..ACTIONS).step_by(BATCH) {
        let end = start + BATCH as u64;
        let mut success: Vec<_> = (start..end)
            .map(|index| {
                let payload = if index == ACTIONS - 1 {
                    &terminal
                } else {
                    &cheap
                };
                sealed(action_key(index), payload)
            })
            .collect();
        if end == ACTIONS {
            let usage = [2u64, ACTIONS, charged].map(u64::to_be_bytes).concat();
            success.push(sealed(USAGE.to_vec(), &usage));
        }
        let count = success.len();
        let reply: Response<TxnReply> = tokio::time::timeout(CALL, async {
            grpc.ready().await.map_err(|error| {
                Status::unavailable(format!("fixture voter not ready: {error}"))
            })?;
            let mut request = Request::new(Txn { success });
            request.set_timeout(CALL);
            grpc.unary(
                request,
                PathAndQuery::from_static("/etcdserverpb.KV/Txn"),
                tonic_prost::ProstCodec::default(),
            )
            .await
        })
        .await??;
        let reply = reply.into_inner();
        assert!(reply.applied && reply.responses.len() == count);
        assert!(
            reply
                .responses
                .iter()
                .all(|response| response.put.is_some())
        );
    }
    Ok(charged)
}

fn txn_ok(metrics: &str) -> Result<u64> {
    if !metrics
        .lines()
        .any(|line| line == "# TYPE grpc_server_handled_total counter")
    {
        return Err("voter metrics lack grpc_server_handled_total".into());
    }
    let mut count = None;
    let wanted = [
        "grpc_type=\"unary\"",
        "grpc_service=\"etcdserverpb.KV\"",
        "grpc_method=\"Txn\"",
        "grpc_code=\"OK\"",
    ];
    for line in metrics.lines() {
        let Some(line) = line.strip_prefix("grpc_server_handled_total{") else {
            continue;
        };
        let (labels, value) = line.split_once("} ").ok_or("invalid etcd RPC metric")?;
        if wanted
            .iter()
            .all(|label| labels.split(',').any(|part| part == *label))
            && count.replace(value.parse::<u64>()?).is_some()
        {
            return Err("duplicate successful voter Txn series".into());
        }
    }
    // A voter with no successful Txn may omit that series.
    Ok(count.unwrap_or(0))
}

#[test]
fn voter_metric_counts_only_successful_kv_transactions() -> Result<()> {
    let metrics = concat!(
        "# TYPE grpc_server_handled_total counter\n",
        "grpc_server_handled_total{grpc_code=\"OK\",grpc_method=\"Txn\",",
        "grpc_service=\"etcdserverpb.KV\",grpc_type=\"unary\"} 32\n",
        "grpc_server_handled_total{grpc_code=\"Unavailable\",grpc_method=\"Txn\",",
        "grpc_service=\"etcdserverpb.KV\",grpc_type=\"unary\"} 1\n",
        "grpc_server_handled_total{grpc_code=\"OK\",grpc_method=\"Range\",",
        "grpc_service=\"etcdserverpb.KV\",grpc_type=\"unary\"} 5\n",
    );
    assert_eq!(txn_ok(metrics)?, 32);
    assert!(txn_ok(&format!("{metrics}{metrics}")).is_err());
    assert!(txn_ok("").is_err());
    Ok(())
}

async fn counters(endpoints: [u16; 3]) -> Result<[u64; 3]> {
    let mut counts = [0; 3];
    for (port, count) in endpoints.into_iter().zip(&mut counts) {
        *count = tokio::time::timeout(CALL, async {
            let mut socket = tokio::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await?;
            // HTTP/1.0 avoids chunked transfer framing.
            socket
                .write_all(b"GET /metrics HTTP/1.0\r\nConnection: close\r\n\r\n")
                .await?;
            let mut reply = String::new();
            socket
                .take(METRICS_LIMIT + 1)
                .read_to_string(&mut reply)
                .await?;
            assert!(
                reply.len() as u64 <= METRICS_LIMIT,
                "voter metrics too large"
            );
            let (head, body) = reply
                .split_once("\r\n\r\n")
                .ok_or("invalid metrics response")?;
            assert!(
                head.starts_with("HTTP/1.0 200 ") || head.starts_with("HTTP/1.1 200 "),
                "{head}"
            );
            txn_ok(body)
        })
        .await??;
    }
    Ok(counts)
}

struct Scan {
    elapsed_us: u128,
    txn_ok: [u64; 3],
    action_pages: u64,
}

async fn scan(
    endpoints: [u16; 3],
    command: &mut Command,
    expected_pages: u64,
) -> Result<(Output, Scan)> {
    let before = counters(endpoints).await?;
    let start = Instant::now();
    let output = process::output(command, SCAN_LIMIT, CAPTURE)?;
    let elapsed_us = start.elapsed().as_micros();
    let after = counters(endpoints).await?;
    let txn_ok = std::array::from_fn(|i| after[i].checked_sub(before[i]).expect("voter restarted"));
    let action_pages = txn_ok
        .iter()
        .sum::<u64>()
        .checked_sub(NON_ACTION_TXNS)
        .ok_or("voter counters omitted historical action pages")?;
    // Each of the 256 first-byte prefixes has exactly 64 rows. Legacy
    // uses eight pages per prefix. Adaptive uses sixteen 64-row pages
    // in each of sixteen contiguous ranges.
    assert_eq!(action_pages, expected_pages, "{txn_ok:?}, {output:?}");
    Ok((
        output,
        Scan {
            elapsed_us,
            txn_ok,
            action_pages,
        },
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires explicit opt-in and three disposable local etcd voters"]
async fn full_cheap_action_scan() -> Result<()> {
    let expected_pages = match std::env::var("FORGE_TEST_TURNOVER_TRACE").as_deref() {
        Ok("legacy") => 2048,
        Ok("adaptive") => 256,
        _ => return Err("set FORGE_TEST_TURNOVER_TRACE to legacy or adaptive".into()),
    };
    tokio::time::timeout(BUDGET, exercise(expected_pages)).await?
}

async fn exercise(expected_pages: u64) -> Result<()> {
    let root = TestRoot::new()?;
    let catalog = catalog::Catalog::start_for_pressure(&root).await;
    let ports = std::array::from_fn(|i| catalog.owners[i].ready.address.port());
    let [voter, ..] = catalog.endpoints;
    let config = &catalog.config;
    let open = || {
        let mut command = operator("quorum-router");
        command.arg(config).arg("0");
        root.start(command, START)
    };
    let mut router = open()?;
    let protected = Blob::new(b"referenced only by the final historical action".to_vec());
    let orphan = Blob::new(b"unreferenced historical scan target".to_vec());
    Client::connect(&router)
        .await?
        .put(&[&protected, &orphan])
        .await?;
    assert!(router.terminate(START)?.status.success());

    let action = api::ActionResult {
        stdout_digest: Some(protected.digest.clone()),
        ..Default::default()
    };
    let charged = prefill(voter, &action).await?;
    let base = revision(&status(config, ports, 2)?);
    let orphan_created = initial_receipt(config, base, &orphan)?;
    let protected_created = initial_receipt(config, base, &protected)?;
    assert_eq!(
        command_line(&mut turnover(config, "enable", base), START)?,
        b"enabled\n"
    );
    let enabled = revision(&status(config, ports, 2)?);
    let cut = action_cut(voter, 2, charged)?;
    for peer in catalog.endpoints.into_iter().skip(1) {
        assert_eq!(action_cut(peer, 2, charged)?, cut);
    }

    // Cold CONFIG mismatch + retry, receipt page, empty repair page, final
    // CONFIG fence. No serving router can contribute background Txns.
    let (selection, select) = scan(
        catalog.endpoints,
        operator("quorum-turnover")
            .arg("candidates")
            .arg(config)
            .arg("16"),
        expected_pages,
    )
    .await?;
    assert!(
        selection.status.success() && selection.stderr.is_empty(),
        "{selection:?}"
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&selection.stdout)?,
        json!({
            "schema": "forge-quorum-turnover-candidates-v1",
            "revision": cut,
            "placement_revision": enabled,
            "generation": 1,
            "entries": [{
                "sha256": orphan.digest.hash,
                "size": orphan.digest.size_bytes.to_string(),
                "created_revision": orphan_created.to_string(),
                "group": 0,
                "ports": ports,
            }]
        })
    );
    assert_eq!(action_cut(voter, 2, charged)?, cut);

    assert_eq!(
        command_line(
            &mut mark(config, enabled, &protected.digest, protected_created),
            START
        )?,
        b"marked=1\n"
    );
    let protected_mark = status(config, ports, 2)?;
    let marked_cut = action_cut(voter, 2, charged)?;
    let refused = process::output(
        &mut turnover(config, "retire", revision(&protected_mark)),
        SCAN_LIMIT,
        CAPTURE,
    )?;
    assert_eq!(refused.status.code(), Some(1), "{refused:?}");
    assert!(refused.stdout.is_empty(), "{refused:?}");
    assert!(
        std::str::from_utf8(&refused.stderr)?.contains("receipt is referenced by a stored action")
    );
    assert_eq!(status(config, ports, 2)?, protected_mark);
    assert_eq!(action_cut(voter, 2, charged)?, marked_cut);
    assert_eq!(
        command_line(
            &mut turnover(config, "cancel", revision(&protected_mark)),
            START
        )?,
        b"cancelled\n"
    );

    let unmarked = revision(&status(config, ports, 2)?);
    assert_eq!(
        command_line(
            &mut mark(config, unmarked, &orphan.digest, orphan_created),
            START,
        )?,
        b"marked=1\n"
    );
    let marked = revision(&status(config, ports, 2)?);
    // Cold CONFIG mismatch + retry, marked cohort snapshot, current usage
    // snapshot before debit, atomic removal.
    let (retirement, retire) = scan(
        catalog.endpoints,
        &mut turnover(config, "retire", marked),
        expected_pages,
    )
    .await?;
    assert!(
        retirement.status.success() && retirement.stderr.is_empty(),
        "{retirement:?}"
    );
    assert_eq!(retirement.stdout, b"retired=1\n");
    let final_status = status(config, ports, 1)?;
    assert!(revision(&final_status) > marked);
    assert_eq!(final_status["marked_receipts"], json!([]));
    let final_cut = action_cut(voter, 1, charged)?;
    let inventory: Value = serde_json::from_slice(&command_line(
        operator("quorum-inventory")
            .arg(config)
            .args(["receipts", "2", "-"]),
        START,
    )?)?;
    assert_eq!(inventory["revision"], final_cut);
    assert_eq!(inventory["placement_revision"], revision(&final_status));
    assert_eq!(inventory["remaining"], 0);
    assert_eq!(
        inventory["entries"],
        json!([{
            "sha256": protected.digest.hash,
            "size": protected.digest.size_bytes.to_string(),
            "mod_revision": protected_created.to_string(),
        }])
    );

    let mut router = open()?;
    let client = Client::connect(&router).await?;
    let last = ACTIONS - 1;
    let last_digest = api::Digest {
        hash: format!("{:02x}{last:062x}", last / KEY_ROWS),
        size_bytes: 8,
    };
    assert_eq!(client.action(&last_digest).await?, action);
    client.read(&[&protected], &[&orphan]).await?;
    for owner in &catalog.owners {
        Client::connect(owner)
            .await?
            .read(&[&protected, &orphan], &[])
            .await?;
    }
    assert!(router.terminate(START)?.status.success());
    catalog.stop().await;

    for (operation, sample) in [("candidates", select), ("retire", retire)] {
        println!(
            "{}",
            json!({
                "schema": "forge-turnover-action-scan-v1",
                "operation": operation,
                "actions": ACTIONS,
                "charged_bytes": charged,
                "voter_txn_ok": sample.txn_ok,
                "non_action_txns": NON_ACTION_TXNS,
                "action_pages": sample.action_pages,
                "elapsed_us": sample.elapsed_us,
            })
        );
    }
    Ok(())
}

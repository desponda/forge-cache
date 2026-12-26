//! A real catalog, two independent writers, and one retired receipt incarnation.
use super::{
    CALL, CAPTURE, LivePool, Result, START, catalog::Catalog, child::until, connect, process,
    refusal, rpc, service, wire::google::bytestream as bs,
};
use crate::support::{Service, TestRoot};
use rpc::{Blob, Client};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeMap,
    env, fs,
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
    path::Path,
    process::Command,
    time::Duration,
};
use tonic::{Code, Request, transport::Channel};

const CONFIG: &str = "/forge/v1/config";
const USAGE: &str = "/forge/v1/usage";
const RECEIPTS: &str = "/forge/v1/b/";
const TICKETS: &str = "/forge/v1/d/";

// etcdctl's JSON carries binary keys in standard base64; compare complete
// encoded keys, including the big-endian size, to avoid a hash-only oracle.
fn encoded(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut result = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for part in bytes.chunks(3) {
        let [first, second, third] =
            std::array::from_fn(|i| usize::from(part.get(i).copied().unwrap_or_default()));
        result.push(char::from(ALPHABET[first >> 2]));
        result.push(char::from(ALPHABET[(first & 3) << 4 | second >> 4]));
        result.push(if part.len() > 1 {
            char::from(ALPHABET[(second & 15) << 2 | third >> 6])
        } else {
            '='
        });
        result.push(if part.len() == 3 {
            char::from(ALPHABET[third & 63])
        } else {
            '='
        });
    }
    result
}

fn key(prefix: &str, blob: &Blob) -> String {
    let hash = Sha256::digest(&blob.bytes);
    let size = (blob.bytes.len() as u64).to_be_bytes();
    encoded(&[prefix.as_bytes(), &hash[..], &size].concat())
}

#[derive(Debug, PartialEq, Eq)]
struct Ledger {
    cut: i64,
    rows: BTreeMap<String, Value>,
}

fn ledger(catalog: &Catalog) -> Ledger {
    let command = &mut Command::new(env::var_os("FORGE_TEST_ETCDCTL").expect("local etcdctl"));
    command.env_clear().args([
        &format!("--endpoints=http://127.0.0.1:{}", catalog.endpoints[0]),
        "--dial-timeout=1s",
        "--command-timeout=3s",
        "--write-out=json",
        "get",
        "/forge/v1/",
        "--prefix",
        "--limit=32",
    ]);
    let output = process::output(command, Duration::from_secs(4), CAPTURE)
        .expect("bounded ledger read through real etcd");
    assert!(output.status.success(), "{output:?}");
    let page: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!page["more"].as_bool().unwrap_or_default(), "{page}");
    let cut = page["header"]["revision"].as_i64().unwrap();
    assert!(cut > 0);
    let kvs = page["kvs"].as_array().unwrap();
    let rows: BTreeMap<_, _> = kvs
        .iter()
        .map(|row| (row["key"].as_str().unwrap().to_owned(), row.clone()))
        .collect();
    assert_eq!(rows.len(), kvs.len(), "duplicate ledger row");
    Ledger { cut, rows }
}

fn operator(verb: &str, config: &Path) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2").arg(config);
    command
}

fn turnover(config: &Path, operation: &str, generation: u64, revision: i64) -> Command {
    let mut command = service("quorum-turnover");
    command
        .env("FORGE_MIRROR_ACKS", "2")
        .arg(operation)
        .arg(config)
        .args([generation.to_string(), revision.to_string()]);
    command
}

fn mark(config: &Path, generation: u64, revision: i64, blob: &Blob, created: i64) -> Command {
    let mut command = turnover(config, "mark", generation, revision);
    command.args([
        blob.digest.hash.clone(),
        blob.digest.size_bytes.to_string(),
        created.to_string(),
    ]);
    command
}

fn success(command: &mut Command) -> Vec<u8> {
    let output = process::output(command, START, CAPTURE).expect("bounded successful command");
    assert!(output.status.success(), "{command:?}: {output:?}");
    output.stdout
}

fn read_status(config: &Path) -> Value {
    serde_json::from_slice(&success(&mut operator("quorum-status", config))).unwrap()
}

fn placement(report: &Value, ports: [u16; 3], objects: u64, repairs: u64) -> i64 {
    assert_eq!(report["state"], "active", "{report}");
    assert_eq!(report["generation"], 1, "{report}");
    assert_eq!(report["groups"], json!([ports]), "{report}");
    assert_eq!(report["objects"], objects, "{report}");
    assert_eq!(report["actions"], 0, "{report}");
    assert_eq!(report["repairs"], repairs, "{report}");
    assert_eq!(report["acks"], 2, "{report}");
    report["revision"].as_i64().filter(|rev| *rev > 0).unwrap()
}

fn inventory(config: &Path, blob: &Blob, count: usize, revision: i64) -> Option<i64> {
    let page: Value = serde_json::from_slice(&success(
        operator("quorum-inventory", config).args(["receipts", "16", "-"]),
    ))
    .unwrap();
    assert_eq!(page["schema"], "forge-quorum-inventory-v1");
    assert_eq!(page["kind"], "receipts");
    assert_eq!(page["placement_revision"], revision);
    assert_eq!(page["remaining"], 0);
    assert!(page["next_cursor"].is_null());
    let rows = page["entries"].as_array().unwrap();
    assert_eq!(rows.len(), count);
    let expected_size = blob.digest.size_bytes.to_string();
    rows.iter()
        .find(|row| row["sha256"] == blob.digest.hash && row["size"] == expected_size)
        .map(|row| row["mod_revision"].as_str().unwrap().parse().unwrap())
}

fn created(snapshot: &Ledger, key: &str) -> i64 {
    let row = &snapshot.rows[key];
    let created = row["create_revision"].as_i64().filter(|n| *n > 0).unwrap();
    assert_eq!(row["mod_revision"], created);
    assert_eq!(row["version"], 1);
    assert!(created <= snapshot.cut);
    created
}

fn refuses_without_change(catalog: &Catalog, command: &mut Command) {
    let prior = ledger(catalog);
    let error = refusal(command);
    assert!(!error.is_empty() && !error.contains("usage:"), "{error}");
    assert_eq!(ledger(catalog), prior, "refusal mutated the catalog");
}

async fn blocked(client: &Client, blob: &Blob) {
    let error = client
        .write(blob)
        .await
        .expect_err("marked receipt was accepted as a successful upload");
    assert_eq!(error.code(), Code::FailedPrecondition, "{error}");
}

async fn pool_read(channel: &Channel, blob: &Blob, present: bool) -> Result<()> {
    let mut client = bs::byte_stream_client::ByteStreamClient::new(channel.clone());
    let mut request = Request::new(bs::ReadRequest {
        resource_name: format!("blobs/{}/{}", blob.digest.hash, blob.digest.size_bytes),
        ..Default::default()
    });
    request.set_timeout(CALL);
    tokio::time::timeout(CALL, async {
        let reply = client.read(request).await;
        if !present {
            return match reply {
                Err(error) => rpc::expect_code::<()>(Err(error), Code::NotFound),
                Ok(reply) => rpc::expect_code(reply.into_inner().message().await, Code::NotFound),
            };
        }
        let mut bytes = blob.bytes.as_slice();
        let mut body = reply?.into_inner();
        while let Some(frame) = body.message().await? {
            assert!(!frame.data.is_empty());
            bytes = bytes
                .strip_prefix(frame.data.as_ref())
                .expect("exact routed stream data");
        }
        assert!(bytes.is_empty(), "short routed stream");
        Ok(())
    })
    .await?
}

async fn pool_write(channel: &Channel, blob: &Blob) -> std::result::Result<i64, tonic::Status> {
    let mut client = bs::byte_stream_client::ByteStreamClient::new(channel.clone());
    let mut request = Request::new(tokio_stream::iter([bs::WriteRequest {
        resource_name: blob.upload_name("mark-reopen"),
        data: blob.bytes.clone(),
        finish_write: true,
        ..Default::default()
    }]));
    request.set_timeout(CALL);
    let reply = rpc::rpc_deadline(CALL, client.write(request)).await?;
    Ok(reply.into_inner().committed_size)
}

fn stop(owner: &mut Service) {
    let output = owner.terminate(START).expect("bounded strict owner stop");
    assert!(output.status.success(), "{output:?}");
}

fn reopen(root: &TestRoot, slot: usize, port: u16) -> Service {
    let dir = root.path().join(format!("owner-{slot}"));
    root.start(
        {
            let mut command = root.owner(&dir, port);
            command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
            command
        },
        START,
    )
    .expect("reopen original owner files on their original port")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn turnover_recovers_a_committed_mark_and_republishes_only_after_owner_acks() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(150), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = Catalog::start(&root).await;
    let config = catalog.config.clone();
    let bootstrap = fs::read(&config)?;
    let ports = std::array::from_fn(|slot| catalog.owners[slot].ready.address.port());
    let reserved = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let SocketAddr::V4(address) = reserved.local_addr()? else {
        unreachable!("IPv4 loopback")
    };
    drop(reserved);
    let pool = LivePool::start(&root.store("turnover-before")?, &config, address).await;
    let writer = root.start(
        {
            let mut command = operator("quorum-router", &config);
            command.arg("0").env("FORGE_FRONTEND_RAM_BYTES", "1048576");
            command
        },
        START,
    )?;
    let other = Client::connect(&writer).await?;
    let first = connect(address).await?;
    let target = Blob::new(b"exact retired fixture bytes to be republished".to_vec());
    let sibling = Blob::new(b"unrelated published bytes that must survive".to_vec());
    let degraded = Blob::new(b"unrelated degraded write whose ticket must survive".to_vec());
    let target_row = key(RECEIPTS, &target);
    let sibling_row = key(RECEIPTS, &sibling);
    let debt_row = key(TICKETS, &degraded);
    let target_ticket = key(TICKETS, &target);
    let config_key = encoded(CONFIG.as_bytes());
    let usage_key = encoded(USAGE.as_bytes());

    other.put(&[&target, &sibling]).await?;
    pool_read(&first, &target, true).await?;
    other.verify(&[&target, &sibling], &[]).await?;
    let initial = ledger(&catalog);
    let original_created = created(&initial, &target_row);
    let base = placement(&read_status(&config), ports, 2, 0);
    assert_eq!(inventory(&config, &target, 2, base), Some(original_created));
    success(&mut turnover(&config, "enable", 1, base));
    let enabled = placement(&read_status(&config), ports, 2, 0);
    assert!(enabled > base);
    refuses_without_change(&catalog, &mut turnover(&config, "enable", 1, enabled));

    success(&mut mark(&config, 1, enabled, &target, original_created));
    let marked = placement(&read_status(&config), ports, 2, 0);
    assert!(marked > enabled);
    let durable = ledger(&catalog);
    assert_eq!(durable.rows[&target_row], initial.rows[&target_row]);
    assert_eq!(durable.rows[&sibling_row], initial.rows[&sibling_row]);
    assert_eq!(durable.rows[&usage_key], initial.rows[&usage_key]);
    other.verify(&[&target, &sibling], &[]).await?;
    pool_read(&first, &target, true).await?;
    blocked(&other, &target).await;

    // Interrupt the serving processes with the committed mark still pending.
    // Use the same bootstrap and socket address for a new listening pool.
    drop(first);
    pool.process.kill().await;
    drop(pool);
    drop(
        until(START, "old pool listener release", || {
            TcpListener::bind(address).ok()
        })
        .await,
    );
    let reopened = LivePool::start(&root.store("turnover-after")?, &config, address).await;
    let connection = connect(address).await?;
    assert_eq!(ledger(&catalog), durable, "strict reopen changed the mark");
    assert_eq!(placement(&read_status(&config), ports, 2, 0), marked);
    pool_read(&connection, &target, true).await?;
    rpc::expect_code(
        pool_write(&connection, &target).await,
        Code::FailedPrecondition,
    )?;
    blocked(&other, &target).await;
    refuses_without_change(&catalog, &mut turnover(&config, "retire", 1, enabled));
    refuses_without_change(&catalog, &mut turnover(&config, "retire", 2, marked));

    // Keep the original owner stopped through retirement and republication.
    // Its absence prevents the worker from paying down the unrelated ticket.
    stop(&mut catalog.owners[0]);
    assert_eq!(other.write(&degraded).await?, degraded.digest.size_bytes);
    let prior = ledger(&catalog);
    assert!(prior.rows.contains_key(&debt_row));
    assert!(!prior.rows.contains_key(&target_ticket));
    assert_eq!(placement(&read_status(&config), ports, 3, 1), marked);
    success(&mut turnover(&config, "retire", 1, marked));
    let removed = placement(&read_status(&config), ports, 2, 1);
    assert!(removed > marked);
    assert_eq!(inventory(&config, &target, 2, removed), None);
    let retired = ledger(&catalog);
    let mut expected = prior.rows;
    assert!(expected.remove(&target_row).is_some());
    for changed in [&config_key, &usage_key] {
        let old = expected
            .insert(changed.clone(), retired.rows[changed].clone())
            .unwrap();
        assert_ne!(old, retired.rows[changed]);
        assert_eq!(retired.rows[changed]["mod_revision"], removed);
    }
    assert_eq!(
        retired.rows, expected,
        "retirement changed an unrelated row"
    );
    other.read(&[&sibling, &degraded], &[&target]).await?;
    pool_read(&connection, &target, false).await?;
    refuses_without_change(&catalog, &mut turnover(&config, "retire", 1, marked));

    // Withdrawal leaves physical data intact. With only one of the old
    // holders reachable, a new publication still cannot borrow the old ACKs.
    for owner in &catalog.owners[1..] {
        Client::connect(owner)
            .await?
            .verify(&[&target, &sibling, &degraded], &[])
            .await?;
    }
    stop(&mut catalog.owners[2]);
    for port in [ports[0], ports[2]] {
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        let error = TcpStream::connect_timeout(&addr, Duration::from_secs(1)).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionRefused);
    }
    rpc::expect_code(other.write(&target).await, Code::Unavailable)?;
    assert_eq!(
        ledger(&catalog),
        retired,
        "one owner ACK republished a receipt"
    );

    // Simulate the later offline purge on the two disposable volumes. The
    // successful publication must now produce new bytes at both destinations.
    stop(&mut catalog.owners[1]);
    for (slot, &port) in ports.iter().enumerate().skip(1) {
        let command = &mut service("maintenance");
        command
            .arg("evict")
            .arg(root.path().join(format!("owner-{slot}")))
            .arg(&target.digest.hash);
        let output = success(command);
        assert!(
            output.starts_with(b"evicted=1 invalidations=0 "),
            "{output:?}"
        );
        catalog.owners[slot] = reopen(&root, slot, port);
        let direct = Client::connect(&catalog.owners[slot]).await?;
        direct.verify(&[&sibling, &degraded], &[&target]).await?;
    }
    assert_eq!(
        ledger(&catalog),
        retired,
        "offline fixture purge changed metadata"
    );
    assert!(
        TcpStream::connect_timeout(
            &SocketAddr::from(([127, 0, 0, 1], ports[0])),
            Duration::from_secs(1),
        )
        .is_err(),
        "third owner unexpectedly reachable"
    );
    assert_eq!(
        pool_write(&connection, &target).await?,
        target.digest.size_bytes
    );
    for owner in &catalog.owners[1..] {
        Client::connect(owner)
            .await?
            .verify(&[&target, &sibling, &degraded], &[])
            .await?;
    }
    let published = ledger(&catalog);
    let new_created = created(&published, &target_row);
    assert!(new_created > removed && new_created > original_created);
    assert_eq!(
        published.rows[&target_ticket]["create_revision"],
        new_created
    );
    assert_eq!(published.rows[&debt_row], retired.rows[&debt_row]);
    assert_eq!(published.rows[&sibling_row], retired.rows[&sibling_row]);
    assert_eq!(placement(&read_status(&config), ports, 3, 2), removed);
    assert_eq!(inventory(&config, &target, 3, removed), Some(new_created));
    pool_read(&connection, &target, true).await?;
    other.read(&[&target, &sibling, &degraded], &[]).await?;

    catalog.owners[0] = reopen(&root, 0, ports[0]);
    until(START, "both repair tickets to retire", || {
        let report = read_status(&config);
        (report["repairs"] == 0).then_some(report)
    })
    .await;
    let recovered = ledger(&catalog);
    assert_eq!(created(&recovered, &target_row), new_created);
    assert!(!recovered.rows.contains_key(&target_ticket));
    assert!(!recovered.rows.contains_key(&debt_row));
    for owner in &catalog.owners {
        Client::connect(owner)
            .await?
            .verify(&[&target, &sibling, &degraded], &[])
            .await?;
    }
    // Once the new incarnation's repair ticket is gone, its old selector
    // must still fail. A fresh selector for that same key/size must work.
    assert_eq!(placement(&read_status(&config), ports, 3, 0), removed);
    refuses_without_change(
        &catalog,
        &mut mark(&config, 1, removed, &target, original_created),
    );
    success(&mut mark(&config, 1, removed, &target, new_created));
    let marked_again = placement(&read_status(&config), ports, 3, 0);
    assert!(marked_again > removed);
    success(&mut turnover(&config, "cancel", 1, marked_again));
    let cancelled = placement(&read_status(&config), ports, 3, 0);
    assert!(cancelled > marked_again);
    assert_eq!(inventory(&config, &target, 3, cancelled), Some(new_created));
    other.read(&[&target, &sibling, &degraded], &[]).await?;
    assert_eq!(fs::read(&config)?, bootstrap);
    drop((connection, other));
    reopened.process.stop().await;
    drop(reopened);
    let mut writer = writer;
    stop(&mut writer);
    catalog.stop().await;
    Ok(())
}

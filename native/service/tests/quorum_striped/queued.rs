//! Exercise striped accounting through the router's backlogged singleton path.

use super::{
    CAPTURE, CONFIG, DEBT, Result, START, USAGE, format, gate, positive, process, service, stop,
    triple,
    voters::Voters,
    wire_client::{Blob, Client},
};
use crate::{Service, TestRoot};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    process::Command,
    sync::Arc,
    time::Duration,
};
use tokio::{
    task::JoinSet,
    time::{sleep, timeout},
};
use tonic::Code;

const RECEIPT: &[u8] = b"/forge/v1/b/";
const TICKET: &[u8] = b"/forge/v1/d/";
// The public router admits eight unary RPCs. Three occupy writer seats.
const GROUP: usize = 5;

#[derive(Debug, PartialEq, Eq)]
struct Row {
    created: i64,
    modified: i64,
    version: i64,
    value: Vec<u8>,
}

type Rows = BTreeMap<Vec<u8>, Row>;

fn snapshot(voters: &Voters) -> Result<Rows> {
    let ports = voters.ports();
    let first = ports.split(',').next().unwrap();
    let ctl = std::env::var_os("FORGE_TEST_ETCDCTL").expect("trusted etcdctl");
    let bytes = process::run_with_limit(
        Command::new(ctl).env_clear().args([
            &format!("--endpoints=http://127.0.0.1:{first}"),
            "--dial-timeout=500ms",
            "--command-timeout=1500ms",
            "--write-out=json",
            "get",
            "/forge/v1/",
            "--prefix",
            "--consistency=l",
            "--limit=48",
        ]),
        Duration::from_secs(3),
        CAPTURE,
    )?;
    let page: Value = serde_json::from_slice(&bytes)?;
    let head = positive(&page["header"]["revision"]);
    let entries = page["kvs"].as_array().unwrap();
    assert!(entries.len() < 48 && (page["more"].is_null() || page["more"] == false));
    assert_eq!(page["count"], entries.len());
    let mut rows = Rows::new();
    for entry in entries {
        let key = format::base64(entry["key"].as_str().unwrap(), 64)?;
        let row = Row {
            created: positive(&entry["create_revision"]),
            modified: positive(&entry["mod_revision"]),
            version: positive(&entry["version"]),
            value: format::base64(entry["value"].as_str().unwrap(), super::MAX_CONFIG)?,
        };
        assert!(row.created <= row.modified && row.modified <= head);
        assert_eq!(entry["lease"].as_i64().unwrap_or(0), 0);
        assert!(rows.insert(key, row).is_none(), "duplicate catalog key");
    }
    Ok(rows)
}

fn debt(rows: &Rows) -> Result<u64> {
    Ok(u64::from_be_bytes(
        format::payload(DEBT, &rows[DEBT].value)?.try_into()?,
    ))
}

fn blob(lane: usize, id: usize) -> Arc<Blob> {
    (0..256)
        .find_map(|nonce| {
            let bytes = format!("queued stripe witness {lane} {id} {nonce}");
            (usize::from(Sha256::digest(bytes.as_bytes())[0] & 7) == lane)
                .then(|| Arc::new(Blob::new(bytes.as_bytes())))
        })
        .expect("fixture covers the stripe")
}

fn key(prefix: &[u8], blob: &Blob) -> Vec<u8> {
    [
        prefix,
        &Sha256::digest(&blob.data)[..],
        &(blob.data.len() as u64).to_be_bytes(),
    ]
    .concat()
}

fn stripes(rows: &Rows, blobs: &[&Blob]) -> Result<[u64; 8]> {
    let mut counts = [0; 8];
    for blob in blobs {
        counts[usize::from(Sha256::digest(&blob.data)[0] & 7)] += 1;
    }
    let mut limits = [0; 8];
    for (lane, count) in counts.into_iter().enumerate() {
        let key = format!("/forge/v1/slots/{lane}");
        let payload = format::payload(key.as_bytes(), &rows[key.as_bytes()].value)?;
        let ([used, limit], []) = payload.as_chunks::<8>() else {
            panic!("invalid stripe payload");
        };
        assert_eq!(u64::from_be_bytes(*used), count, "stripe {lane}");
        limits[lane] = u64::from_be_bytes(*limit);
        assert!(limits[lane] > 0 && limits[lane] >= count);
    }
    Ok(limits)
}

fn status(config: &Path, objects: usize, repairs: usize) -> Result<()> {
    let bytes = process::run_with_limit(service("quorum-status", "2").arg(config), START, CAPTURE)?;
    let status: Value = serde_json::from_slice(&bytes)?;
    assert_eq!(status["state"], "active");
    assert_eq!(status["acks"], 2);
    assert_eq!(status["objects"], objects);
    assert_eq!(status["actions"], 0);
    assert_eq!(status["repairs"], repairs);
    Ok(())
}

fn owner(root: &TestRoot, dir: &Path, port: u16, reopen: bool) -> Result<Service> {
    Ok(root.start(
        {
            let mut command = root.owner(dir, port);
            command.env("TOKIO_WORKER_THREADS", "2").env(
                "FORGE_REQUIRE_EXISTING_STORE",
                if reopen { "1" } else { "0" },
            );
            command
        },
        START,
    )?)
}

fn router(root: &TestRoot, config: &Path) -> Result<Service> {
    let mut command = service("quorum-router", "2");
    command.arg(config).arg("0");
    Ok(root.start(command, START)?)
}

async fn outage_group(
    router: &Service,
    gate: &gate::Gate,
    holders: &[Arc<Blob>; 3],
    waiting: &[Arc<Blob>; GROUP + 1],
) -> Result<usize> {
    let mut occupied = JoinSet::new();
    let mut releases = Vec::new();
    for blob in holders {
        let (arrived, release) = gate.arm();
        let client = Client::new(router);
        let blob = Arc::clone(blob);
        occupied.spawn(async move { client.put(&[&blob]).await });
        assert_eq!(
            timeout(Duration::from_secs(3), arrived).await??,
            gate::WriteKind::Batch
        );
        releases.push(release);
    }

    // The three owner barriers hold every writer seat. Independent client
    // connections keep the transport's per-connection limit out of the race.
    let mut queued = JoinSet::new();
    for (i, blob) in waiting.iter().enumerate() {
        let client = Client::new(router);
        let blob = Arc::clone(blob);
        queued.spawn(async move { (i, client.write(&[&blob], &[Code::Ok]).await) });
    }
    let (refused, reply) = queued.join_next().await.unwrap()?;
    let status = reply.expect_err("a singleton finished before a writer seat was released");
    assert_eq!(status.code(), Code::ResourceExhausted, "{status}");
    assert_eq!(status.message(), "RPC capacity exhausted");

    // Release one seat and require every admitted singleton to finish
    // while the other two holders remain blocked. A late preflight may
    // miss the first gather and commit in that seat on a later turn.
    releases.remove(0).send(()).unwrap();
    let mut admitted = BTreeSet::new();
    while let Some(result) = queued.join_next().await {
        let (i, reply) = result?;
        reply?;
        assert!(
            admitted.insert(i),
            "duplicate acknowledgement for waiting ID {i}"
        );
    }
    let expected: BTreeSet<_> = (0..waiting.len()).filter(|&i| i != refused).collect();
    assert_eq!(expected.len(), GROUP);
    assert_eq!(admitted, expected);
    for release in releases {
        release.send(()).unwrap();
    }
    while let Some(result) = occupied.join_next().await {
        result?;
    }
    Ok(refused)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn striped_queued_singletons_keep_action_usage_and_repair_on_rejoin() -> Result<()> {
    let _case = super::CASE.lock().await;
    timeout(Duration::from_secs(110), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let voters = Voters::start(&root).await?;
    let left = owner(&root, &root.store("left")?, 0, false)?;
    let middle = owner(&root, &root.store("middle")?, 0, false)?;
    let lost_dir = root.store("lost")?;
    let lost = owner(&root, &lost_dir, 0, false)?;
    let lost_port = lost.ready.address.port();
    let gate = gate::Gate::start(left.ready.address).await;
    let ports = [gate.port, middle.ready.address.port(), lost_port];
    let config = root.path().join("striped.conf");
    let init = process::run_with_limit(
        service("quorum-init-striped", "2")
            .arg(&config)
            .args([voters.ports(), triple(ports)]),
        START,
        CAPTURE,
    )?;
    assert!(init.is_empty());
    let empty = snapshot(&voters)?;
    let fingerprint = Sha256::digest(&empty[CONFIG].value);
    assert_eq!(empty[CONFIG].value, std::fs::read(&config)?);
    assert_eq!(empty.len(), 11);
    assert_eq!(format::payload(USAGE, &empty[USAGE].value)?, &[0; 16]);

    let first = router(&root, &config)?;
    let seed = [blob(1, 0), blob(4, 1)];
    let healthy = seed.each_ref().map(Arc::as_ref);
    Client::new(&first).put(&healthy).await;
    Client::new(&lost).read(&healthy, &[Code::Ok; 2]).await;
    let initial = snapshot(&voters)?;
    assert_eq!(initial.len(), empty.len() + healthy.len());
    assert_eq!(initial[CONFIG], empty[CONFIG]);
    assert_eq!(initial[USAGE], empty[USAGE]);
    assert_eq!(debt(&initial)?, 0);
    let limits = stripes(&initial, &healthy)?;

    stop(lost)?;
    // Start the other router after loss so the failed owner dial has no
    // response evidence or preexisting connection.
    let second = router(&root, &config)?;
    Client::new(&second).read(&healthy, &[Code::Ok; 2]).await;
    let holders = std::array::from_fn(|i| blob(0, 10 + i));
    let waiting = std::array::from_fn(|i| blob(1 + i, 20 + i));
    let refused = outage_group(&second, &gate, &holders, &waiting).await?;
    let accepted = waiting
        .iter()
        .enumerate()
        .filter_map(|(i, blob)| (i != refused).then_some(blob.as_ref()))
        .collect::<Vec<_>>();
    let outage = holders
        .iter()
        .map(Arc::as_ref)
        .chain(accepted.iter().copied())
        .collect::<Vec<_>>();
    let all = healthy
        .into_iter()
        .chain(outage.iter().copied())
        .collect::<Vec<_>>();

    let degraded = snapshot(&voters)?;
    assert_eq!(degraded.len(), initial.len() + 2 * outage.len());
    assert_eq!(degraded[CONFIG], empty[CONFIG]);
    assert_eq!(degraded[USAGE], empty[USAGE]);
    assert_eq!(stripes(&degraded, &all)?, limits);
    assert_eq!(debt(&degraded)?, outage.len() as u64);
    status(&config, all.len(), outage.len())?;

    for blob in &healthy {
        let key = key(RECEIPT, blob);
        assert_eq!(degraded[&key], initial[&key]);
    }
    // Waiting IDs have independent lanes, disjoint from the holders.
    // Each successful singleton must charge its lane in the same commit
    // as its receipt and repair ticket, regardless of cohort boundaries.
    for (i, blob) in waiting.iter().enumerate() {
        let slot = format!("/forge/v1/slots/{}", i + 1);
        let before = &initial[slot.as_bytes()];
        let after = &degraded[slot.as_bytes()];
        if i == refused {
            assert_eq!(after, before, "refusal changed lane {}", i + 1);
            continue;
        }
        let revision = degraded[&key(RECEIPT, blob)].created;
        assert!(revision > before.modified);
        assert_eq!(
            (after.created, after.modified, after.version),
            (before.created, revision, before.version + 1),
            "waiting ID {i} did not charge its lane in its receipt commit"
        );
    }
    for blob in &all {
        let key = key(RECEIPT, blob);
        let row = &degraded[&key];
        assert_eq!((row.modified, row.version), (row.created, 1));
        assert_eq!(format::payload(&key, &row.value)?, &fingerprint[..]);
    }
    for blob in &outage {
        let receipt = &degraded[&key(RECEIPT, blob)];
        let key = key(TICKET, blob);
        let ticket = &degraded[&key];
        assert_eq!(
            (ticket.created, ticket.modified, ticket.version),
            (receipt.created, receipt.created, 1)
        );
        assert_eq!(format::payload(&key, &ticket.value)?, &fingerprint[..]);
    }
    for prefix in [RECEIPT, TICKET] {
        assert!(!degraded.contains_key(&key(prefix, &waiting[refused])));
    }
    let codes = vec![Code::Ok; all.len()];
    for node in [&left, &middle, &first] {
        Client::new(node).read(&all, &codes).await;
        Client::new(node)
            .read(&[&waiting[refused]], &[Code::NotFound])
            .await;
    }

    let rejoined = owner(&root, &lost_dir, lost_port, true)?;
    let drained = timeout(Duration::from_secs(40), async {
        loop {
            let cut = snapshot(&voters)?;
            if debt(&cut)? == 0 {
                break Ok::<_, Box<dyn std::error::Error>>(cut);
            }
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await??;
    assert_eq!(drained.len(), empty.len() + all.len());
    assert_eq!(stripes(&drained, &all)?, limits);
    for (key, row) in &degraded {
        if key.starts_with(TICKET) {
            assert!(!drained.contains_key(key));
        } else if key.as_slice() != DEBT {
            assert_eq!(&drained[key], row, "repair changed a non-debt row");
        }
    }
    for node in [&rejoined, &first, &second] {
        let client = Client::new(node);
        client.read(&all, &codes).await;
        client.read(&[&waiting[refused]], &[Code::NotFound]).await;
    }
    status(&config, all.len(), 0)?;

    for node in [first, second, rejoined, left, middle] {
        stop(node)?;
    }
    voters.stop().await;
    Ok(())
}

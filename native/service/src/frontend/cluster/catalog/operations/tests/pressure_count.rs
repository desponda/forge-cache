//! Opt-in real etcd test of the action-count limit and watch hysteresis.
//! Set FORGE_TEST_ACTION_PRESSURE_COUNT=1 and FORGE_TEST_ETCD to a trusted
//! absolute path. Allow 512 MiB of disposable local storage for the voters.
#![cfg(target_os = "linux")]

use super::*;
use crate::frontend::cluster::catalog::{
    client::{Client, Collection, Page},
    pressure::tick,
};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    env, fs,
    ops::Bound::{Excluded, Unbounded},
    os::unix::fs::DirBuilderExt as _,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::{sleep, timeout};

const COUNT: u64 = 16_384;
const HIGH: u64 = (9 * COUNT).div_ceil(10);
const LOW: u64 = 8 * COUNT / 10;
const GENERATION: u64 = 1;
const BATCH: u64 = 64;
const KEY_SIZE: u64 = 19;
const SAMPLE_ROWS: usize = 16;

struct Voters {
    root: PathBuf,
    processes: Vec<Child>,
}

impl Drop for Voters {
    fn drop(&mut self) {
        for child in &mut self.processes {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

async fn real_catalog() -> (Voters, Catalog) {
    let etcd = PathBuf::from(env::var_os("FORGE_TEST_ETCD").expect("set FORGE_TEST_ETCD"));
    assert!(etcd.is_absolute() && etcd.is_file());
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let name_token = format!(
        "forge-action-count-{}-{}",
        std::process::id(),
        stamp.as_nanos()
    );
    let root = env::temp_dir().join(&name_token);
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    let mut voters = Voters {
        root,
        processes: Vec::with_capacity(3),
    };
    let bind = || std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let reserved: [[_; 2]; 3] = std::array::from_fn(|_| [bind(), bind()]);
    let owners = [bind(), bind(), bind()];
    let port = |socket: &std::net::TcpListener| socket.local_addr().unwrap().port();
    let ports = reserved.each_ref().map(|pair| pair.each_ref().map(port));
    let groups = vec![owners.each_ref().map(port)];
    let names = ["one", "two", "three"];
    let url = |port| format!("http://127.0.0.1:{port}");
    let topology = names
        .into_iter()
        .zip(ports)
        .map(|(name, [_, peer])| format!("{name}={}", url(peer)))
        .collect::<Vec<_>>()
        .join(",");
    for ((name, [client, peer]), sockets) in names.into_iter().zip(ports).zip(reserved) {
        drop(sockets);
        voters.processes.push(
            Command::new(&etcd)
                .env_clear()
                .env("GOMAXPROCS", "2")
                .args([
                    "--name",
                    name,
                    "--listen-client-urls",
                    &url(client),
                    "--advertise-client-urls",
                    &url(client),
                    "--listen-peer-urls",
                    &url(peer),
                    "--initial-advertise-peer-urls",
                    &url(peer),
                    "--initial-cluster",
                    &topology,
                    "--initial-cluster-token",
                    &name_token,
                    "--quota-backend-bytes",
                    "67108864",
                    "--max-wals",
                    "2",
                    "--max-snapshots",
                    "2",
                    "--log-level",
                    "error",
                    "--data-dir",
                ])
                .arg(voters.root.join(name))
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .spawn()
                .expect("start local etcd voter"),
        );
    }
    let endpoints = ports.map(|[client, _]| client);
    let (cluster_id, member_ids) = timeout(Duration::from_secs(20), async {
        loop {
            for voter in &mut voters.processes {
                assert!(
                    voter.try_wait().unwrap().is_none(),
                    "voter exited during bootstrap"
                );
            }
            match Client::discover(endpoints).await {
                Ok(ids) => break ids,
                Err(error) if error.code() == Code::Unavailable => {
                    sleep(Duration::from_millis(50)).await;
                }
                Err(error) => panic!("voter discovery: {error}"),
            }
        }
    })
    .await
    .expect("voter discovery deadline");
    let catalog = Catalog::new(&Config {
        cluster_id,
        member_ids,
        endpoints,
        groups,
        two_copy: true,
        striped: false,
        members: Members {
            large: true,
            generation: GENERATION,
            ids: vec![[1; 32], [2; 32], [3; 32]],
            added: Vec::new(),
        },
    })
    .unwrap();
    catalog.initialize().await.unwrap();
    (voters, catalog)
}

fn digest(index: u64) -> [u8; 32] {
    let mut key = [0x35; 32];
    key[24..].copy_from_slice(&index.to_be_bytes());
    key
}

fn payload(exit_code: i32) -> Vec<u8> {
    crate::api::ActionResult {
        exit_code,
        output_files: vec![crate::api::OutputFile {
            path: "artifact".into(),
            digest: Some(crate::api::Digest {
                hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(FIRST.0)),
                size_bytes: FIRST.1 as i64,
            }),
            ..Default::default()
        }],
        ..Default::default()
    }
    .encode_to_vec()
}

async fn seed(catalog: &Catalog, data: &[u8]) -> Vec<i64> {
    let mut revisions = Vec::new();
    // Isolate worker behavior from request throughput. Seed actual sealed
    // rows and their usage in the same small transaction, on real voters.
    for from in (0..COUNT).step_by(BATCH as usize) {
        let until = (from + BATCH).min(COUNT);
        let mut ops = (from..until)
            .map(|index| {
                let key = record::action_key(digest(index), KEY_SIZE);
                let value = record::seal_action(&key, data).unwrap();
                Op::put(key, value)
            })
            .collect::<Vec<_>>();
        ops.push(Op::put(
            USAGE_KEY.to_vec(),
            usage([1, until, until * data.len() as u64]),
        ));
        let (revision, applied) = catalog
            .client
            .transact_with_revision(Txn {
                failure: Vec::new(),
                conditions: vec![Compare::value(CONFIG, &catalog.config)],
                ops,
            })
            .await
            .unwrap();
        assert!(applied.is_some());
        revisions.push(revision);
    }
    revisions
}

struct Sample {
    chosen: (u64, i64),
    last: u64,
    len: usize,
    at_end: bool,
    wrapped: bool,
}

fn sample(rows: &BTreeMap<u64, i64>, after: Option<u64>) -> Sample {
    // Each key has the same prefix and size. The big-endian index order
    // therefore agrees with raw-key order without using the cursor codec.
    let mut suffix = match after {
        Some(index) => rows.range((Excluded(index), Unbounded)),
        None => rows.range(..),
    }
    .peekable();
    let wrapped = suffix.peek().is_none();
    if wrapped {
        suffix = rows.range(..).peekable();
    }
    let page: Vec<_> = suffix.by_ref().take(SAMPLE_ROWS).collect();
    let (chosen, revision) = page
        .iter()
        .map(|&(&index, &revision)| (index, revision))
        .min_by_key(|&(index, revision)| (revision, index))
        .expect("a nonempty pressure catalog");
    Sample {
        chosen: (chosen, revision),
        last: *page.last().unwrap().0,
        len: page.len(),
        at_end: suffix.next().is_none(),
        wrapped,
    }
}

fn number(value: &Value) -> u64 {
    value
        .as_u64()
        .or_else(|| value.as_str()?.parse().ok())
        .unwrap_or_else(|| panic!("expected an unsigned integer: {value}"))
}

fn check_tick(
    report: &Value,
    (mode, decision, placement): (&str, &str, i64),
    (count, charged): (u64, u64),
    candidate: Option<&Sample>,
) {
    assert_eq!(report["schema"], "forge-action-pressure-v1");
    assert_eq!(report["mode"], mode);
    assert_eq!(report["decision"], decision);
    assert_eq!(number(&report["generation"]), GENERATION);
    assert_eq!(number(&report["placement_revision"]), placement as u64);
    assert!(number(&report["usage_revision"]) >= placement as u64);
    assert_eq!(number(&report["actions"]), count);
    assert_eq!(number(&report["action_bytes"]), count * charged);
    let row = &report["candidate"];
    if let Some(candidate) = candidate {
        let (index, revision) = candidate.chosen;
        assert_eq!(number(&report["sampled"]), candidate.len as u64);
        assert_eq!(
            row["sha256"],
            format!("{:x}", sha2::digest::Output::<Sha256>::from(digest(index))),
        );
        assert_eq!(number(&row["size"]), KEY_SIZE);
        assert_eq!(number(&row["mod_revision"]), revision as u64);
        assert_eq!(number(&row["charged_bytes"]), charged);
    } else {
        assert_eq!(number(&report["sampled"]), 0);
        assert!(row.is_null());
    }
}

async fn exact_count(catalog: &Catalog, placement: i64, expected: u64, charged: u64) {
    let snapshot = catalog.snapshot(&[]).await.unwrap();
    assert_eq!(snapshot.epoch.revision, placement);
    assert_eq!(snapshot.usage.blobs, 1);
    assert_eq!(snapshot.usage.actions, expected);
    assert_eq!(snapshot.usage.action_bytes, expected * charged);
    let (_, actual) = catalog
        .client
        .inventory_page(Page {
            collection: Collection::Actions,
            cut: Some(snapshot.cut),
            epoch: placement,
            cursor: None,
            limit: 1,
        })
        .await
        .unwrap();
    assert_eq!(
        actual, expected,
        "real voter prefix cardinality at the usage cut"
    );
}

#[tokio::test]
#[ignore = "opt-in real local voters, 16,384 sealed rows and up to five minutes"]
async fn pressure_watch_drains_count_quota_to_low_water() {
    assert_eq!(
        env::var("FORGE_TEST_ACTION_PRESSURE_COUNT").as_deref(),
        Ok("1")
    );
    timeout(Duration::from_secs(300), exercise())
        .await
        .expect("action count pressure deadline");
}

async fn exercise() {
    let (_voters, catalog) = real_catalog().await;
    catalog.publish(&[FIRST]).await.unwrap();
    let receipt_key = object(FIRST);
    let initial = catalog
        .snapshot(std::slice::from_ref(&receipt_key))
        .await
        .unwrap();
    let placement = initial.epoch.revision;
    let receipt = initial.rows[0].as_ref().unwrap().encode_to_vec();
    let data = payload(17);
    let fresh = payload(18);
    let charged = data.len() as u64;
    assert_eq!(data.len(), fresh.len());
    assert!(COUNT * charged < (64 << 20) * 8 / 10, "count-only pressure");
    let revisions = seed(&catalog, &data).await;
    exact_count(&catalog, placement, COUNT, charged).await;
    assert_eq!(
        catalog
            .put_action_at(digest(COUNT), KEY_SIZE, &data, Some(placement))
            .await
            .unwrap_err()
            .code(),
        Code::ResourceExhausted,
    );

    // Make the lowest key newer than its neighbors, without changing count
    // or charged bytes. The first tick must prefer row 1 over row 0 and
    // break the tie with row 2 using key order.
    assert!(
        catalog
            .put_action_at(digest(0), KEY_SIZE, &fresh, Some(placement))
            .await
            .unwrap()
    );
    let mut usage_revision = catalog.snapshot(&[]).await.unwrap().revision;
    let mut rows: BTreeMap<_, _> = (0..COUNT)
        .map(|index| (index, revisions[(index / BATCH) as usize]))
        .collect();
    rows.insert(0, usage_revision);
    let head = sample(&rows, None);
    assert_eq!(head.chosen, (1, revisions[0]));
    let (preview, _) = tick(&catalog, "preview", GENERATION, placement, false, &mut None)
        .await
        .unwrap();
    check_tick(
        &preview,
        ("preview", "candidate", placement),
        (COUNT, charged),
        Some(&head),
    );
    assert_eq!(number(&preview["usage_revision"]), usage_revision as u64);
    assert_eq!(
        catalog.snapshot(&[]).await.unwrap().revision,
        usage_revision,
    );

    // Drive the worker directly without the CLI sleep. Only this local
    // watch cursor is reused. Each report describes the pre-debit cut.
    let mut draining = false;
    let mut cursor = None;
    let mut after = None;
    let mut prior_end = None;
    let mut wrapped_full = false;
    let mut wrapped_short = false;
    while rows.len() as u64 > LOW {
        let count = rows.len() as u64;
        let expected = sample(&rows, after);
        assert_eq!(expected.wrapped, prior_end.is_some());
        if let Some(last_len) = prior_end {
            wrapped_full |= last_len == SAMPLE_ROWS;
            wrapped_short |= last_len < SAMPLE_ROWS;
        }

        if count == HIGH {
            let (high, _) = tick(&catalog, "preview", GENERATION, placement, false, &mut None)
                .await
                .unwrap();
            check_tick(
                &high,
                ("preview", "candidate", placement),
                (HIGH, charged),
                Some(&sample(&rows, None)),
            );
            assert_eq!(number(&high["usage_revision"]), usage_revision as u64);
        }
        let (report, next) = tick(
            &catalog,
            "watch",
            GENERATION,
            placement,
            draining,
            &mut cursor,
        )
        .await
        .unwrap();
        check_tick(
            &report,
            ("watch", "retired", placement),
            (count, charged),
            Some(&expected),
        );
        assert_eq!(number(&report["usage_revision"]), usage_revision as u64);
        if !expected.at_end {
            let last_sampled = record::action_key(digest(expected.last), KEY_SIZE);
            assert_eq!(cursor.as_deref(), Some(last_sampled.as_slice()));
        }
        assert_eq!(rows.remove(&expected.chosen.0), Some(expected.chosen.1));
        after = Some(expected.last);
        prior_end = expected.at_end.then_some(expected.len);
        usage_revision += 1;
        draining = next;
        if count > LOW + 1 {
            assert!(draining);
        }

        if count == COUNT {
            // Interleave a single legitimate retirement in the already
            // visited head. This leaves the first sweep exactly aligned
            // and makes a later pass finish with a short suffix.
            let once = sample(&rows, None);
            let (report, next) = tick(&catalog, "once", GENERATION, placement, false, &mut None)
                .await
                .unwrap();
            check_tick(
                &report,
                ("once", "retired", placement),
                (COUNT - 1, charged),
                Some(&once),
            );
            assert_eq!(number(&report["usage_revision"]), usage_revision as u64);
            assert!(!next);
            assert_eq!(rows.remove(&once.chosen.0), Some(once.chosen.1));
            usage_revision += 1;
        }

        if count == HIGH {
            let restarted = Catalog::new(&catalog.base).unwrap();
            exact_count(&restarted, placement, HIGH - 1, charged).await;
            let mut restarted_cursor = None;
            let (idle, next) = tick(
                &restarted,
                "watch",
                GENERATION,
                placement,
                false,
                &mut restarted_cursor,
            )
            .await
            .unwrap();
            check_tick(
                &idle,
                ("watch", "idle", placement),
                (HIGH - 1, charged),
                None,
            );
            assert_eq!(number(&idle["usage_revision"]), usage_revision as u64);
            assert!(!next);
            assert!(restarted_cursor.is_none());
            exact_count(&restarted, placement, HIGH - 1, charged).await;
        }
    }
    assert!(
        wrapped_full && wrapped_short,
        "must exercise both tail lengths"
    );
    let cold = Catalog::new(&catalog.base).unwrap();
    exact_count(&cold, placement, LOW, charged).await;
    let prior_cursor = cursor.clone();
    let (idle, next) = tick(&cold, "watch", GENERATION, placement, draining, &mut cursor)
        .await
        .unwrap();
    check_tick(&idle, ("watch", "idle", placement), (LOW, charged), None);
    assert_eq!(number(&idle["usage_revision"]), usage_revision as u64);
    assert!(!next);
    assert_eq!(cursor, prior_cursor);
    exact_count(&cold, placement, LOW, charged).await;
    assert_eq!(cold.action(digest(0), KEY_SIZE).await.unwrap(), fresh);
    assert_eq!(
        cold.action(digest(1), KEY_SIZE).await.unwrap_err().code(),
        Code::NotFound
    );
    let surviving_index = *rows.range((Excluded(0), Unbounded)).next().unwrap().0;
    assert_eq!(
        cold.action(digest(surviving_index), KEY_SIZE)
            .await
            .unwrap(),
        data,
    );
    assert_eq!(
        cold.snapshot(&[receipt_key]).await.unwrap().rows[0]
            .as_ref()
            .unwrap()
            .encode_to_vec(),
        receipt,
    );
    assert!(
        cold.put_action_at(digest(COUNT), KEY_SIZE, &data, Some(placement))
            .await
            .unwrap()
    );
    exact_count(&cold, placement, LOW + 1, charged).await;
}

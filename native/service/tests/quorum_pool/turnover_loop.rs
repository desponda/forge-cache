//! Disposable Linux drill. Set FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL to
//! trusted absolute paths. Run from native/service:
//! `cargo test --locked --offline --test quorum_pool -- --ignored --exact turnover_loop::repeated_receipt_turnover`

use super::{CAPTURE, Result, START, TestRoot, api, catalog::Catalog, process, rpc, service};
use crate::support::Service;
use prost::Message;
use rpc::{Blob, Client};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    process::Command,
    time::{Duration, Instant},
};
use tokio::{sync::oneshot, time::timeout};

const ROUNDS: usize = 3;
const STALE_EPOCH: &str = "expected the current active two-ack generation and CONFIG revision";
const STALE_RECEIPT: &str = "receipt differs from the selected revision";
type Receipts = BTreeMap<String, i64>;

fn operator(verb: &str) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2");
    command
}

fn turnover(config: &Path, verb: &str, state: &Value) -> Command {
    let mut command = operator("quorum-turnover");
    command
        .arg(verb)
        .arg(config)
        .args(["1".to_owned(), revision(state).to_string()]);
    command
}

fn mark(config: &Path, state: &Value, victims: [&Blob; 2], receipts: &Receipts) -> Command {
    let mut command = turnover(config, "mark", state);
    for blob in victims {
        command.args([
            blob.digest.hash.clone(),
            blob.digest.size_bytes.to_string(),
            receipts[&blob.digest.hash].to_string(),
        ]);
    }
    command
}

fn run(command: &mut Command) -> std::process::Output {
    process::output(command, START, CAPTURE).expect("bounded operator command")
}

fn success(command: &mut Command) -> Vec<u8> {
    let output = run(command);
    assert!(output.status.success(), "{command:?}: {output:?}");
    output.stdout
}

fn refuses(command: &mut Command, reason: &str) {
    let output = run(command);
    assert_eq!(output.status.code(), Some(1), "{command:?}: {output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains(reason), "{stderr}");
}

fn observe(config: &Path, verb: &str, args: &[&str]) -> Value {
    serde_json::from_slice(&success(operator(verb).arg(config).args(args))).unwrap()
}

fn revision(report: &Value) -> i64 {
    report["revision"].as_i64().filter(|n| *n > 0).unwrap()
}

fn status(config: &Path, ports: [u16; 3], rows: usize, actions: usize) -> Value {
    let report = observe(config, "quorum-status", &[]);
    assert_eq!(report["state"], "active", "{report}");
    assert_eq!(report["generation"], 1, "{report}");
    assert_eq!(report["acks"], 2, "{report}");
    assert_eq!(report["repairs"], 0, "{report}");
    assert_eq!(report["groups"], json!([ports]), "{report}");
    assert_eq!(report["objects"], rows, "{report}");
    assert_eq!(report["actions"], actions, "{report}");
    report
}

fn advance(before: &Value, after: &Value, mark: Value) {
    assert!(revision(after) > revision(before));
    let prior = before["receipt_serial"].as_u64().unwrap_or(0);
    assert_eq!(after["receipt_serial"], prior + 1);
    assert_eq!(after["marked_receipts"], mark);
}

fn inventory(config: &Path, state: &Value, expected: &[&Blob]) -> Receipts {
    let page = observe(config, "quorum-inventory", &["receipts", "16", "-"]);
    assert_eq!(page["schema"], "forge-quorum-inventory-v1");
    assert_eq!(page["kind"], "receipts");
    assert_eq!(page["generation"], 1);
    assert_eq!(page["placement_revision"], state["revision"]);
    assert_eq!(page["remaining"], 0);
    assert!(page["next_cursor"].is_null());
    let limits: BTreeMap<_, _> = expected
        .iter()
        .map(|blob| {
            (
                blob.digest.hash.as_str(),
                blob.digest.size_bytes.to_string(),
            )
        })
        .collect();
    assert_eq!(limits.len(), expected.len());
    let rows = page["entries"].as_array().unwrap();
    let mut receipts = Receipts::new();
    for row in rows {
        let hash = row["sha256"].as_str().unwrap();
        assert_eq!(row["size"], limits[hash]);
        let id: i64 = row["mod_revision"].as_str().unwrap().parse().unwrap();
        assert!((1..=revision(&page)).contains(&id));
        assert!(receipts.insert(hash.to_owned(), id).is_none());
    }
    assert_eq!(receipts.len(), expected.len());
    receipts
}

struct OwnerSample {
    pins: [String; 3],
    payload_lengths: [u64; 3],
}

fn capacity(config: &Path, state: &Value, ports: [u16; 3], action_bytes: usize) -> OwnerSample {
    let report = observe(config, "quorum-capacity", &[]);
    assert_eq!(report["schema"], "forge-quorum-capacity-v1");
    assert_eq!(report["generation"], 1);
    assert_eq!(report["acks"], 2);
    assert_eq!(report["complete"], true);
    assert_eq!(report["revision"], state["revision"]);
    for (name, used, limit) in [
        ("receipts", state["objects"].as_u64().unwrap(), 65_536),
        ("actions", state["actions"].as_u64().unwrap(), 16_384),
        ("action_bytes", action_bytes as u64, 64 << 20),
        ("repairs", 0, 4096),
    ] {
        assert_eq!(
            report["catalog"][name],
            json!({"used": used.to_string(), "limit": limit.to_string(), "remaining": (limit - used).to_string()})
        );
    }
    let groups = report["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0]["ports"], json!(ports));
    let owners = groups[0]["owners"].as_array().unwrap();
    assert_eq!(owners.len(), ports.len());
    let pins = std::array::from_fn(|i| {
        assert_eq!(owners[i]["status"], "ok");
        assert_eq!(owners[i]["port"], ports[i]);
        let pin = owners[i]["expected_member"].as_str().unwrap();
        assert_eq!(pin.len(), 64);
        assert!(
            pin.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
        pin.to_owned()
    });
    assert_ne!(pins[0], pins[1]);
    assert_ne!(pins[0], pins[2]);
    assert_ne!(pins[1], pins[2]);
    OwnerSample {
        pins,
        payload_lengths: std::array::from_fn(|i| {
            owners[i]["capacity"]["payload_file_bytes"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap()
        }),
    }
}

fn router(root: &TestRoot, config: &Path, port: u16) -> Result<Service> {
    let mut command = operator("quorum-router");
    command.arg(config).arg(port.to_string());
    Ok(root.start(command, START)?)
}

struct Case {
    key: api::Digest,
    result: api::ActionResult,
    output: Blob,
}

impl Case {
    fn new(id: usize, shared: &Blob) -> Self {
        let output = Blob::new(format!("turnover output {id}").into_bytes());
        Self {
            key: rpc::digest(format!("turnover action {id}").as_bytes()),
            result: api::ActionResult {
                stdout_digest: Some(shared.digest.clone()),
                stderr_digest: Some(output.digest.clone()),
                ..Default::default()
            },
            output,
        }
    }

    async fn publish(&self, client: &Client) -> Result<()> {
        client.put(&[&self.output]).await?;
        assert_eq!(client.update(&self.key, &self.result).await?, self.result);
        Ok(())
    }
}

async fn closure(
    client: &Client,
    cases: &[Case],
    blobs: &[&Blob],
    missing: &[&Blob],
) -> Result<()> {
    for case in cases {
        assert_eq!(client.action(&case.key).await?, case.result);
    }
    client.verify(blobs, missing).await
}

async fn retire(command: Command, reader: &Client, shared: &Blob) -> Result<()> {
    let (started, begin) = oneshot::channel();
    let task = tokio::task::spawn_blocking(move || {
        let mut command = command;
        let instant = Instant::now();
        started
            .send(instant)
            .expect("foreground reader was dropped");
        let output = success(&mut command);
        (output, Instant::now())
    });
    let start = begin.await?;
    let mut samples = Vec::with_capacity(4);
    for _ in 0..4 {
        let begin = Instant::now();
        reader.read(&[shared], &[]).await?;
        samples.push((begin, Instant::now()));
        if task.is_finished() {
            break;
        }
    }
    let (output, end) = task.await?;
    assert_eq!(output, b"retired=2\n");
    assert!(
        samples
            .into_iter()
            .any(|(read_start, read_end)| read_start < end && read_end > start),
        "no exact read overlapped the retire CLI interval"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux"]
async fn repeated_receipt_turnover() -> Result<()> {
    timeout(Duration::from_secs(210), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = Catalog::start_for_capacity(&root).await;
    let config = catalog.config.clone();
    let bootstrap = fs::read(&config)?;
    let ports = std::array::from_fn(|i| catalog.owners[i].ready.address.port());
    let mut primary = router(&root, &config, 0)?;
    let mut peer = router(&root, &config, 0)?;
    let primary_port = primary.ready.address.port();
    let a = Client::connect(&primary).await?;
    let b = Client::connect(&peer).await?;

    let shared = Blob::new(b"shared retained stdout".to_vec());
    let cases: [Case; ROUNDS + 1] = std::array::from_fn(|i| Case::new(i, &shared));
    let victims = [
        Blob::new(b"old orphan A".to_vec()),
        Blob::new(b"old orphan B".to_vec()),
    ];
    let replacements = [
        Blob::new(b"fresh orphan C".to_vec()),
        Blob::new(b"fresh orphan D".to_vec()),
    ];
    let old = victims.each_ref();
    let fresh = replacements.each_ref();
    let mut kept = vec![&shared, &cases[0].output];
    a.put(&[&shared, old[0], old[1]]).await?;
    cases[0].publish(&a).await?;
    let initial = status(&config, ports, 4, 1);
    assert_eq!(
        success(&mut turnover(&config, "enable", &initial)),
        b"enabled\n"
    );
    let mut ready = status(&config, ports, 4, 1);
    advance(&initial, &ready, json!([]));
    let mut action_bytes = cases[0].result.encoded_len();
    let pins = capacity(&config, &ready, ports, action_bytes).pins;

    for round in 1..=ROUNDS {
        let listed = [&kept[..], &old[..]].concat();
        let selected = inventory(&config, &ready, &listed);
        let mut marked_rows = old.map(|blob| {
            json!({
                "sha256": blob.digest.hash, "size": blob.digest.size_bytes.to_string(),
                "mod_revision": selected[&blob.digest.hash].to_string(),
            })
        });
        marked_rows.sort_unstable_by(|a, b| a["sha256"].as_str().cmp(&b["sha256"].as_str()));
        assert_eq!(
            success(&mut mark(&config, &ready, old, &selected)),
            b"marked=2\n"
        );
        let mut marked = status(&config, ports, listed.len(), round);
        advance(&ready, &marked, json!(marked_rows));

        if round == 1 {
            refuses(&mut turnover(&config, "cancel", &ready), STALE_EPOCH);
            assert_eq!(status(&config, ports, listed.len(), round), marked);
            assert_eq!(
                success(&mut turnover(&config, "cancel", &marked)),
                b"cancelled\n"
            );
            let cancelled = status(&config, ports, listed.len(), round);
            advance(&marked, &cancelled, json!([]));
            assert_eq!(inventory(&config, &cancelled, &listed), selected);
            refuses(&mut mark(&config, &ready, old, &selected), STALE_EPOCH);
            assert_eq!(status(&config, ports, listed.len(), round), cancelled);
            assert_eq!(
                success(&mut mark(&config, &cancelled, old, &selected)),
                b"marked=2\n"
            );
            marked = status(&config, ports, listed.len(), round);
            advance(&cancelled, &marked, json!(marked_rows));
        }

        // Reads of the marked receipts remain legal. A different router
        // concurrently publishes an action with its own retained output.
        tokio::try_join!(
            closure(&a, &cases[..round], &listed, &[]),
            cases[round].publish(&b)
        )?;
        kept.push(&cases[round].output);
        action_bytes += cases[round].result.encoded_len();
        let before = status(&config, ports, kept.len() + 2, round + 1);
        assert_eq!(before["revision"], marked["revision"]);
        assert_eq!(before["receipt_serial"], marked["receipt_serial"]);
        assert_eq!(before["marked_receipts"], json!(marked_rows));
        let before_rows = inventory(&config, &before, &[&kept[..], &old[..]].concat());
        for (hash, id) in &selected {
            assert_eq!(before_rows[hash], *id);
        }
        let before_space = capacity(&config, &before, ports, action_bytes);
        assert_eq!(before_space.pins, pins);

        retire(turnover(&config, "retire", &before), &a, &shared).await?;
        let retired = status(&config, ports, kept.len(), round + 1);
        advance(&before, &retired, json!([]));
        let retained = inventory(&config, &retired, &kept);
        for (hash, id) in &retained {
            assert_eq!(before_rows[hash], *id);
        }
        closure(&b, &cases[..=round], &kept, &old).await?;
        let after_space = capacity(&config, &retired, ports, action_bytes);
        assert_eq!(after_space.pins, pins);
        // Retiring receipts frees logical catalog slots. No owner sweep ran.
        assert_eq!(after_space.payload_lengths, before_space.payload_lengths);

        let refill = if round == ROUNDS { fresh } else { old };
        b.put(&refill).await?;
        ready = status(&config, ports, kept.len() + 2, round + 1);
        assert_eq!(ready["revision"], retired["revision"]);
        assert_eq!(ready["receipt_serial"], retired["receipt_serial"]);
        assert_eq!(ready["marked_receipts"], json!([]));
        let filled = inventory(&config, &ready, &[&kept[..], &refill[..]].concat());
        assert_eq!(capacity(&config, &ready, ports, action_bytes).pins, pins);
        for (hash, id) in &retained {
            assert_eq!(filled[hash], *id);
        }
        for blob in refill {
            assert!(filled[&blob.digest.hash] > revision(&retired));
        }
        if round < ROUNDS {
            // The same bytes now have fresh receipts. A current epoch cannot
            // make the previous incarnations eligible for retirement.
            refuses(&mut mark(&config, &ready, old, &selected), STALE_RECEIPT);
            assert_eq!(status(&config, ports, kept.len() + 2, round + 1), ready);
            assert_eq!(
                inventory(&config, &ready, &[&kept[..], &old[..]].concat()),
                filled
            );
        }
    }

    let live = [&kept[..], &fresh[..]].concat();
    let final_receipts = inventory(&config, &ready, &live);
    drop((a, b));
    assert!(primary.terminate(START)?.status.success());
    assert!(peer.terminate(START)?.status.success());
    for (slot, (owner, port)) in catalog.owners.iter_mut().zip(ports).enumerate() {
        assert!(owner.terminate(START)?.status.success());
        let dir = root.path().join(format!("owner-{slot}"));
        let mut command = root.owner(&dir, port);
        command
            .env("FORGE_REQUIRE_EXISTING_STORE", "1")
            .env("FORGE_PREFILL_SOURCE", "1");
        *owner = root.start(command, START)?;
    }
    let mut reopened = router(&root, &config, primary_port)?;
    let cold = Client::connect(&reopened).await?;
    assert_eq!(fs::read(&config)?, bootstrap);
    assert_eq!(status(&config, ports, live.len(), cases.len()), ready);
    assert_eq!(inventory(&config, &ready, &live), final_receipts);
    assert_eq!(capacity(&config, &ready, ports, action_bytes).pins, pins);
    closure(&cold, &cases, &live, &old).await?;
    let physical = [&live[..], &old[..]].concat();
    for owner in &catalog.owners {
        Client::connect(owner).await?.verify(&physical, &[]).await?;
    }

    drop(cold);
    assert!(reopened.terminate(START)?.status.success());
    catalog.stop().await;
    Ok(())
}

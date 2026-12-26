//! Opt-in Linux drill using real voters and disposable owners. Set
//! FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL to trusted absolute binary paths.
use super::{CALL, CAPTURE, Result, START, TestRoot, api, catalog::Catalog, process, rpc, service};
use prost::Message;
use rpc::{Blob, Client};
use serde_json::{Value, json};
use std::{net::TcpStream, path::Path, process::Command, time::Duration};

fn operator(verb: &str) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2");
    command
}

fn run(command: &mut Command) -> Vec<u8> {
    let output = process::output(command, START, CAPTURE).expect("bounded operator command");
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "{command:?}: {output:?}"
    );
    output.stdout
}

fn report(command: &mut Command) -> Value {
    serde_json::from_slice(&run(command)).expect("one JSON report")
}

fn refuse(command: &mut Command) {
    let output = process::output(command, START, CAPTURE).expect("bounded operator refusal");
    assert_eq!(output.status.code(), Some(1), "{command:?}: {output:?}");
    assert!(output.stdout.is_empty(), "{command:?}: {output:?}");
    assert!(!output.stderr.is_empty(), "{command:?}: {output:?}");
}

fn turnover(config: &Path, verb: &str) -> Command {
    let mut command = operator("quorum-turnover");
    command.arg(verb).arg(config);
    command
}

fn mutation(config: &Path, verb: &str, revision: i64) -> Command {
    let mut command = turnover(config, verb);
    command.args(["1", &revision.to_string()]);
    command
}

fn state(config: &Path) -> Value {
    report(operator("quorum-status").arg(config))
}

fn revision(report: &Value, field: &str) -> i64 {
    report[field].as_i64().filter(|&n| n > 0).unwrap()
}

fn check_state(status: &Value, ports: &[[u16; 3]; 2], receipts: usize, repairs: u64) {
    assert_eq!(status["state"], "active", "{status}");
    assert_eq!(status["acks"], 2, "{status}");
    assert_eq!(status["generation"], 1, "{status}");
    assert_eq!(status["groups"], json!(ports), "{status}");
    assert_eq!(status["objects"], receipts, "{status}");
    assert_eq!(status["actions"], 2, "{status}");
    assert_eq!(status["repairs"], repairs, "{status}");
}

fn routed_blob(group: u8, len: usize) -> Blob {
    // With two original groups of equal weight, the low bucket bit is
    // the group. The direct owner checks independently verify this split.
    (0..=255)
        .map(|byte| Blob::new(vec![byte; len]))
        .find(|blob| u8::from_str_radix(&blob.digest.hash[..2], 16).unwrap() & 1 == group)
        .expect("fixture has a matching bucket")
}

fn pressure(ports: &[[u16; 3]; 2], action_bytes: usize, debt: bool) -> Value {
    // Group 0 owns 11 reference/debt overlap, 17 free, and 29 debt-only
    // bytes. Group 1 owns 13 referenced and 19 + 23 free bytes.
    // The first dependency is shared by both actions and counts once.
    let (repairs, overlap, eligible, logical) = if debt { (2, 1, 1, 17) } else { (0, 0, 2, 46) };
    json!({
        "referenced": 2,
        "repair_excluded": repairs,
        "referenced_and_repair_excluded": overlap,
        "eligible_rows": eligible + 2,
        "eligible_distinct_digests": eligible + 2,
        "eligible_logical_bytes": (logical + 42).to_string(),
        "action_rows": 2,
        "action_bytes": action_bytes.to_string(),
        "by_group": [
            {
                "group": 0, "ports": ports[0], "receipts": 3, "referenced": 1,
                "repair_excluded": repairs, "referenced_and_repair_excluded": overlap,
                "eligible_rows": eligible, "eligible_logical_bytes": logical.to_string(),
            },
            {
                "group": 1, "ports": ports[1], "receipts": 3, "referenced": 1,
                "repair_excluded": 0, "referenced_and_repair_excluded": 0,
                "eligible_rows": 2, "eligible_logical_bytes": "42",
            },
        ],
    })
}

fn check_plan(
    config: &Path,
    ports: &[[u16; 3]; 2],
    epoch: i64,
    expected_pressure: &Value,
    eligible: &[(usize, &Blob)],
) -> Vec<Value> {
    let page = report(
        operator("quorum-inventory")
            .arg(config)
            .args(["receipts", "16", "-"]),
    );
    assert_eq!(page["schema"], "forge-quorum-inventory-v1");
    assert_eq!(page["generation"], 1);
    assert_eq!(page["placement_revision"], epoch);
    assert_eq!(page["remaining"], 0);
    assert!(page["next_cursor"].is_null());
    let rows = page["entries"].as_array().expect("receipt rows");
    assert_eq!(rows.len(), 6);
    let cut = revision(&page, "revision");
    assert!(cut >= epoch);
    let mut expected = Vec::new();
    for &(group, blob) in eligible {
        let size = blob.bytes.len().to_string();
        let row = rows
            .iter()
            .find(|row| row["sha256"] == blob.digest.hash && row["size"] == size)
            .expect("exact eligible receipt in inventory");
        let created = row["mod_revision"]
            .as_str()
            .expect("decimal creation revision");
        assert!((1..=cut).contains(&created.parse::<i64>().unwrap()));
        expected.push(json!({
            "sha256": blob.digest.hash, "size": size, "created_revision": created,
            "group": group, "ports": ports[group],
        }));
    }
    expected.sort_by(|a, b| a["sha256"].as_str().cmp(&b["sha256"].as_str()));

    for (limit, count) in [("1", 1), ("16", expected.len())] {
        let candidates = report(turnover(config, "candidates").arg(limit));
        assert_eq!(
            candidates,
            json!({
                "schema": "forge-quorum-turnover-candidates-v1",
                "revision": cut, "placement_revision": epoch, "generation": 1,
                "entries": expected[..count],
            })
        );
        let mut expected_plan = candidates;
        expected_plan["schema"] = json!("forge-quorum-turnover-plan-v1");
        expected_plan["pressure"] = expected_pressure.clone();
        assert_eq!(
            report(turnover(config, "plan").arg(limit)),
            expected_plan,
            "plan and candidates must describe the same quiescent cut at LIMIT={limit}"
        );
    }
    expected
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn plan_accounts_for_references_and_debt_at_one_cut() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(100), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = Catalog::start_for_ram(&root).await;
    let config = &catalog.config;
    let ports = std::array::from_fn(|group| {
        std::array::from_fn(|slot| catalog.owners[group * 3 + slot].ready.address.port())
    });
    let mut command = operator("quorum-router");
    command.arg(config).arg("0");
    let mut router = root.start(command, START)?;
    let client = Client::connect(&router).await?;

    let shared = routed_blob(0, 11);
    let protected = routed_blob(1, 13);
    let free0 = routed_blob(0, 17);
    let free1 = routed_blob(1, 19);
    let free2 = routed_blob(1, 23);
    let owed = routed_blob(0, 29);
    let first_key = rpc::digest(b"turnover plan first action");
    let second_key = rpc::digest(b"turnover plan second action");
    let first = api::ActionResult {
        stdout_digest: Some(shared.digest.clone()),
        stderr_digest: Some(protected.digest.clone()),
        ..Default::default()
    };
    let second = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "shared.bin".into(),
            digest: Some(shared.digest.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    // Both file-only actions charge their exact encoded protobuf lengths.
    let action_bytes = first.encoded_len() + second.encoded_len();
    client
        .put(&[&shared, &protected, &free0, &free1, &free2])
        .await?;
    assert_eq!(client.update(&first_key, &first).await?, first);
    assert_eq!(client.update(&second_key, &second).await?, second);
    let before = state(config);
    check_state(&before, &ports, 5, 0);
    refuse(turnover(config, "plan").arg("1"));
    assert_eq!(
        run(&mut mutation(
            config,
            "enable",
            revision(&before, "revision")
        )),
        b"enabled\n"
    );
    let enabled = state(config);
    check_state(&enabled, &ports, 5, 0);
    let epoch = revision(&enabled, "revision");
    assert!(epoch > revision(&before, "revision"));
    for invalid in ["0", "17", "01", "+1"] {
        refuse(turnover(config, "plan").arg(invalid));
    }

    let group0 = [&shared, &free0];
    let group1 = [&protected, &free1, &free2];
    let expected_copies = [group0.as_slice(), group1.as_slice()];
    let (triples, remainder) = catalog.owners.as_chunks::<3>();
    assert!(remainder.is_empty());
    assert_eq!(triples.len(), expected_copies.len());
    for (group, owners) in triples.iter().enumerate() {
        for owner in owners {
            Client::connect(owner)
                .await?
                .read(expected_copies[group], expected_copies[1 - group])
                .await?;
        }
    }
    let lost = catalog.owners[0].ready.address;
    assert!(catalog.owners[0].terminate(START)?.status.success());
    assert!(TcpStream::connect_timeout(&lost.into(), CALL).is_err());
    // Replay a referenced receipt to create intersection, then publish a
    // fresh unreferenced receipt under the same degraded route.
    for blob in [&shared, &owed] {
        assert_eq!(client.write(blob).await?, blob.digest.size_bytes);
    }
    let degraded = state(config);
    check_state(&degraded, &ports, 6, 2);
    assert_eq!(revision(&degraded, "revision"), epoch);
    // Exercise the catalog report with the writer gone and its repair
    // worker stopped. Both acknowledged obligations must remain durable.
    drop(client);
    assert!(router.terminate(START)?.status.success());
    assert_eq!(state(config), degraded);
    check_plan(
        config,
        &ports,
        epoch,
        &pressure(&ports, action_bytes, true),
        &[(0, &free0), (1, &free1), (1, &free2)],
    );

    let mut reopen = root.owner(&root.path().join("owner-0"), lost.port());
    reopen.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    catalog.owners[0] = root.start(reopen, START)?;
    assert_eq!(state(config), degraded);
    let mut command = operator("quorum-router");
    command.arg(config).arg("0");
    let mut router = root.start(command, START)?;
    let client = Client::connect(&router).await?;
    let repaired = super::until(START, "both repair tickets retired", || {
        let current = state(config);
        (current["repairs"] == 0).then_some(current)
    })
    .await;
    check_state(&repaired, &ports, 6, 0);
    assert_eq!(revision(&repaired, "revision"), epoch);
    for owner in &catalog.owners[..3] {
        Client::connect(owner)
            .await?
            .read(&[&shared, &owed, &free0], &[&protected])
            .await?;
    }
    assert_eq!(client.action(&first_key).await?, first);
    assert_eq!(client.action(&second_key).await?, second);
    let selected = check_plan(
        config,
        &ports,
        epoch,
        &pressure(&ports, action_bytes, false),
        &[(0, &free0), (1, &free1), (1, &free2), (0, &owed)],
    );
    let entry = &selected[0];
    let mut mark = mutation(config, "mark", epoch);
    for field in ["sha256", "size", "created_revision"] {
        mark.arg(entry[field].as_str().unwrap());
    }
    assert_eq!(run(&mut mark), b"marked=1\n");
    let marked = state(config);
    check_state(&marked, &ports, 6, 0);
    assert!(revision(&marked, "revision") > epoch);
    assert_eq!(
        marked["marked_receipts"],
        json!([{
            "sha256": entry["sha256"], "size": entry["size"],
            "mod_revision": entry["created_revision"],
        }])
    );
    refuse(turnover(config, "plan").arg("16"));
    refuse(turnover(config, "candidates").arg("16"));
    assert_eq!(state(config), marked);
    assert_eq!(client.action(&first_key).await?, first);
    assert_eq!(client.action(&second_key).await?, second);

    assert!(router.terminate(START)?.status.success());
    catalog.stop().await;
    Ok(())
}

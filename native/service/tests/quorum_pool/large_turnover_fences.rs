//! Register inside large_workers.rs with
//! `#[path = "large_turnover_fences.rs"] mod large_turnover_fences;` so the
//! test can reuse its real voters and bounded verified large ByteStream calls.
//! Only refusal paths invoke retire. The timed grace/second scan belongs to
//! the protected retirement drill.

use crate::{
    CALL, CAPTURE, Result, START, TestRoot, api, catalog::Catalog, process, refusal, rpc, service,
    triple,
};
use forge_service::store::{LARGE_OBJECT_LIMIT, STORE_SEGMENT_FILE};
use rpc::{Blob, Client};
use serde_json::{Value, json};
use std::{fs, io, net::TcpStream, path::Path, process::Command, time::Duration};
use tonic::Code;

const TURNOVER: &str = "quorum-large-turnover";
const LEGACY: &str = "quorum-turnover";
const EPOCH_ERROR: &str = "expected the current active two-ack generation and CONFIG revision";

fn command(verb: &str) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2");
    command
}

fn turnover(profile: &str, verb: &str, config: &Path) -> Command {
    let mut command = command(profile);
    command.arg(verb).arg(config);
    command
}

fn mutate(profile: &str, verb: &str, config: &Path, revision: i64) -> Command {
    let mut command = turnover(profile, verb, config);
    command.args(["1", &revision.to_string()]);
    command
}

fn success(command: &mut Command) -> Vec<u8> {
    let output = process::output(command, START, CAPTURE).expect("bounded operator command");
    assert!(output.status.success(), "{command:?}: {output:?}");
    output.stdout
}

fn reject(command: &mut Command, reason: &str) {
    let error = refusal(command);
    assert!(
        !error.trim().is_empty(),
        "{command:?} refused without a diagnostic"
    );
    assert!(error.contains(reason), "{command:?}: {error}");
}

fn report(command: &mut Command) -> Value {
    serde_json::from_slice(&success(command)).unwrap()
}

fn status(config: &Path) -> Value {
    let state = report(command("quorum-status").arg(config));
    assert_eq!(state["state"], "active", "{state}");
    assert_eq!(state["generation"], 1, "{state}");
    assert_eq!(state["acks"], 2, "{state}");
    state
}

fn revision(state: &Value) -> i64 {
    state["revision"].as_i64().filter(|&n| n > 0).unwrap()
}

fn inventory(config: &Path, state: &Value, expected: usize) -> Vec<Value> {
    let page = report(
        command("quorum-inventory")
            .arg(config)
            .args(["receipts", "16", "-"]),
    );
    assert_eq!(page["schema"], "forge-quorum-inventory-v1");
    assert_eq!(page["placement_revision"], state["revision"]);
    assert_eq!(page["remaining"], 0);
    assert!(page["next_cursor"].is_null());
    let rows = page["entries"].as_array().unwrap();
    assert_eq!(rows.len(), expected);
    rows.clone()
}

fn row<'a>(rows: &'a [Value], digest: &api::Digest) -> &'a Value {
    rows.iter()
        .find(|row| row["sha256"] == digest.hash && row["size"] == digest.size_bytes.to_string())
        .expect("exact immutable receipt")
}

fn add_mark<'a>(command: &'a mut Command, row: &Value) -> &'a mut Command {
    command.args(["sha256", "size", "mod_revision"].map(|field| row[field].as_str().unwrap()))
}

fn selection(config: &Path, state: &Value, eligible: &Value, repair_excluded: u64) {
    let candidates = report(turnover(TURNOVER, "candidates", config).arg("16"));
    let plan = report(turnover(TURNOVER, "plan", config).arg("16"));
    let wanted = json!([{
        "sha256": eligible["sha256"], "size": eligible["size"],
        "created_revision": eligible["mod_revision"], "group": 0, "ports": state["groups"][0],
    }]);
    for (observed, schema) in [
        (&candidates, "forge-quorum-turnover-candidates-v1"),
        (&plan, "forge-quorum-turnover-plan-v1"),
    ] {
        assert_eq!(observed["schema"], schema);
        assert_eq!(observed["generation"], 1);
        assert_eq!(observed["placement_revision"], state["revision"]);
        assert!(revision(observed) >= revision(state));
        assert_eq!(observed["entries"], wanted);
    }
    assert_eq!(plan["pressure"]["referenced"], 1);
    assert_eq!(plan["pressure"]["repair_excluded"], repair_excluded);
    assert_eq!(plan["pressure"]["referenced_and_repair_excluded"], 0);
    assert_eq!(plan["pressure"]["eligible_rows"], 1);
    assert_eq!(plan["pressure"]["eligible_logical_bytes"], eligible["size"]);
}

async fn reject_standard_profile() -> Result<()> {
    let root = TestRoot::new()?;
    let catalog = Catalog::start(&root).await;
    let config = &catalog.config;
    let initial = status(config);
    reject(
        &mut mutate(TURNOVER, "protect", config, revision(&initial)),
        "",
    );
    assert_eq!(status(config), initial);
    // A real protected standard catalog supports its own candidates and plan.
    // Run the wrong verbs against an otherwise eligible active profile.
    assert_eq!(
        success(&mut mutate(LEGACY, "protect", config, revision(&initial))),
        b"protected grace_seconds=60\n",
    );
    let protected = status(config);
    for verb in ["candidates", "plan"] {
        assert_eq!(
            report(turnover(LEGACY, verb, config).arg("1"))["entries"],
            json!([])
        );
        reject(turnover(TURNOVER, verb, config).arg("1"), "");
    }
    assert_eq!(status(config), protected);
    catalog.stop().await;
    Ok(())
}

fn assert_v5(voter: u16) {
    let mut cmd = Command::new(super::local_binary("FORGE_TEST_ETCDCTL"));
    cmd.env_clear().args([
        &format!("--endpoints=http://127.0.0.1:{voter}"),
        "--dial-timeout=1s",
        "--command-timeout=3s",
        "get",
        "/forge/v1/config",
        "--consistency=l",
        "--print-value-only",
    ]);
    let bytes = success(&mut cmd);
    assert!(bytes.starts_with(b"forge-catalog-routes-v5\0"));
}

async fn large_profile() -> Result<()> {
    let root = TestRoot::new()?;
    let (voters, voter_processes) = super::voters(&root).await;
    let dirs = [
        root.store("owner-a")?,
        root.store("owner-b")?,
        root.store("owner-c")?,
    ];
    let mut owners = Vec::new();
    for dir in &dirs {
        let mut cmd = root.owner(dir, 0);
        cmd.env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_LARGE_INVENTORY", "1")
            .env("FORGE_MAX_BYTES", (64 << 20).to_string());
        owners.push(root.start(cmd, START)?);
    }
    let ports = std::array::from_fn(|i| owners[i].ready.address.port());
    let config = root.path().join("large.conf");
    assert!(
        success(
            command("quorum-init-large")
                .arg(&config)
                .args([triple(voters), triple(ports)])
        )
        .is_empty(),
    );
    let bootstrap = fs::read(&config)?;
    let mut routers = Vec::new();
    for path in ["scratch-a", "scratch-b"] {
        let scratch = root.store(path)?.canonicalize()?;
        let mut cmd = command("quorum-router");
        cmd.arg(&config)
            .arg("0")
            .env("FORGE_CLUSTER_SPOOL_DIR", scratch);
        routers.push(root.start(cmd, START)?);
    }
    let a = Client::connect(&routers[0]).await?;
    let b = Client::connect(&routers[1]).await?;
    let small = Blob::new(b"small file on large owners".to_vec());
    let resource = super::blob_path();
    let [_, hash, size]: [&str; 3] = resource.split('/').collect::<Vec<_>>().try_into().unwrap();
    let large = api::Digest {
        hash: hash.into(),
        size_bytes: size.parse()?,
    };
    a.put(&[&small]).await?;
    super::upload(routers[0].ready.address, &resource).await?;
    let key = rpc::digest(b"protected large catalog existing action");
    let pending_key = rpc::digest(b"new action while large receipt is marked");
    let action = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "small.o".into(),
            digest: Some(small.digest.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert_eq!(a.update(&key, &action).await?, action);
    assert_eq!(b.action(&key).await?, action);
    let initial = status(&config);
    assert_eq!(initial["groups"], json!([ports]));
    assert_eq!(
        (initial["objects"].as_u64(), initial["actions"].as_u64()),
        (Some(2), Some(1))
    );
    assert!(initial.get("retirement_grace_seconds").is_none());
    let cut = revision(&initial);
    let receipts = inventory(&config, &initial, 2);
    let small_row = row(&receipts, &small.digest);
    let large_row = row(&receipts, &large);

    reject(&mut mutate(LEGACY, "protect", &config, cut), "");
    reject(&mut mutate(TURNOVER, "enable", &config, cut), "");
    reject(
        mutate(TURNOVER, "sweep", &config, cut)
            .arg(ports[0].to_string())
            .arg(root.path().join("no-sweep-destination"))
            .args([&small.digest.hash, &small.digest.size_bytes.to_string()]),
        "",
    );
    reject(turnover(TURNOVER, "candidates", &config).arg("16"), "");
    reject(
        add_mark(&mut mutate(TURNOVER, "mark", &config, cut), small_row),
        "",
    );
    for (var, value) in [
        ("FORGE_LOCAL_VERIFY", "1"),
        ("FORGE_MIRROR_ACKS", "3"),
        ("FORGE_LARGE_ACTION_ACKS", "2"),
        ("FORGE_LARGE_BLOBS", "1"),
        ("FORGE_FRONTEND_RAM_BYTES", "1048576"),
    ] {
        reject(
            mutate(TURNOVER, "protect", &config, cut).env(var, value),
            var,
        );
    }
    reject(
        mutate(TURNOVER, "protect", &config, cut).env("FORGE_CLUSTER_SPOOL_DIR", root.path()),
        "FORGE_CLUSTER_SPOOL_DIR",
    );
    assert_eq!(status(&config), initial);
    assert_eq!(
        success(&mut mutate(TURNOVER, "protect", &config, cut)),
        b"protected grace_seconds=60\n",
    );
    let ready = status(&config);
    let epoch = revision(&ready);
    assert!(epoch > cut);
    assert_eq!(ready["retirement_grace_seconds"], 60);
    assert_eq!(ready["receipt_serial"], 1);
    assert_eq!(ready["marked_receipts"], json!([]));
    assert_v5(voters[0]);
    for verb in ["candidates", "plan"] {
        reject(turnover(LEGACY, verb, &config).arg("16"), "");
    }
    reject(&mut mutate(TURNOVER, "protect", &config, epoch), "");
    reject(&mut mutate(TURNOVER, "retire", &config, epoch), "mark");
    selection(&config, &ready, large_row, 0);

    reject(
        add_mark(&mut mutate(TURNOVER, "mark", &config, cut), large_row),
        EPOCH_ERROR,
    );
    reject(
        mutate(TURNOVER, "mark", &config, epoch).args([
            large_row["sha256"].as_str().unwrap(),
            large_row["size"].as_str().unwrap(),
            "1",
        ]),
        "receipt differs from the selected revision",
    );
    for (size, reason) in [
        (LARGE_OBJECT_LIMIT, "selected receipt no longer exists"),
        (LARGE_OBJECT_LIMIT + 1, "size"),
    ] {
        reject(
            mutate(TURNOVER, "mark", &config, epoch).args([
                &large.hash,
                &size.to_string(),
                large_row["mod_revision"].as_str().unwrap(),
            ]),
            reason,
        );
    }
    assert_eq!(status(&config), ready);

    let payload_sizes = dirs
        .each_ref()
        .map(|dir| fs::metadata(dir.join(STORE_SEGMENT_FILE)).unwrap().len());
    let mut mark = mutate(TURNOVER, "mark", &config, epoch);
    add_mark(&mut mark, small_row);
    add_mark(&mut mark, large_row);
    assert_eq!(success(&mut mark), b"marked=2\n");
    let marked = status(&config);
    let mut expected = [small_row, large_row].map(|row| {
        json!({
            "sha256": row["sha256"], "size": row["size"], "mod_revision": row["mod_revision"],
        })
    });
    expected.sort_by(|a, b| a["sha256"].as_str().cmp(&b["sha256"].as_str()));
    assert_eq!(marked["marked_receipts"], json!(expected));
    assert_eq!(marked["receipt_serial"], 2);
    assert_eq!(marked["retirement_grace_seconds"], 60);
    assert!(revision(&marked) > epoch);
    reject(&mut mutate(TURNOVER, "cancel", &config, epoch), EPOCH_ERROR);
    reject(
        turnover(TURNOVER, "cancel", &config).args(["2", &revision(&marked).to_string()]),
        EPOCH_ERROR,
    );
    reject(&mut mutate(TURNOVER, "retire", &config, epoch), EPOCH_ERROR);
    reject(
        add_mark(
            &mut mutate(TURNOVER, "mark", &config, revision(&marked)),
            small_row,
        ),
        "mark",
    );
    assert_eq!(status(&config), marked);
    for router in [&a, &b] {
        rpc::expect_code(router.action(&key).await, Code::NotFound)?;
        rpc::expect_code(
            router.update(&pending_key, &action).await,
            Code::FailedPrecondition,
        )?;
        rpc::expect_code(router.action(&pending_key).await, Code::NotFound)?;
        rpc::expect_code(router.write(&small).await, Code::FailedPrecondition)?;
        router.verify(&[&small], &[]).await?;
    }
    super::read(routers[1].ready.address, &resource).await?;
    assert_eq!(status(&config), marked);

    assert_eq!(
        success(&mut mutate(TURNOVER, "cancel", &config, revision(&marked))),
        b"cancelled\n",
    );
    let cancelled = status(&config);
    assert!(revision(&cancelled) > revision(&marked));
    assert_eq!(cancelled["receipt_serial"], 3);
    assert_eq!(cancelled["retirement_grace_seconds"], 60);
    assert_eq!(cancelled["marked_receipts"], json!([]));
    assert_eq!(inventory(&config, &cancelled, 2), receipts);
    assert_eq!(
        dirs.each_ref()
            .map(|dir| fs::metadata(dir.join(STORE_SEGMENT_FILE)).unwrap().len()),
        payload_sizes,
    );
    assert_v5(voters[0]);
    assert_eq!(a.action(&key).await?, action);
    assert_eq!(b.action(&key).await?, action);
    assert_eq!(b.update(&pending_key, &action).await?, action);

    let mut lost = owners.pop().unwrap();
    let address = lost.ready.address.into();
    assert!(lost.terminate(START)?.status.success());
    assert_eq!(
        TcpStream::connect_timeout(&address, CALL)
            .unwrap_err()
            .kind(),
        io::ErrorKind::ConnectionRefused
    );
    let owed = Blob::new(b"small output published with a large owner offline".to_vec());
    a.put(&[&owed]).await?;
    b.verify(&[&owed], &[]).await?;
    let debt = status(&config);
    assert_eq!(debt["revision"], cancelled["revision"]);
    assert_eq!(
        (
            debt["objects"].as_u64(),
            debt["actions"].as_u64(),
            debt["repairs"].as_u64()
        ),
        (Some(3), Some(2), Some(1))
    );
    let rows = inventory(&config, &debt, 3);
    assert_eq!(row(&rows, &small.digest), small_row);
    assert_eq!(row(&rows, &large), large_row);
    selection(&config, &debt, large_row, 1);
    reject(
        add_mark(
            &mut mutate(TURNOVER, "mark", &config, revision(&debt)),
            row(&rows, &owed.digest),
        ),
        "a selected receipt still needs repair",
    );
    assert_eq!(status(&config), debt);
    assert_eq!(inventory(&config, &debt, 3), rows);
    assert_eq!(fs::read(&config)?, bootstrap);

    drop((a, b));
    for mut process in routers.into_iter().chain(owners) {
        assert!(process.terminate(START)?.status.success());
    }
    for voter in &voter_processes {
        voter.kill().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries and disposable Linux scratch"]
async fn protected_large_turnover_fences() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(150), async {
        reject_standard_profile().await?;
        large_profile().await
    })
    .await?
}

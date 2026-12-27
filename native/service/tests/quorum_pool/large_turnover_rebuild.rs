//! Real-voter same-port owner replacement with protected large turnover.
//! Cancellation permits rebuilding the full receipt set while preserving protection.

use super::*;
use crate::{
    rpc::{Blob, Client},
    support::Service,
};
use serde_json::json;
use std::collections::BTreeSet;

const SLOT: usize = 1;
const SMALL: usize = 33;
const MEDIUM: usize = (1 << 20) + 37;
const MAGIC: &[u8] = b"forge-catalog-routes-v5\0";

fn operator(verb: &str) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2");
    command
}

fn run(command: &mut Command, deadline: Duration) -> Result<Vec<u8>> {
    let output = process::output(command, deadline, CAPTURE)?;
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "{command:?}: {output:?}"
    );
    Ok(output.stdout)
}

fn inspect(config: &Path, verb: &str, args: &[&str]) -> Result<Value> {
    Ok(serde_json::from_slice(&run(
        operator(verb).arg(config).args(args),
        START,
    )?)?)
}

fn control(config: &Path, verb: &str, status: &Value) -> Command {
    let mut command = operator("quorum-large-turnover");
    command.arg(verb).arg(config).args([
        status["generation"].to_string(),
        status["revision"].to_string(),
    ]);
    command
}

fn assert_v5(endpoints: [u16; 3]) -> Result<()> {
    let endpoints = endpoints.map(|port| format!("http://127.0.0.1:{port}"));
    let value = run(
        Command::new(local_binary("FORGE_TEST_ETCDCTL"))
            .env_clear()
            .arg(format!("--endpoints={}", endpoints.join(",")))
            .args([
                "--dial-timeout=1s",
                "--command-timeout=4s",
                "get",
                "/forge/v1/config",
                "--print-value-only",
            ]),
        CALL,
    )?;
    assert!(value.starts_with(MAGIC), "CONFIG did not use v5");
    Ok(())
}

fn owner(root: &TestRoot, dir: &Path, port: u16, existing: bool) -> Result<Service> {
    let mut command = root.owner(dir, port);
    command
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env("FORGE_MAX_PARTS", "4096");
    if existing {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    Ok(root.start(command, START)?)
}

async fn pin(owner: &Service) -> Result<String> {
    let response =
        api::capabilities_client::CapabilitiesClient::new(connect(owner.ready.address).await?)
            .get_capabilities(api::GetCapabilitiesRequest::default())
            .await?;
    let values = response.metadata().get_all("x-forge-large-replica-v1");
    let mut pins = values.iter();
    let member = pins.next().expect("dedicated large pin").to_str()?;
    assert!(pins.next().is_none());
    assert_eq!(member.len(), 64);
    Ok(member.to_owned())
}

fn receipts(config: &Path, status: &Value, corpus: &[Blob]) -> Result<Vec<Value>> {
    let inventory = inspect(config, "quorum-inventory", &["receipts", "64", "-"])?;
    assert_eq!(inventory["schema"], "forge-quorum-inventory-v1");
    assert_eq!(inventory["kind"], "receipts");
    assert_eq!(inventory["generation"], status["generation"]);
    assert_eq!(inventory["placement_revision"], status["revision"]);
    assert_eq!(inventory["remaining"], 0);
    assert_eq!(inventory["next_cursor"], Value::Null);
    let rows = inventory["entries"].as_array().expect("receipt rows");
    let expected: BTreeSet<_> = corpus
        .iter()
        .map(|blob| {
            (
                blob.digest.hash.as_str(),
                blob.digest.size_bytes.to_string(),
            )
        })
        .collect();
    assert_eq!(expected.len(), corpus.len());
    assert_eq!(rows.len(), corpus.len());
    let actual: BTreeSet<_> = rows
        .iter()
        .map(|row| {
            assert!(
                row["mod_revision"]
                    .as_str()
                    .unwrap()
                    .parse::<i64>()
                    .unwrap()
                    > 0
            );
            (
                row["sha256"].as_str().unwrap(),
                row["size"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(actual, expected);
    Ok(rows.clone())
}

async fn read_exact(channel: &Channel, blob: &Blob, member: Option<&str>) -> Result<()> {
    let mut request = Request::new(bs::ReadRequest {
        resource_name: format!("blobs/{}/{}", blob.digest.hash, blob.digest.size_bytes),
        ..Default::default()
    });
    request.set_timeout(CALL);
    if let Some(member) = member {
        request.metadata_mut().insert(
            "x-forge-static-replica-v1",
            format!("large-v1.{member}").parse()?,
        );
    }
    timeout(CALL, async {
        let mut client =
            ByteStreamClient::new(channel.clone()).max_decoding_message_size((64 << 10) + 128);
        let mut stream = client.read(request).await?.into_inner();
        let mut expected = blob.bytes.as_slice();
        while let Some(frame) = stream.message().await? {
            assert!(!frame.data.is_empty());
            let received: &[u8] = frame.data.as_ref();
            expected = expected
                .strip_prefix(received)
                .unwrap_or_else(|| panic!("wrong bytes for {}", blob.digest.hash));
        }
        assert!(expected.is_empty(), "short read of {}", blob.digest.hash);
        Ok(())
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux and 768 MiB of disposable TMPDIR space"]
async fn protected_large_turnover_blocks_rebuild_until_cancelled() -> Result<()> {
    timeout(Duration::from_secs(150), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let space = rustix::fs::statvfs(root.path())?;
    assert!(space.f_bavail.saturating_mul(space.f_frsize) >= 768 << 20);
    let (endpoints, voters) = voters(&root).await;
    let mut owners = [
        owner(&root, &root.store("owner-0")?, 0, false)?,
        owner(&root, &root.store("owner-1")?, 0, false)?,
        owner(&root, &root.store("owner-2")?, 0, false)?,
    ];
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let port = ports[SLOT];
    let old = pin(&owners[SLOT]).await?;
    let config = root.path().join("large.conf");
    assert!(
        run(
            operator("quorum-init-large")
                .arg(&config)
                .args([triple(endpoints), triple(ports)]),
            START,
        )?
        .is_empty()
    );
    let bootstrap = fs::read(&config)?;
    let spool = root.store("router-spool")?.canonicalize()?;
    let copy = root.store("copy-spool")?.canonicalize()?;
    let mut command = operator("quorum-router");
    command.env(SPOOL, &spool).arg(&config).arg("0");
    let mut router = root.start(command, START)?;

    let initial = inspect(&config, "quorum-status", &[])?;
    assert!(initial.get("receipt_serial").is_none());
    assert_eq!(
        run(&mut control(&config, "protect", &initial), START)?,
        b"protected grace_seconds=60\n"
    );
    assert_v5(endpoints)?;
    let mut corpus: Vec<_> = (0..SMALL)
        .map(|i| Blob::new(vec![i as u8; 1024 + i]))
        .collect();
    corpus.push(Blob::new(
        (0..MEDIUM)
            .map(|i| (i ^ (i >> 7) ^ (i >> 13)) as u8)
            .collect(),
    ));
    let count = corpus.len();
    let logical_bytes = corpus.iter().map(|blob| blob.bytes.len()).sum::<usize>();
    let medium = corpus.last().unwrap();
    let blobs: Vec<_> = corpus.iter().collect();
    Client::connect(&router).await?.put(&blobs).await?;
    let routed = connect(router.ready.address).await?;
    let protected = inspect(&config, "quorum-status", &[])?;
    assert_eq!(protected["generation"], 1);
    assert_eq!(protected["objects"], count);
    assert_eq!(protected["receipt_serial"], 1);
    assert_eq!(protected["retirement_grace_seconds"], 60);
    let before = receipts(&config, &protected, &corpus)?;
    let row = before
        .iter()
        .find(|row| row["sha256"] == medium.digest.hash)
        .expect("medium receipt");
    let cohort = json!([{
        "sha256": row["sha256"],
        "size": row["size"],
        "mod_revision": row["mod_revision"],
    }]);
    let mut mark = control(&config, "mark", &protected);
    mark.args(["sha256", "size", "mod_revision"].map(|field| row[field].as_str().unwrap()));
    assert_eq!(run(&mut mark, START)?, b"marked=1\n");
    let marked = inspect(&config, "quorum-status", &[])?;
    assert_eq!(marked["receipt_serial"], 2);
    assert_eq!(marked["marked_receipts"], cohort);
    read_exact(&routed, medium, None).await?;

    assert!(owners[SLOT].terminate(START)?.status.success());
    let spare = root.store("spare")?;
    let mut candidate = owner(&root, &spare, port, false)?;
    let new = pin(&candidate).await?;
    assert_ne!(new, old);
    let replace = || {
        let mut command = operator("quorum-replace");
        command
            .env(SPOOL, &copy)
            .arg(&config)
            .args(["1", &port.to_string(), &old, &new]);
        command
    };
    let segment = spare.join("payload.v1.seg");
    assert_eq!(fs::metadata(&segment)?.len(), 0);
    let error = refusal(&mut replace());
    assert!(
        error.contains("active two-copy placement") || error.contains("mark"),
        "{error}"
    );
    assert_eq!(inspect(&config, "quorum-status", &[])?, marked);
    assert_eq!(fs::metadata(&segment)?.len(), 0);

    assert_eq!(
        run(&mut control(&config, "cancel", &marked), START)?,
        b"cancelled\n"
    );
    let cancelled = inspect(&config, "quorum-status", &[])?;
    let mut expected = marked.clone();
    expected["marked_receipts"] = json!([]);
    expected["receipt_serial"] = json!(3);
    expected["revision"] = cancelled["revision"].clone();
    assert!(cancelled["revision"].as_i64().unwrap() > marked["revision"].as_i64().unwrap());
    assert_eq!(cancelled, expected);
    assert_eq!(receipts(&config, &cancelled, &corpus)?, before);

    assert_eq!(
        run(&mut replace(), RPC)?,
        format!("state=active generation=2 covered={count} scanned={count} verified={count} logical_bytes={logical_bytes}\n")
            .as_bytes()
    );
    let recovered = inspect(&config, "quorum-status", &[])?;
    assert!(recovered["revision"].as_i64().unwrap() > cancelled["revision"].as_i64().unwrap());
    expected["revision"] = recovered["revision"].clone();
    expected["generation"] = json!(2);
    assert_eq!(recovered, expected);
    assert_v5(endpoints)?;
    assert_eq!(receipts(&config, &recovered, &corpus)?, before);
    assert_eq!(fs::read(&config)?, bootstrap);
    assert!(copy.read_dir()?.next().is_none());

    assert_eq!(pin(&candidate).await?, new);
    let direct = connect(candidate.ready.address).await?;
    for blob in &corpus {
        read_exact(&direct, blob, Some(&new)).await?;
    }
    drop(direct);
    assert!(candidate.terminate(START)?.status.success());
    owners[SLOT] = owner(&root, &spare, port, true)?;
    assert_eq!(pin(&owners[SLOT]).await?, new);
    let capacity = inspect(&config, "quorum-capacity", &[])?;
    assert_eq!(capacity["revision"], recovered["revision"]);
    assert_eq!(capacity["complete"], true);
    let replacement = &capacity["groups"][0]["owners"][SLOT];
    assert_eq!(replacement["port"], port);
    assert_eq!(replacement["expected_member"], new);
    let direct = connect(owners[SLOT].ready.address).await?;
    for blob in &corpus {
        read_exact(&direct, blob, Some(&new)).await?;
    }
    assert_eq!(inspect(&config, "quorum-status", &[])?, recovered);
    assert_eq!(receipts(&config, &recovered, &corpus)?, before);
    read_exact(&routed, medium, None).await?;
    assert!(router.terminate(START)?.status.success());
    assert!(spool.read_dir()?.next().is_none());
    for mut owner in owners {
        assert!(owner.terminate(START)?.status.success());
    }
    for voter in voters {
        voter.kill().await;
    }
    Ok(())
}

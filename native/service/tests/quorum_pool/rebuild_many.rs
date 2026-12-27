//! Recover more than one batch of immutable receipts onto a fresh large owner.
use super::{
    CALL, CAPTURE, Result, START, TestRoot, api, connect, large_workers::voters, process, rpc,
    service, support::Service, triple, wire::google::bytestream as bs,
};
use api::capabilities_client::CapabilitiesClient;
use bs::byte_stream_client::ByteStreamClient;
use rpc::{Blob, Client};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet, fs, net::TcpStream, path::Path, process::Command, time::Duration,
};
use tokio::time::timeout;
use tonic::{Request, transport::Channel};

const SLOT: usize = 1;
const SMALL: usize = 33;
const MEDIUM: usize = (1 << 20) + 37;
const COPY_LIMIT: Duration = Duration::from_secs(25);
const SPOOL: &str = "FORGE_CLUSTER_SPOOL_DIR";

fn operator(verb: &str) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2");
    command
}

fn run(command: &mut Command, limit: Duration) -> Result<Vec<u8>> {
    let output = process::output(command, limit, CAPTURE)?;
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

fn owner(root: &TestRoot, dir: &Path, port: u16, strict: bool) -> Result<Service> {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", (16 << 20).to_string())
        .env("FORGE_MAX_OBJECTS", "64")
        .env("FORGE_MAX_PARTS", "4096");
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    Ok(root.start(command, START)?)
}

async fn pin(channel: &Channel) -> Result<String> {
    let reply = rpc::rpc_deadline(
        CALL,
        CapabilitiesClient::new(channel.clone())
            .get_capabilities(api::GetCapabilitiesRequest::default()),
    )
    .await?;
    let values = reply.metadata().get_all("x-forge-large-replica-v1");
    let mut values = values.iter();
    let pin = values.next().expect("dedicated large member").to_str()?;
    assert!(values.next().is_none());
    assert_eq!(pin.len(), 64);
    assert!(
        pin.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    assert!(pin.bytes().any(|b| b != b'0'));
    Ok(pin.to_owned())
}

async fn read(channel: &Channel, pin: Option<&str>, blob: &Blob) -> Result<()> {
    let mut request = Request::new(bs::ReadRequest {
        resource_name: format!("blobs/{}/{}", blob.digest.hash, blob.digest.size_bytes),
        ..Default::default()
    });
    request.set_timeout(CALL);
    if let Some(pin) = pin {
        request.metadata_mut().insert(
            "x-forge-static-replica-v1",
            format!("large-v1.{pin}").parse()?,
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

fn verify_active(report: &Value, ports: [u16; 3], generation: u64, count: usize) {
    assert_eq!(report["state"], "active");
    assert_eq!(report["generation"], generation);
    assert_eq!(report["groups"], json!([ports]));
    assert_eq!(report["acks"], 2);
    assert_eq!(report["objects"], count);
    assert_eq!(report["actions"], 0);
    assert_eq!(report["repairs"], 0);
    assert_eq!(report["receipt_serial"], 1);
    assert_eq!(report["retirement_grace_seconds"], 60);
    assert_eq!(report["marked_receipts"], json!([]));
    assert!(report["worker_revision"].is_null());
    assert!(report.get("rebuilding_slot").is_none());
}

fn receipts(config: &Path, status: &Value, corpus: &[Blob]) -> Result<Vec<Value>> {
    let page = inspect(config, "quorum-inventory", &["receipts", "64", "-"])?;
    assert_eq!(page["schema"], "forge-quorum-inventory-v1");
    assert_eq!(page["kind"], "receipts");
    assert_eq!(page["generation"], status["generation"]);
    assert_eq!(page["placement_revision"], status["revision"]);
    assert_eq!(page["remaining"], 0);
    assert_eq!(page["next_cursor"], Value::Null);
    let rows = page["entries"].as_array().expect("receipt rows");
    let expected: BTreeSet<_> = corpus
        .iter()
        .map(|blob| {
            (
                blob.digest.hash.as_str(),
                blob.digest.size_bytes.to_string(),
            )
        })
        .collect();
    assert_eq!(expected.len(), corpus.len(), "fixture digest repeated");
    assert_eq!(rows.len(), expected.len());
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

fn stop(owner: &mut Service) -> Result<()> {
    let exit = owner.terminate(CALL)?;
    assert!(exit.status.success(), "{exit:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl, and 768 MiB of disposable Linux TMPDIR space"]
async fn paced_large_rebuild_preserves_multiple_batches_and_an_over_mib_object() -> Result<()> {
    timeout(Duration::from_secs(88), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let space = rustix::fs::statvfs(root.path())?;
    assert!(space.f_bavail.saturating_mul(space.f_frsize) >= 768 << 20);
    let (endpoints, voters) = voters(&root).await;
    let original = root.store("original")?;
    let mut owners = [
        owner(&root, &root.store("owner-a")?, 0, false)?,
        owner(&root, &original, 0, false)?,
        owner(&root, &root.store("owner-c")?, 0, false)?,
    ];
    let address = owners[SLOT].ready.address;
    let ports = owners.each_ref().map(|peer| peer.ready.address.port());
    let old = pin(&connect(address).await?).await?;
    let config = root.path().join("quorum.conf");
    let router_spool = root.store("router-scratch")?.canonicalize()?;
    let rebuild_spool = root.store("rebuild-scratch")?.canonicalize()?;
    assert!(
        run(
            operator("quorum-init-large")
                .arg(&config)
                .args([triple(endpoints), triple(ports)]),
            START
        )?
        .is_empty()
    );
    let bootstrap = fs::read(&config)?;
    let mut router = root.start(
        {
            let mut command = operator("quorum-router");
            command.arg(&config).arg("0").env(SPOOL, &router_spool);
            command
        },
        START,
    )?;

    let initial = inspect(&config, "quorum-status", &[])?;
    assert_eq!(initial["generation"], 1);
    assert!(initial.get("retirement_grace_seconds").is_none());
    assert_eq!(
        run(
            operator("quorum-large-turnover")
                .arg("protect")
                .arg(&config)
                .args(["1", &initial["revision"].as_i64().unwrap().to_string()]),
            START
        )?,
        b"protected grace_seconds=60\n"
    );

    let mut corpus: Vec<_> = (0..SMALL)
        .map(|i| Blob::new(vec![i as u8; 1024 + i]))
        .collect();
    corpus.push(Blob::new(
        (0..MEDIUM)
            .map(|i| (i ^ (i >> 7) ^ (i >> 13)) as u8)
            .collect(),
    ));
    let blobs: Vec<_> = corpus.iter().collect();
    Client::connect(&router).await?.put(&blobs).await?;
    let protected = inspect(&config, "quorum-status", &[])?;
    verify_active(&protected, ports, 1, corpus.len());
    let before = receipts(&config, &protected, &corpus)?;

    stop(&mut owners[SLOT])?;
    assert_eq!(
        TcpStream::connect_timeout(&address.into(), CALL)
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::ConnectionRefused,
    );
    let original_end = original.join("payload.v1.seg").metadata()?.len();
    assert!(original_end > 0);
    let volume = root.store("replacement")?;
    let mut spare = owner(&root, &volume, address.port(), false)?;
    let routed = connect(router.ready.address).await?;
    let candidate = connect(spare.ready.address).await?;
    let new = pin(&candidate).await?;
    assert_ne!(new, old);
    Client::connect(&spare).await?.verify(&[], &blobs).await?;
    read(&routed, None, &corpus[0]).await?;
    read(&routed, None, corpus.last().unwrap()).await?;

    let logical_bytes = corpus.iter().map(|blob| blob.bytes.len()).sum::<usize>();
    let count = corpus.len();
    let receipt = run(
        operator("quorum-replace")
            .env(SPOOL, &rebuild_spool)
            .env("FORGE_PREFILL_MIB_PER_SECOND", "1")
            .arg(&config)
            .args(["1", &address.port().to_string(), &old, &new]),
        COPY_LIMIT,
    )?;
    assert_eq!(
        receipt,
        format!("state=active generation=2 covered={count} scanned={count} verified={count} logical_bytes={logical_bytes}\n").into_bytes()
    );
    assert!(rebuild_spool.read_dir()?.next().is_none());
    let recovered = inspect(&config, "quorum-status", &[])?;
    verify_active(&recovered, ports, 2, count);
    assert!(recovered["revision"].as_i64().unwrap() > protected["revision"].as_i64().unwrap());
    assert_eq!(receipts(&config, &recovered, &corpus)?, before);

    assert_eq!(pin(&candidate).await?, new);
    for blob in &corpus {
        read(&candidate, Some(&new), blob).await?;
    }
    drop(candidate);

    stop(&mut spare)?;
    let mut reopened = owner(&root, &volume, address.port(), true)?;
    let direct = connect(reopened.ready.address).await?;
    assert_eq!(pin(&direct).await?, new);
    for blob in &corpus {
        read(&direct, Some(&new), blob).await?;
    }
    let capacity = inspect(&config, "quorum-capacity", &[])?;
    assert_eq!(capacity["complete"], true);
    assert_eq!(capacity["revision"], recovered["revision"]);
    assert_eq!(
        capacity["groups"][0]["owners"][SLOT]["port"],
        address.port()
    );
    assert_eq!(
        capacity["groups"][0]["owners"][SLOT]["expected_member"],
        new
    );
    assert_eq!(inspect(&config, "quorum-status", &[])?, recovered);
    assert_eq!(receipts(&config, &recovered, &corpus)?, before);
    assert_eq!(fs::read(&config)?, bootstrap);
    assert_eq!(
        original.join("payload.v1.seg").metadata()?.len(),
        original_end
    );
    read(&routed, None, corpus.last().unwrap()).await?;

    stop(&mut router)?;
    assert!(router_spool.read_dir()?.next().is_none());
    stop(&mut reopened)?;
    for (slot, peer) in owners.iter_mut().enumerate() {
        if slot != SLOT {
            stop(peer)?;
        }
    }
    for voter in voters {
        voter.kill().await;
    }
    Ok(())
}

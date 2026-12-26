//! A real buffered Write admitted before protection cannot reuse its old
//! three-owner proof after the catalog switches receipt lifecycle.
#[path = "../replace_recovery/gate.rs"]
mod gate;

use super::{
    CALL, CAPTURE, RPC, Result, SPOOL, START, TestRoot, Value, bs, connect, fs, process, reserve,
    service, triple, voters,
};
use crate::{Item, pool_wire};
use std::{path::Path, process::Command, time::Duration};
use tokio::time::timeout;
use tonic::{Code, Request, Status, transport::Channel};

const ACTIVATION_LIMIT: Duration = Duration::from_secs(3);

fn operator(verb: &str, config: &Path) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2").arg(config);
    command
}

fn success(command: &mut Command, limit: Duration) -> Result<Vec<u8>> {
    let reply = process::output(command, limit, CAPTURE)?;
    assert!(reply.status.success(), "{command:?}: {reply:?}");
    Ok(reply.stdout)
}

fn status(config: &Path) -> Result<Value> {
    Ok(serde_json::from_slice(&success(
        &mut operator("quorum-status", config),
        START,
    )?)?)
}

fn receipt(config: &Path, item: &Item) -> Result<Value> {
    let page: Value = serde_json::from_slice(&success(
        operator("quorum-inventory", config).args(["receipts", "1", "-"]),
        START,
    )?)?;
    let [row] = page["entries"]
        .as_array()
        .expect("receipt entries")
        .as_slice()
    else {
        panic!("expected exactly one receipt: {page}");
    };
    assert_eq!(page["remaining"], 0, "{page}");
    assert_eq!(page.get("next_cursor"), Some(&Value::Null));
    assert_eq!(row["sha256"], item.digest.hash);
    assert_eq!(row["size"], item.digest.size_bytes.to_string());
    assert!(row["mod_revision"].as_str().unwrap().parse::<i64>()? > 0);
    Ok(row.clone())
}

async fn upload(channel: &Channel, item: &Item, session: &str) -> Result<i64> {
    let frame = bs::WriteRequest {
        resource_name: format!(
            "uploads/{session}/blobs/{}/{}",
            item.digest.hash, item.digest.size_bytes
        ),
        write_offset: 0,
        finish_write: true,
        data: item.bytes.clone(),
    };
    let mut request = Request::new(tokio_stream::iter([frame]));
    request.set_timeout(RPC);
    let mut client = bs::byte_stream_client::ByteStreamClient::new(channel.clone());
    Ok(client.write(request).await?.into_inner().committed_size)
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let (voter_ports, _voters) = voters(&root).await;
    let owner = |slot| -> Result<_> {
        let dir = root.store(&format!("owner-{slot}"))?;
        let mut command = root.owner(&dir, 0);
        command
            .env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_LARGE_INVENTORY", "1")
            .env("FORGE_MAX_BYTES", (64 << 20).to_string())
            .env("FORGE_MAX_PARTS", "4096");
        Ok(root.start(command, START)?)
    };
    let owners = [owner(0)?, owner(1)?, owner(2)?];

    // Enroll through the relay from the beginning. It preserves the real
    // owner's pin and forwards all requests except the second Write, which
    // stops after route dispatch and receives a one-shot release.
    let listener = reserve();
    let relay_port = listener.local_addr()?.port();
    listener.set_nonblocking(true)?;
    let listener = tokio::net::TcpListener::from_std(listener)?;
    let mut gate = gate::hold_second_write(listener, owners[0].ready.address);
    let enrolled = [
        relay_port,
        owners[1].ready.address.port(),
        owners[2].ready.address.port(),
    ];
    let config = root.path().join("large.conf");
    success(
        operator("quorum-init-large", &config).args([triple(voter_ports), triple(enrolled)]),
        START,
    )?;
    let bootstrap = fs::read(&config)?;
    let scratch = root.store("router-scratch")?.canonicalize()?;
    let mut command = operator("quorum-router", &config);
    command.arg("0").env(SPOOL, &scratch);
    let mut router = root.start(command, START)?;

    let channel = connect(router.ready.address).await?;
    let item = Item::new(37);
    assert_eq!(
        upload(&channel, &item, "seed").await?,
        item.digest.size_bytes
    );
    let first = receipt(&config, &item)?;
    let before = status(&config)?;
    assert_eq!(before["generation"], 1);
    assert_eq!(before["groups"], serde_json::json!([enrolled]));
    assert_eq!(before["state"], "active");
    assert_eq!(before["acks"], 2);
    assert_eq!(before["objects"], 1);
    assert_eq!(before["repairs"], 0);
    assert!(before.get("receipt_serial").is_none(), "{before}");

    let duplicate = upload(&channel, &item, "held-before-protect");
    tokio::pin!(duplicate);
    let release = timeout(CALL, async {
        tokio::select! {
            biased;
            outcome = &mut duplicate => panic!("Write completed before the owner gate: {outcome:?}"),
            arrived = &mut gate.arrived => arrived,
        }
    })
    .await??;
    let revision = before["revision"].as_i64().expect("catalog revision");
    assert_eq!(
        success(
            service("quorum-large-turnover")
                .env("FORGE_MIRROR_ACKS", "2")
                .arg("protect")
                .arg(&config)
                .args(["1", &revision.to_string()]),
            ACTIVATION_LIMIT,
        )?,
        b"protected grace_seconds=60\n",
    );
    release
        .send(())
        .expect("held owner request ended during activation");

    let error = timeout(CALL, &mut duplicate)
        .await?
        .expect_err("a pre-activation owner wave acknowledged after protection");
    assert_eq!(
        error.downcast_ref::<Status>().map(Status::code),
        Some(Code::Aborted),
        "held Write must fail at the catalog fence: {error}"
    );

    let after = status(&config)?;
    assert!(after["revision"].as_i64().unwrap() > revision);
    for field in [
        "generation",
        "groups",
        "state",
        "acks",
        "objects",
        "repairs",
    ] {
        assert_eq!(after[field], before[field], "{field}: {after}");
    }
    assert_eq!(after["receipt_serial"], 1);
    assert_eq!(after["retirement_grace_seconds"], 60);
    assert_eq!(after["marked_receipts"], serde_json::json!([]));
    assert_eq!(fs::read(&config)?, bootstrap);

    assert_eq!(
        upload(&channel, &item, "fresh-after-protect").await?,
        item.digest.size_bytes
    );
    assert_eq!(receipt(&config, &item)?, first);
    assert_eq!(status(&config)?, after);
    pool_wire::cas(&channel, &item).await?;
    for owner in &owners {
        pool_wire::cas(&connect(owner.ready.address).await?, &item).await?;
    }
    assert!(router.terminate(START)?.status.success());
    gate.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Linux, real local etcd and etcdctl, and disposable owner volumes"]
async fn shared_large_protect_fences_an_inflight_buffered_duplicate() -> Result<()> {
    timeout(Duration::from_secs(90), exercise()).await?
}

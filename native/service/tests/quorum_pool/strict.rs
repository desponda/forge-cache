//! Exercise the standard three-ack catalog through the real shared listener.
use super::{
    CALL, CAPTURE, Item, LivePool, Process, Result, START, TestRoot, connect,
    large_voters::Voters,
    owner_verify::{action, pin, reopen, update},
    pool, pool_wire, process, refusal, rpc, service, triple, verify,
    wire::google::bytestream::{WriteRequest, byte_stream_client::ByteStreamClient},
};
use rustix::process::Signal;
use serde_json::Value;
use std::{
    net::{Ipv4Addr, SocketAddr, TcpListener},
    time::Duration,
};
use tonic::{Code, Status, transport::Channel};

const ACKS: &str = "FORGE_MIRROR_ACKS";

// Compare the raw voter rows including modification revisions. A failed
// publication must leave neither a receipt nor a repair obligation.
fn rows(voters: &Voters, expected: usize) -> Result<Value> {
    let mut page: Value = serde_json::from_slice(&voters.snapshot()?)?;
    assert!(page["more"].is_null() || page["more"] == false);
    assert_eq!(page["count"], expected);
    assert_eq!(page["kvs"].as_array().unwrap().len(), expected);
    Ok(page["kvs"].take())
}

async fn upload(channel: &Channel, item: &Item) -> std::result::Result<i64, Status> {
    let frame = WriteRequest {
        resource_name: format!(
            "uploads/strict/blobs/{}/{}",
            item.digest.hash, item.digest.size_bytes
        ),
        finish_write: true,
        data: item.bytes.clone(),
        ..Default::default()
    };
    let mut client = ByteStreamClient::new(channel.clone());
    Ok(
        rpc::rpc_deadline(CALL, client.write(tokio_stream::iter([frame])))
            .await?
            .into_inner()
            .committed_size,
    )
}

async fn unpublished(channel: &Channel, item: &Item) {
    let error = pool_wire::cas(channel, item).await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<Status>().map(Status::code),
        Some(Code::NotFound)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn three_acks_survive_worker_loss_and_cold_reopen() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(120), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let voters = Voters::start(&root).await?;
    let mut owners = Vec::new();
    let mut pins = Vec::new();
    for slot in 0..3 {
        let owner = root.start(root.owner(&root.store(&format!("owner-{slot}"))?, 0), START)?;
        pins.push(pin(&owner).await?);
        owners.push(owner);
    }
    let config = root.path().join("strict.conf");
    let ports = triple(std::array::from_fn(|i| owners[i].ready.address.port()));
    let init = process::output(
        service("quorum-init")
            .env(ACKS, "3")
            .arg(&config)
            .args([voters.ports(), ports]),
        START,
        CAPTURE,
    )?;
    assert!(init.status.success(), "{init:?}");
    let SocketAddr::V4(addr) = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?.local_addr()? else {
        unreachable!()
    };
    let launch = || {
        let mut command = service("quorum-pool");
        command
            .env(ACKS, "3")
            .arg(&config)
            .arg(addr.port().to_string());
        command
    };
    let live = LivePool::launch(root.path(), &mut launch(), addr).await;
    let [warm, batch, stream] = [51, 52, 53].map(Item::new);
    let client = connect(addr).await?;
    pool_wire::seed(&client, &warm).await?;
    verify(&client, &warm).await?;
    for owner in &owners {
        pool_wire::cas(&connect(owner.ready.address).await?, &warm).await?;
    }
    let published = rows(&voters, 4)?; // CONFIG, usage, one receipt and one action.

    // Stop the last owner so both survivors actually accept the bytes.
    assert!(owners[2].terminate(START)?.status.success());
    verify(&client, &warm).await?;
    drop(client);
    let workers: Vec<_> = live.workers().into_iter().collect();
    let (victim, survivor) = (Process::open(workers[0])?, Process::open(workers[1])?);
    let parent = live.loss(&victim, &survivor).await;
    {
        let client = connect(addr).await?;
        verify(&client, &warm).await?;
        rpc::expect_code(pool_wire::batch(&client, &batch).await, Code::Unavailable)?;
        unpublished(&client, &batch).await;
        let key = rpc::digest(b"another action using the published output");
        rpc::expect_code(
            update(&client, &key, &action(&warm.digest)).await,
            Code::Unavailable,
        )?;
    }
    parent.send(Signal::CONT);
    let replacement = live.replacement(&victim, &survivor).await;
    {
        let _paused = survivor.pause(CALL).await;
        let client = connect(addr).await?;
        verify(&client, &warm).await?;
        unpublished(&client, &batch).await;
        rpc::expect_code(upload(&client, &stream).await, Code::Unavailable)?;
        unpublished(&client, &stream).await;
        live.assert_survivor(&replacement, "strict replacement served alone");
    }
    assert_eq!(rows(&voters, 4)?, published);
    live.process.stop().await;
    drop(live);
    for owner in &mut owners[..2] {
        let direct = connect(owner.ready.address).await?;
        for item in [&batch, &stream] {
            pool_wire::cas(&direct, item).await?;
        }
        drop(direct);
        assert!(owner.terminate(START)?.status.success());
    }

    // Restart all stores and both workers on their original addresses.
    // Neither policy drift nor a router-local cache can hide a missing copy.
    let mismatch = refusal(&mut pool(&config, addr.port()));
    assert!(
        mismatch.contains("FORGE_MIRROR_ACKS must match"),
        "{mismatch}"
    );
    for (slot, owner) in owners.iter_mut().enumerate() {
        reopen(&root, owner, slot, &pins[slot], false).await?;
    }
    let live = LivePool::launch(&root.store("reopen")?, &mut launch(), addr).await;
    let client = connect(addr).await?;
    verify(&client, &warm).await?;
    unpublished(&client, &batch).await;
    unpublished(&client, &stream).await;
    assert_eq!(rows(&voters, 4)?, published);
    pool_wire::seed(&client, &batch).await?;
    verify(&client, &batch).await?;
    assert_eq!(upload(&client, &stream).await?, stream.digest.size_bytes);
    pool_wire::cas(&client, &stream).await?;
    for owner in &owners {
        let direct = connect(owner.ready.address).await?;
        for item in [&warm, &batch, &stream] {
            pool_wire::cas(&direct, item).await?;
        }
    }
    let status = process::output(
        service("quorum-status").env(ACKS, "3").arg(&config),
        START,
        CAPTURE,
    )?;
    assert!(status.status.success(), "{status:?}");
    let report: Value = serde_json::from_slice(&status.stdout)?;
    assert_eq!(report["acks"], 3);
    assert_eq!(report["repairs"], 0);
    assert_eq!(report["objects"], 3);
    assert_eq!(report["actions"], 2);
    drop(client);
    live.process.stop().await;
    for mut owner in owners {
        assert!(owner.terminate(START)?.status.success());
    }
    voters.stop().await;
    Ok(())
}

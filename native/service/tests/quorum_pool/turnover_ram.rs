//! A resident CAS object cannot outlive its authority to serve routed reads.
use super::{
    CALL, CAPTURE, Result, START, TestRoot, api, catalog::Catalog, connect, process, rpc, service,
    wire::google::bytestream as bs,
};
use rpc::{Blob, Client};
use serde_json::Value;
use std::{net::SocketAddrV4, path::Path, process::Command, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use tonic::{Code, Request, Status, transport::Channel};

fn run(command: &mut Command) -> Vec<u8> {
    let output = process::output(command, START, CAPTURE).expect("bounded operator command");
    assert!(output.status.success(), "{command:?}: {output:?}");
    output.stdout
}

fn operator(verb: &str, config: &Path) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2").arg(config);
    command
}

fn turnover(config: &Path, verb: &str, revision: i64) -> Command {
    let mut command = service("quorum-turnover");
    command
        .env("FORGE_MIRROR_ACKS", "2")
        .arg(verb)
        .arg(config)
        .args(["1", &revision.to_string()]);
    command
}

fn state(config: &Path, objects: u64, repairs: u64) -> i64 {
    let status: Value =
        serde_json::from_slice(&run(&mut operator("quorum-status", config))).unwrap();
    assert_eq!(status["generation"], 1);
    assert_eq!(status["acks"], 2);
    assert_eq!(status["objects"], objects);
    assert_eq!(status["repairs"], repairs);
    let revision = status["revision"].as_i64().unwrap();
    assert!(revision > 0);
    revision
}

fn receipt(config: &Path, revision: i64, target: &Blob) -> Option<i64> {
    let page: Value = serde_json::from_slice(&run(
        operator("quorum-inventory", config).args(["receipts", "2", "-"])
    ))
    .unwrap();
    assert_eq!(page["schema"], "forge-quorum-inventory-v1");
    assert_eq!(page["kind"], "receipts");
    assert_eq!(page["placement_revision"], revision);
    assert_eq!(page["remaining"], 0);
    assert!(page["next_cursor"].is_null());
    match page["entries"].as_array().unwrap().as_slice() {
        [] => None,
        [row] => {
            assert_eq!(row["sha256"], target.digest.hash);
            assert_eq!(row["size"], target.digest.size_bytes.to_string());
            Some(row["mod_revision"].as_str().unwrap().parse().unwrap())
        }
        rows => panic!("unexpected receipt inventory {rows:?}"),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Ram {
    keys: u64,
    bytes: u64,
    hits: u64,
    misses: u64,
    fills: u64,
    evictions: u64,
}

async fn ram(address: SocketAddrV4) -> Result<Ram> {
    timeout(CALL, async {
        let mut stream = TcpStream::connect(address).await?;
        stream
            .write_all(
                format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await?;
        let mut text = String::new();
        stream.take(16385).read_to_string(&mut text).await?;
        assert!(text.len() <= 16384 && text.starts_with("HTTP/1.1 200 "));
        let count = |suffix| {
            let prefix = format!("forge_cache_frontend_ram_{suffix} ");
            let mut values = text.lines().filter_map(|line| line.strip_prefix(&prefix));
            let value = values.next().unwrap_or_else(|| panic!("missing {prefix}"));
            assert!(values.next().is_none(), "duplicate {prefix}");
            value.parse::<u64>().unwrap()
        };
        Ok(Ram {
            keys: count("resident_keys"),
            bytes: count("resident_bytes"),
            hits: count("hits_total"),
            misses: count("misses_total"),
            fills: count("verified_fills_total"),
            evictions: count("evictions_total"),
        })
    })
    .await?
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(CALL);
    request
}

async fn upload_status(
    channel: &Channel,
    blob: &Blob,
) -> std::result::Result<bs::QueryWriteStatusResponse, Status> {
    Ok(rpc::rpc_deadline(
        CALL,
        bs::byte_stream_client::ByteStreamClient::new(channel.clone()).query_write_status(request(
            bs::QueryWriteStatusRequest {
                resource_name: blob.upload_name("space-test"),
            },
        )),
    )
    .await?
    .into_inner())
}

async fn stream(
    channel: &Channel,
    blob: &Blob,
    offset: usize,
    limit: usize,
    present: bool,
) -> Result<()> {
    timeout(CALL, async {
        let mut client = bs::byte_stream_client::ByteStreamClient::new(channel.clone())
            .max_decoding_message_size(64 << 10);
        let reply = client
            .read(request(bs::ReadRequest {
                resource_name: format!("blobs/{}/{}", blob.digest.hash, blob.digest.size_bytes),
                read_offset: offset as i64,
                read_limit: limit as i64,
            }))
            .await;
        if !present {
            return match reply {
                Err(status) => rpc::expect_code::<()>(Err(status), Code::NotFound),
                Ok(reply) => rpc::expect_code(reply.into_inner().message().await, Code::NotFound),
            };
        }
        let end = if limit == 0 {
            blob.bytes.len()
        } else {
            offset + limit
        };
        let mut expected = &blob.bytes[offset..end];
        let mut data = reply?.into_inner();
        while let Some(frame) = data.message().await? {
            assert!(!frame.data.is_empty());
            expected = expected
                .strip_prefix(frame.data.as_ref())
                .expect("exact stream bytes");
        }
        assert!(expected.is_empty(), "short stream");
        Ok(())
    })
    .await?
}

async fn read_hot(
    client: &Client,
    channel: &Channel,
    addr: SocketAddrV4,
    blob: &Blob,
) -> Result<Ram> {
    let prior = ram(addr).await?;
    assert_eq!((prior.keys, prior.bytes), (1, blob.bytes.len() as u64));
    client.read(&[blob], &[]).await?;
    stream(channel, blob, 0, 0, true).await?;
    stream(channel, blob, 37, 113, true).await?;
    let hot = ram(addr).await?;
    assert_eq!(
        hot,
        Ram {
            hits: prior.hits + 3,
            ..prior
        }
    );
    Ok(hot)
}

fn reopen(root: &TestRoot, slot: usize, address: SocketAddrV4) -> Result<crate::support::Service> {
    let path = root.path().join(format!("owner-{slot}"));
    let mut command = root.owner(&path, address.port());
    command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    let service = root.start(command, START)?;
    assert_eq!(service.ready.address, address);
    Ok(service)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn retired_receipts_fence_all_reads_on_the_same_warm_router() -> Result<()> {
    timeout(Duration::from_secs(120), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = Catalog::start(&root).await;
    assert_eq!(catalog.owners.len(), 3);
    let config = &catalog.config;
    let mut router = root.start(
        {
            let mut command = operator("quorum-router", config);
            command
                .arg("0")
                .env("FORGE_FRONTEND_RAM_BYTES", "65536")
                .env("FORGE_FRONTEND_RAM_ADMISSION", "first-hit")
                .env("FORGE_INVENTORY_PORT", "0");
            command
        },
        START,
    )?;
    let client = Client::connect(&router).await?;
    let channel = connect(router.ready.address).await?;
    let addr = router.ready.inventory.unwrap();
    let target = Blob::new((0..8192).map(|i| (i % 251) as u8).collect());

    assert_eq!(client.write(&target).await?, target.digest.size_bytes);
    let base = state(config, 1, 0);
    let created = receipt(config, base, &target).expect("initial live receipt");
    run(&mut turnover(config, "enable", base));
    let enabled = state(config, 1, 0);
    assert!(enabled > base);
    let empty = ram(addr).await?;
    assert_eq!(
        (empty.keys, empty.bytes, empty.hits, empty.fills),
        (0, 0, 0, 0)
    );
    client.verify(&[&target], &[]).await?;
    assert_eq!(ram(addr).await?.fills, 1);
    read_hot(&client, &channel, addr, &target).await?;
    let status = upload_status(&channel, &target).await?;
    assert!(status.complete);
    assert_eq!(status.committed_size, target.digest.size_bytes);

    run(turnover(config, "mark", enabled).args([
        target.digest.hash.clone(),
        target.digest.size_bytes.to_string(),
        created.to_string(),
    ]));
    let marked = state(config, 1, 0);
    assert!(marked > enabled);
    rpc::expect_code(client.write(&target).await, Code::FailedPrecondition)?;
    assert_eq!(receipt(config, marked, &target), Some(created));
    let marked_hot = read_hot(&client, &channel, addr, &target).await?;

    assert_eq!(run(&mut turnover(config, "retire", marked)), b"retired=1\n");
    let retired = state(config, 0, 0);
    assert!(retired > marked);
    assert_eq!(receipt(config, retired, &target), None);
    // Check routed visibility while all three old physical copies still exist.
    for owner in &catalog.owners {
        Client::connect(owner)
            .await?
            .verify(&[&target], &[])
            .await?;
    }
    client.verify(&[], &[&target]).await?;
    stream(&channel, &target, 0, 0, false).await?;
    stream(&channel, &target, 37, 113, false).await?;
    rpc::expect_code(upload_status(&channel, &target).await, Code::NotFound)?;

    let action = rpc::digest(b"must not refer to retired RAM bytes");
    let output = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "retired.out".into(),
            digest: Some(target.digest.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    rpc::expect_code(
        client.update(&action, &output).await,
        Code::FailedPrecondition,
    )?;
    rpc::expect_code(client.action(&action).await, Code::NotFound)?;
    assert_eq!(
        ram(addr).await?,
        marked_hot,
        "retired bytes should still be resident"
    );

    let addresses = [
        catalog.owners[0].ready.address,
        catalog.owners[2].ready.address,
    ];
    for slot in [0, 2] {
        let owner = &mut catalog.owners[slot];
        assert!(owner.terminate(START)?.status.success());
        assert!(
            timeout(CALL, TcpStream::connect(owner.ready.address))
                .await?
                .is_err()
        );
    }
    rpc::expect_code(client.write(&target).await, Code::Unavailable)?;
    assert_eq!(state(config, 0, 0), retired);
    assert_eq!(receipt(config, retired, &target), None);
    client.read(&[], &[&target]).await?;
    assert_eq!(ram(addr).await?, marked_hot);

    // Restore only slot two, with its old manifest removed offline. The
    // router has RAM and one old local copy, but a new successful upload must
    // also write this formerly absent copy before recreating the receipt.
    let purged = run(service("maintenance")
        .arg("evict")
        .arg(root.path().join("owner-2"))
        .arg(&target.digest.hash));
    assert!(purged.starts_with(b"evicted=1 invalidations=0 "));
    catalog.owners[2] = reopen(&root, 2, addresses[1])?;
    let restored = Client::connect(&catalog.owners[2]).await?;
    restored.verify(&[], &[&target]).await?;
    // Use a fresh writer to avoid retrying a mutation against transport
    // state from the failed one-owner wave. Keep the original reader alive.
    let mut writer = root.start(
        {
            let mut command = operator("quorum-router", config);
            command.arg("0");
            command
        },
        START,
    )?;
    let admit = Client::connect(&writer).await?;
    assert_eq!(admit.write(&target).await?, target.digest.size_bytes);
    restored.verify(&[&target], &[]).await?;
    assert_eq!(state(config, 1, 1), retired);
    let recreated = receipt(config, retired, &target).unwrap();
    assert!(recreated > retired && recreated > created);
    assert_eq!(ram(addr).await?, marked_hot);
    let status = upload_status(&connect(writer.ready.address).await?, &target).await?;
    assert!(status.complete);
    assert_eq!(status.committed_size, target.digest.size_bytes);
    read_hot(&client, &channel, addr, &target).await?;

    assert!(writer.terminate(START)?.status.success());
    assert!(router.terminate(START)?.status.success());
    catalog.owners[0] = reopen(&root, 0, addresses[0])?;
    catalog.stop().await;
    Ok(())
}

//! A live edge must reject a different authority even when the replacement
//! serves the same owner identities, membership generation and TCP port.
use super::*;
use crate::restart_ports::{release, reserve};
use tonic::{Code, Status};

const WRONG_AUTHORITY: &str = "wrong storage member";

fn edge_command(path: &Path, mode: &str, authority_port: u16) -> Command {
    let mut command = cli(path, mode);
    command.arg("0").arg(authority_port.to_string());
    command
}

fn refuse_start(root: &TestRoot, path: &Path, authority_port: u16) {
    let error = match root.start(
        edge_command(path, "cluster-live-edge", authority_port),
        START,
    ) {
        Ok(_) => panic!("live edge accepted the wrong action authority"),
        Err(error) => error,
    };
    let exit = error.exit.as_ref().unwrap_or_else(|| panic!("{error}"));
    assert_eq!(exit.status.code(), Some(1), "{error}");
    assert!(
        exit.stdout.is_empty(),
        "refused edge announced readiness: {error}"
    );
    assert!(error.cleanup_error.is_none(), "{error}");
}

async fn get_action(client: &Channel, key: &Digest) -> Result<ActionResult, Status> {
    ActionCacheClient::new(client.clone())
        .get_action_result(GetActionResultRequest {
            action_digest: Some(key.clone()),
            digest_function: 1,
            ..Default::default()
        })
        .await
        .map(tonic::Response::into_inner)
}

async fn put_action(
    client: &Channel,
    key: &Digest,
    value: &ActionResult,
) -> Result<ActionResult, Status> {
    ActionCacheClient::new(client.clone())
        .update_action_result(UpdateActionResultRequest {
            action_digest: Some(key.clone()),
            action_result: Some(value.clone()),
            digest_function: 1,
            ..Default::default()
        })
        .await
        .map(tonic::Response::into_inner)
}

async fn batch_write(client: &Channel, blob: &Blob) -> Result<(), Status> {
    let reply = ContentAddressableStorageClient::new(client.clone())
        .batch_update_blobs(BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(blob.digest.clone()),
                data: blob.bytes.clone(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await?
        .into_inner();
    let [row]: [_; 1] = reply.responses.try_into().expect("one batch response");
    assert_eq!(row.digest.as_ref(), Some(&blob.digest));
    if let Some(status) = row.status
        && status.code != 0
    {
        return Err(Status::new(Code::from_i32(status.code), status.message));
    }
    Ok(())
}

async fn stream_write(client: &Channel, blob: &Blob) -> Result<i64, Status> {
    let frame = WriteRequest {
        resource_name: format!(
            "uploads/edge-identity/blobs/{}/{}",
            blob.digest.hash, blob.digest.size_bytes
        ),
        finish_write: true,
        data: blob.bytes.clone(),
        ..Default::default()
    };
    Ok(ByteStreamClient::new(client.clone())
        .write(tokio_stream::iter([frame]))
        .await?
        .into_inner()
        .committed_size)
}

async fn expect_wrong_authority<T: std::fmt::Debug>(
    operation: &'static str,
    call: impl AsyncFn() -> Result<T, Status>,
) {
    timeout(START, async {
        loop {
            let error = call()
                .await
                .expect_err("live edge accepted the wrong action authority");
            assert_eq!(error.code(), Code::Unavailable, "{operation}: {error}");
            if error.message() == WRONG_AUTHORITY {
                return;
            }
            // Wait for an explicit refusal from the reconnected path.
            // A transport failure alone says nothing about the identity.
            sleep(POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{operation} never returned an authority identity refusal"));
}

async fn batch_read(client: &Channel, blob: &Blob) -> Result<(), Status> {
    let reply = ContentAddressableStorageClient::new(client.clone())
        .batch_read_blobs(BatchReadBlobsRequest {
            digest_function: 1,
            digests: vec![blob.digest.clone()],
            ..Default::default()
        })
        .await?
        .into_inner();
    let [row]: [_; 1] = reply.responses.try_into().expect("one batch response");
    assert_eq!(row.digest.as_ref(), Some(&blob.digest));
    if let Some(status) = row.status
        && status.code != 0
    {
        assert!(row.data.is_empty());
        return Err(Status::new(Code::from_i32(status.code), status.message));
    }
    assert_eq!(row.data.as_ref(), blob.bytes.as_slice());
    Ok(())
}

async fn wait_for_action(client: &Channel, key: &Digest, expected: &ActionResult) {
    timeout(START, async {
        loop {
            match get_action(client, key).await {
                Ok(value) => {
                    assert_eq!(&value, expected);
                    return;
                }
                Err(error) if error.code() == Code::Unavailable => sleep(POLL).await,
                Err(error) => panic!("action after authority restart: {error}"),
            }
        }
    })
    .await
    .expect("live edge did not reconnect to the original authority");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let path = root.store("original-actions").unwrap();
    let other = root.store("unrelated-actions").unwrap();
    let initial = Placement::initial(1).unwrap();
    let expanded = initial.append(WEIGHT).unwrap();
    let (
        seed,
        [
            [stale_batch, stale_stream],
            [swapped_root_write, _],
            [control_batch, control_stream],
            _,
        ],
        _,
    ) = corpus(&expanded);
    let blob = &seed[0];
    assert!(blob.moves);
    let [authority_port] = reserve::<1>().expect("reserve reused authority port");
    let start_group = |name: &str| {
        std::array::from_fn::<_, 3, _>(|i| {
            owner(&root, &root.store(&format!("{name}-{i}")).unwrap(), 0)
        })
    };
    let sources = start_group("source");
    let targets = start_group("target");
    let ports = |group: &[Service; 3]| group.each_ref().map(|owner| owner.ready.address.port());
    let groups = [ports(&sources), ports(&targets)];
    let mut live = router(&root, &path, release(authority_port), &groups[..1]);
    let address = live.ready.address;
    let other_service = router(&root, &other, 0, &groups[..1]);
    let members = path.join("members.v1");
    let initial_members = fs::read(&members).unwrap();
    assert_eq!(fs::read(other.join("members.v1")).unwrap(), initial_members);
    let placement = path.join("placement.v1");

    let edge = root
        .start(
            edge_command(&path, "cluster-live-edge", address.port()),
            START,
        )
        .expect("start the live edge against its enrolled authority");
    let client = channel(edge.ready.address);
    write(&client, std::slice::from_ref(blob)).await;
    let name = b"same action key in two independent stores";
    let key = Digest {
        hash: format!("{:x}", Sha256::digest(name)),
        size_bytes: name.len() as i64,
    };
    let original = ActionResult {
        exit_code: 11,
        stdout_digest: Some(blob.digest.clone()),
        ..Default::default()
    };
    let decoy = ActionResult {
        exit_code: 22,
        ..original.clone()
    };
    assert_eq!(
        put_action(&client, &key, &original).await.unwrap(),
        original
    );
    let other_client = channel(other_service.ready.address);
    assert_eq!(
        put_action(&other_client, &key, &decoy).await.unwrap(),
        decoy
    );
    refuse_start(&root, &path, other_service.ready.address.port());
    action_at(&client, &key, &original).await;

    let static_edge = root
        .start(edge_command(&path, "cluster-edge", address.port()), START)
        .expect("start static edge");
    assert!(matches!(
        File::open(&placement).unwrap().try_lock(),
        Err(TryLockError::WouldBlock)
    ));
    let mut growth = grow(&path, 1, groups[1]);
    let error = timeout(MIGRATION, growth.wait())
        .await
        .expect("static edge must cause a bounded refusal")
        .expect_err("growth succeeded while the static edge was live");
    assert!(error.to_string().contains("live growth refused"), "{error}");
    inspect(&path, 1, &groups[..1], &initial).await;
    assert_eq!(fs::read(&members).unwrap(), initial_members);
    for target in &targets {
        read(&channel(target.ready.address), &[(blob, false)]).await;
    }
    stop(static_edge);

    // Exercise the same Busy path with the correct listening authority
    // and prove both wire methods actually commit to each old owner.
    let busy = File::open(&placement).unwrap();
    busy.try_lock().unwrap();
    batch_write(&client, &control_batch)
        .await
        .expect("accept a batch through the correct authority while busy");
    assert_eq!(
        stream_write(&client, &control_stream)
            .await
            .expect("accept a stream through the correct authority while busy"),
        control_stream.digest.size_bytes
    );
    batch_read(&client, &control_stream)
        .await
        .expect("read through the correct authority while busy");
    action_at(&client, &key, &original).await;
    busy.unlock().expect("release the placement lock");
    for source in &sources {
        read(
            &channel(source.ready.address),
            &[(&control_batch, true), (&control_stream, true)],
        )
        .await;
    }

    drop(other_client);
    stop(other_service);
    let exit = live.crash(START).expect("kill and reap original authority");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    let replacement = router(&root, &other, address.port(), &groups[..1]);
    let decoy_client = channel(address);
    action_at(&decoy_client, &key, &decoy).await;
    refuse_start(&root, &path, address.port());
    // A read on the existing edge still has a valid local placement lease.
    read(&client, &[(blob, true)]).await;

    // Force the busy/forwarding path without changing either configuration.
    // The listening replacement has the same owner pins and action key.
    let busy = File::open(&placement).unwrap();
    busy.try_lock().unwrap();
    expect_wrong_authority("action lookup", async || get_action(&client, &key).await).await;
    expect_wrong_authority("action update", async || {
        put_action(&client, &key, &original).await
    })
    .await;
    expect_wrong_authority("batch write", async || {
        batch_write(&client, &stale_batch).await
    })
    .await;
    expect_wrong_authority("ByteStream write", async || {
        stream_write(&client, &stale_stream).await
    })
    .await;
    expect_wrong_authority("busy read", async || batch_read(&client, blob).await).await;
    action_at(&decoy_client, &key, &decoy).await;
    for source in &sources {
        read(
            &channel(source.ready.address),
            &[(&stale_batch, false), (&stale_stream, false)],
        )
        .await;
    }
    busy.unlock().expect("release the placement lock");
    drop(decoy_client);
    stop(replacement);

    let restored = router(&root, &path, address.port(), &groups[..1]);
    wait_for_action(&client, &key, &original).await;
    let previous = path.with_file_name("saved-original-actions");
    fs::rename(&path, &previous).unwrap();
    fs::create_dir(&path).unwrap();
    // Even though both placement files resolve to their original inodes,
    // the original directory identity is gone from the configured path.
    for name in ["placement.v1", "members.v1"] {
        fs::hard_link(previous.join(name), path.join(name)).unwrap();
    }
    action_at(&channel(address), &key, &original).await;
    batch_read(&client, blob)
        .await
        .expect_err("live edge served a route from the replaced directory");
    stream_write(&client, &swapped_root_write)
        .await
        .expect_err("live edge wrote through a replaced directory");
    for source in &sources {
        read(
            &channel(source.ready.address),
            &[(&swapped_root_write, false)],
        )
        .await;
    }
    fs::remove_dir_all(&path).unwrap();
    fs::rename(previous, &path).unwrap();
    read(&client, &[(blob, true)]).await;

    let mut retry = grow(&path, 1, groups[1]);
    timeout(MIGRATION, retry.wait())
        .await
        .expect("growth retry deadline")
        .expect("live edge must permit rollout after the static edge stops");
    inspect(&path, 2, &groups, &expanded).await;
    action_at(&client, &key, &original).await;
    for target in &targets {
        read(&channel(target.ready.address), &[(blob, true)]).await;
    }

    drop(client);
    stop(edge);
    stop(restored);
    sources.into_iter().chain(targets).for_each(stop);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_edge_rejects_reused_authority_port_and_replaced_action_directory() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("live edge identity fixture deadline");
}

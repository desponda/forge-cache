//! A live edge must reject a different authority even when the replacement
//! serves the same owner identities, membership generation and TCP port.
use super::*;
use tonic::{Code, Status};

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

async fn refuse_batch_write(client: &Channel, blob: &Blob) {
    let response = ContentAddressableStorageClient::new(client.clone())
        .batch_update_blobs(BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(blob.digest.clone()),
                data: blob.bytes.clone(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await;
    if let Ok(reply) = response {
        let rows = reply.into_inner().responses;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].digest.as_ref(), Some(&blob.digest));
        assert_ne!(
            rows[0].status.as_ref().map_or(0, |status| status.code),
            0,
            "live edge acknowledged a stale batch write"
        );
    }
}

async fn refuse_stream_write(client: &Channel, blob: &Blob) {
    ByteStreamClient::new(client.clone())
        .write(tokio_stream::iter([WriteRequest {
            resource_name: format!(
                "uploads/edge-identity/blobs/{}/{}",
                blob.digest.hash, blob.digest.size_bytes
            ),
            finish_write: true,
            data: blob.bytes.clone(),
            ..Default::default()
        }]))
        .await
        .expect_err("live edge acknowledged a stale ByteStream write");
}

async fn refuse_read(client: &Channel, blob: &Blob) {
    let response = ContentAddressableStorageClient::new(client.clone())
        .batch_read_blobs(BatchReadBlobsRequest {
            digest_function: 1,
            digests: vec![blob.digest.clone()],
            ..Default::default()
        })
        .await;
    if let Ok(reply) = response {
        let rows = reply.into_inner().responses;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].digest.as_ref(), Some(&blob.digest));
        assert_ne!(
            rows[0].status.as_ref().map_or(0, |status| status.code),
            0,
            "live edge served a route from the replaced directory"
        );
        assert!(rows[0].data.is_empty());
    }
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
    let (seed, [[stale_batch, stale_stream], [swapped_root_write, _], _, _], _) = corpus(&expanded);
    let blob = &seed[0];
    assert!(blob.moves);
    let start_group = |name: &str| {
        std::array::from_fn::<_, 3, _>(|i| {
            owner(&root, &root.store(&format!("{name}-{i}")).unwrap(), 0)
        })
    };
    let sources = start_group("source");
    let targets = start_group("target");
    let ports = |group: &[Service; 3]| group.each_ref().map(|owner| owner.ready.address.port());
    let groups = [ports(&sources), ports(&targets)];
    let mut live = router(&root, &path, 0, &groups[..1]);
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
    get_action(&client, &key)
        .await
        .expect_err("edge returned the unrelated authority's action");
    put_action(&client, &key, &original)
        .await
        .expect_err("edge overwrote the unrelated authority's action");
    refuse_batch_write(&client, &stale_batch).await;
    refuse_stream_write(&client, &stale_stream).await;
    action_at(&decoy_client, &key, &decoy).await;
    for source in &sources {
        read(
            &channel(source.ready.address),
            &[(&stale_batch, false), (&stale_stream, false)],
        )
        .await;
    }
    drop(busy);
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
    refuse_read(&client, blob).await;
    refuse_stream_write(&client, &swapped_root_write).await;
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

    stop(edge);
    stop(restored);
    sources.into_iter().chain(targets).for_each(stop);
}

#[tokio::test]
async fn live_edge_rejects_reused_authority_port_and_replaced_action_directory() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("live edge identity fixture deadline");
}

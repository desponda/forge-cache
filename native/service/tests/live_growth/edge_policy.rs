//! Bind delegation to the authority's ACK policy and reject an offline
//! replacement that changes a pinned owner identity.
use super::*;
use tonic::{Code, Status};

const WRONG_POLICY: &str = "wrong storage member";
const WRONG_GENERATION: &str = "edge membership changed unexpectedly";

fn authority(
    root: &TestRoot,
    path: &Path,
    port: u16,
    ports: [u16; 3],
    acknowledgements: u8,
) -> Service {
    let mut command = root.router(path, port, &[ports]);
    command.env("FORGE_MIRROR_ACKS", acknowledgements.to_string());
    let service = root.start(command, START).expect("start action authority");
    if port != 0 {
        assert_eq!(service.ready.address.port(), port);
    }
    service
}

fn edge(path: &Path, port: u16, acknowledgements: u8) -> Command {
    let mut command = cli(path, "cluster-live-edge");
    command
        .arg("0")
        .arg(port.to_string())
        .env("FORGE_MIRROR_ACKS", acknowledgements.to_string());
    command
}

fn refuse_start(root: &TestRoot, command: Command) {
    let error = match root.start(command, START) {
        Ok(_) => panic!("live edge accepted a mismatched acknowledgement policy"),
        Err(error) => error,
    };
    let exit = error.exit.as_ref().unwrap_or_else(|| panic!("{error}"));
    assert_eq!(exit.status.code(), Some(1), "{error}");
    assert!(exit.stdout.is_empty(), "{error}");
    assert!(
        exit.stderr
            .contains("action authority differs from edge placement or port"),
        "{error}"
    );
    assert!(error.cleanup_error.is_none(), "{error}");
}

async fn batch(client: &Channel, blob: &Blob) -> Result<(), Status> {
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

async fn stream(client: &Channel, blob: &Blob) -> Result<i64, Status> {
    let frame = WriteRequest {
        resource_name: format!(
            "uploads/edge-policy/blobs/{}/{}",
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

async fn expect_policy_refusal<T: std::fmt::Debug>(
    operation: &str,
    call: impl AsyncFn() -> Result<T, Status>,
) {
    timeout(START, async {
        loop {
            let error = call()
                .await
                .expect_err("a stale edge mutated the changed-policy authority");
            assert_eq!(error.code(), Code::Unavailable, "{operation}: {error}");
            if error.message() == WRONG_POLICY {
                break;
            }
            // A temporary disconnection cannot satisfy the assertion.
            sleep(POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{operation} never returned a policy identity refusal"));
}

fn expect_generation_refusal(error: Status) {
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    assert_eq!(error.message(), WRONG_GENERATION);
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("policy-actions").unwrap();
    let dirs = std::array::from_fn::<_, 3, _>(|i| root.store(&format!("owner-{i}")).unwrap());
    let owners = dirs.each_ref().map(|path| owner(&root, path, 0));
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let initial = Placement::initial(1).unwrap();
    let (
        seed,
        [
            [blocked_batch, blocked_stream],
            [after_replace, control],
            _,
            _,
        ],
        _,
    ) = corpus(&initial.append(WEIGHT).unwrap());
    let known = &seed[0];

    let strict = authority(&root, &actions, 0, ports, 3);
    let port = strict.ready.address.port();
    let members = actions.join("members.v1");
    let original_members = fs::read(&members).unwrap();
    let old_edge = root
        .start(edge(&actions, port, 3), START)
        .expect("start a matching strict edge");
    let stale = channel(old_edge.ready.address);
    write(&stale, std::slice::from_ref(known)).await;
    let name = b"edge-policy action";
    let key = Digest {
        hash: format!("{:x}", Sha256::digest(name)),
        size_bytes: name.len() as i64,
    };
    let action = ActionResult {
        exit_code: 11,
        stdout_digest: Some(known.digest.clone()),
        ..Default::default()
    };
    assert_eq!(put_action(&stale, &key, &action).await.unwrap(), action);
    refuse_start(&root, edge(&actions, port, 2));
    stop(strict);

    let quorum = authority(&root, &actions, port, ports, 2);
    inspect(&actions, 1, &[ports], &initial).await;
    assert_eq!(fs::read(&members).unwrap(), original_members);
    refuse_start(&root, edge(&actions, port, 3));
    let quorum_edge = root
        .start(edge(&actions, port, 2), START)
        .expect("start a matching two-ack edge");
    let current = channel(quorum_edge.ready.address);
    write(&current, std::slice::from_ref(&control)).await;
    read(&stale, &[(known, true)]).await;

    expect_policy_refusal("batch upload", async || batch(&stale, &blocked_batch).await).await;
    expect_policy_refusal("ByteStream upload", async || {
        stream(&stale, &blocked_stream).await
    })
    .await;
    let changed = ActionResult {
        exit_code: 22,
        ..action.clone()
    };
    expect_policy_refusal("action update", async || {
        put_action(&stale, &key, &changed).await
    })
    .await;
    action_at(&current, &key, &action).await;
    let unchanged = [
        (known, true),
        (&control, true),
        (&blocked_batch, false),
        (&blocked_stream, false),
    ];
    for member in &owners {
        read(&channel(member.ready.address), &unchanged).await;
    }
    drop(current);
    stop(quorum_edge);
    stop(quorum);

    // Restore the old edge's strict policy on the same port after replacing
    // one member. The offline generation is the only new fencing condition.
    owners.into_iter().for_each(stop);
    let replacement = root.store("rebuilt-owner").unwrap();
    let mut command = cli(&actions, "rebuild");
    command
        .arg(ports[2].to_string())
        .arg(&dirs[0])
        .arg(&dirs[1])
        .arg(&replacement)
        .env("FORGE_MAX_BYTES", (16 << 20).to_string())
        .env("FORGE_MAX_OBJECTS", "1024")
        .env("FORGE_MAX_PARTS", "4096");
    let mut rebuild = Process::start(&mut command, &actions).expect("spawn offline rebuild");
    let report = timeout(MIGRATION, rebuild.wait())
        .await
        .expect("offline rebuild deadline")
        .expect("offline replacement succeeds with the live edge idle");
    assert_eq!(report, "generation=2 rebuilt=2\n");
    inspect(&actions, 2, &[ports], &initial).await;
    assert_ne!(fs::read(&members).unwrap(), original_members);
    let paths = [&dirs[0], &dirs[1], &replacement];
    let owners = std::array::from_fn::<_, 3, _>(|i| owner(&root, paths[i], ports[i]));
    let restored = authority(&root, &actions, port, ports, 3);
    let fresh_edge = root
        .start(edge(&actions, port, 3), START)
        .expect("start a fresh edge on the rebuilt generation");
    let fresh = channel(fresh_edge.ready.address);
    read(&fresh, &unchanged).await;
    action_at(&fresh, &key, &action).await;

    let get = ContentAddressableStorageClient::new(stale.clone())
        .batch_read_blobs(BatchReadBlobsRequest {
            digest_function: 1,
            digests: vec![known.digest.clone()],
            ..Default::default()
        })
        .await
        .expect_err("the old edge silently adopted the offline replacement");
    expect_generation_refusal(get);
    expect_generation_refusal(
        batch(&stale, &after_replace)
            .await
            .expect_err("the old edge wrote after offline replacement"),
    );
    for member in &owners {
        read(&channel(member.ready.address), &[(&after_replace, false)]).await;
    }
    batch(&fresh, &after_replace)
        .await
        .expect("the fresh edge can write on generation two");
    for member in &owners {
        read(&channel(member.ready.address), &[(&after_replace, true)]).await;
    }

    drop(fresh);
    drop(stale);
    stop(fresh_edge);
    stop(old_edge);
    stop(restored);
    owners.into_iter().for_each(stop);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_edge_fences_ack_policy_and_offline_member_replacement() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("live edge policy fixture deadline");
}

//! A two-ack live edge follows an append and leaves repair debt at its
//! authority while continuing verified reads on the surviving placement.
use super::*;
use std::fs::File;
use tonic::Status;
use wire::build::bazel::remote::execution::v2::BatchReadBlobsResponse;

fn start_edge(root: &TestRoot, actions: &Path, authority_port: u16) -> Service {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("FORGE_MIRROR_ACKS", "2")
        .arg("cluster-live-edge")
        .arg(actions)
        .arg("0")
        .arg(authority_port.to_string());
    root.start(command, START)
        .expect("start a live edge with matching two-copy policy")
}

fn moving_probe(model: &Placement) -> Blob {
    for nonce in 0..128_u32 {
        let mut bytes = vec![0x92; BLOB_BYTES];
        bytes[..4].copy_from_slice(&nonce.to_le_bytes());
        let hash = Sha256::digest(&bytes);
        let key = hash.into();
        if model.route(&key) == 1 {
            return Blob {
                key,
                digest: Digest {
                    hash: format!("{hash:x}"),
                    size_bytes: BLOB_BYTES as i64,
                },
                bytes,
            };
        }
    }
    panic!("no fresh digest assigned to the appended group");
}

async fn try_read(client: &Channel, blob: &Blob) -> Result<BatchReadBlobsResponse, Status> {
    ContentAddressableStorageClient::new(client.clone())
        .batch_read_blobs(BatchReadBlobsRequest {
            digests: vec![blob.digest.clone()],
            digest_function: 1,
            ..Default::default()
        })
        .await
        .map(tonic::Response::into_inner)
}

async fn read_after_reconnect(client: &Channel, blob: &Blob) {
    timeout(REPAIR, async {
        loop {
            match try_read(client, blob).await {
                Ok(reply) => {
                    let [row]: [_; 1] = reply.responses.try_into().expect("one read response");
                    assert_eq!(row.digest.as_ref(), Some(&blob.digest));
                    assert_eq!(row.compressor, 0);
                    assert_eq!(row.status.as_ref().map_or(0, |s| s.code), 0, "{row:?}");
                    assert_eq!(row.data.as_ref(), blob.bytes);
                    return;
                }
                Err(error) if error.code() == Code::Unavailable => sleep(POLL).await,
                Err(error) => panic!("delegated read after authority restart: {error}"),
            }
        }
    })
    .await
    .expect("the existing live edge reconnected to its authority");
}

fn hold_placement(actions: &Path) -> File {
    let guard = File::open(actions.join("placement.v1")).unwrap();
    guard
        .try_lock()
        .expect("no edge request holds the placement");
    guard
}

async fn refuse_write(client: &Channel, blob: &Blob) {
    let frame = WriteRequest {
        resource_name: format!(
            "uploads/edge-no-quorum/blobs/{}/{}",
            blob.digest.hash, blob.digest.size_bytes
        ),
        finish_write: true,
        data: blob.bytes.clone(),
        ..Default::default()
    };
    let error = ByteStreamClient::new(client.clone())
        .write(tokio_stream::iter([frame]))
        .await
        .expect_err("the edge acknowledged a write with two members stopped");
    assert_eq!(error.code(), Code::Unavailable, "{error}");
}

async fn pending_entries(actions: &Path) -> u64 {
    loop {
        let output = match cli("repair-status", actions, &[], START).await {
            Ok(output) => output,
            Err(error)
                if error.to_string().contains("repair status busy")
                    || error
                        .to_string()
                        .contains("action store busy or unavailable") =>
            {
                sleep(POLL).await;
                continue;
            }
            Err(error) => panic!("read the authority repair ledger: {error}"),
        };
        let report: Value = serde_json::from_str(&output).unwrap();
        assert_eq!(report["version"], 1, "{report}");
        assert_eq!(report["generation"], "2", "{report}");
        let entries = report["entries"].as_u64().expect("repair entry count");
        assert!(entries <= 2, "{report}");
        let bytes = entries * BLOB_BYTES as u64;
        assert_eq!(report["logical_bytes"], bytes, "{report}");
        assert_eq!(
            report["groups"],
            json!([
                { "group": 0, "entries": 0, "logical_bytes": 0 },
                { "group": 1, "entries": entries, "logical_bytes": bytes }
            ]),
            "{report}"
        );
        return entries;
    }
}

fn check_durable_debt(actions: &Path, committed: &[u8], owed: &[&Blob]) {
    assert_eq!(fs::read(actions.join("members.v1")).unwrap(), committed);
    let store =
        Store::open_existing(actions, 16 << 20, 1024, 4096).expect("reopen authority store");
    assert_eq!(
        store.placement_receipt().unwrap(),
        Some((2, Sha256::digest(committed).into()))
    );
    let mut expected: Vec<_> = owed
        .iter()
        .map(|blob| (blob.key, blob.bytes.len() as u64))
        .collect();
    expected.sort_unstable();
    assert_eq!(store.pending_repairs(None).unwrap(), expected);
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("edge-actions").unwrap();
    let initial = Placement::initial(1).unwrap();
    let expanded = initial.append(WEIGHT).unwrap();
    let (stays, seed, admitted_batch, admitted_stream) = corpus(&expanded);
    let denied = moving_probe(&expanded);
    let sources = Group::start(&root, 0);
    let mut targets = Group::start(&root, 1);
    let groups = [sources.ports(), targets.ports()];
    let mut authority = start_authority(&root, &actions, 0, &groups[..1]);
    let address = authority.ready.address;
    let mut edge = start_edge(&root, &actions, address.port());
    let client = channel(edge.ready.address);
    batch(&client, &[&stays, &seed]).await;
    inspect(&actions, 1, &groups[..1], &initial).await;

    let [a, b, c] = groups[1];
    cli(
        "grow-live",
        &actions,
        &["1".to_owned(), WEIGHT.to_string(), format!("{a},{b},{c}")],
        GROW,
    )
    .await
    .expect("append a healthy triple without restarting the edge");
    inspect(&actions, 2, &groups, &expanded).await;
    let committed = fs::read(actions.join("members.v1")).unwrap();
    targets.verify(3, &[(&seed, true), (&stays, false)]).await;

    targets.lose_last();
    batch(&client, &[&admitted_batch]).await;
    upload(&client, &admitted_stream).await;
    let admitted = [(&admitted_batch, true), (&admitted_stream, true)];
    targets.verify(2, &admitted).await;
    sources
        .verify(3, &[(&admitted_batch, false), (&admitted_stream, false)])
        .await;
    // Refresh the original edge to generation two before losing its authority.
    eprintln!("first direct read after expansion");
    read(&client, &admitted).await;

    // The same held lease forces delegation before and after the authority
    // stops. Releasing it must restore direct reads without that authority.
    let busy = hold_placement(&actions);
    eprintln!("forced delegation while the authority serves");
    read(&client, &admitted).await;
    crash(&mut authority);
    let error = try_read(&client, &admitted_batch)
        .await
        .expect_err("a busy edge served a local read with the authority stopped");
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    // A concurrent child launch can retain the shared open file description
    // until exec. Keep a duplicate alive across this one-shot direct read.
    let inherited = busy.try_clone().unwrap();
    busy.unlock().expect("release the placement lock");
    eprintln!("first direct read after authority loss");
    read(&client, &admitted).await;
    drop(inherited);
    check_durable_debt(&actions, &committed, &[&admitted_batch, &admitted_stream]);

    authority = start_authority(&root, &actions, address.port(), &groups);
    assert_eq!(authority.ready.address, address);
    let busy = hold_placement(&actions);
    read_after_reconnect(&client, &admitted_stream).await;
    busy.unlock().expect("release the placement lock");

    let second = targets.owners[1].ready.address;
    crash(&mut targets.owners[1]);
    refuse_write(&client, &denied).await;
    assert_eq!(
        timeout(REPAIR, pending_entries(&actions)).await.unwrap(),
        2,
        "the unacknowledged digest must leave no repair entry"
    );
    // Reopen the second stopped owner's index before recovery can write
    // anything to it. Its two-copy acknowledgements survived the kill.
    {
        let store = Store::open_existing(&targets.paths[1], 16 << 20, 1024, 4096)
            .expect("reopen a stopped acknowledging owner");
        for blob in [&admitted_batch, &admitted_stream] {
            assert_eq!(
                store
                    .get(blob.key, blob.bytes.len() as u64)
                    .unwrap()
                    .as_deref(),
                Some(blob.bytes.as_slice())
            );
        }
        assert!(
            store
                .get(denied.key, denied.bytes.len() as u64)
                .unwrap()
                .is_none()
        );
    }
    // The sole survivor might have received partial writes. Only the two
    // acknowledged digests are required to converge on the returning owners.
    targets.owners[1] = start_owner(&root, &targets.paths[1], second.port(), true);
    assert_eq!(targets.owners[1].ready.address, second);
    targets.restore_last(&root);
    timeout(REPAIR, async {
        while pending_entries(&actions).await != 0 {
            sleep(POLL).await;
        }
    })
    .await
    .expect("all durable repair entries drained after both owners returned");
    targets.verify(3, &admitted).await;
    for member in &targets.owners[1..] {
        read(&channel(member.ready.address), &[(&denied, false)]).await;
    }
    read(&client, &[(&seed, true), (&stays, true)]).await;
    eprintln!("final read after repair");
    read(&client, &admitted).await;
    crash(&mut authority);
    check_durable_debt(&actions, &committed, &[]);

    drop(client);
    let exit = edge.terminate(START).expect("stop live edge");
    assert!(exit.status.success(), "{exit:?}");
    sources.stop();
    targets.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_edge_two_ack_preserves_reads_and_repairs_through_owner_loss() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("live edge two-copy fixture deadline");
}

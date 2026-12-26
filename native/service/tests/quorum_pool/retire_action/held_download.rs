//! Counterexample to retaining a download solely because an older action hit
//! supplied its digest. The tested v3 operator can withdraw an orphan
//! receipt without a post-hit wait. An owner sweep is a separate operation.
use super::*;
use crate::wire::google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient};
use tonic::{Request, transport::Channel};

const PRESSURE_KEYS: usize = 8;

fn operator(verb: &str, config: &Path) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2").arg(config);
    command
}

fn turnover(config: &Path, verb: &str, revision: i64) -> Command {
    let mut command = service("quorum-turnover");
    command
        .env("FORGE_MIRROR_ACKS", "2")
        .args([verb])
        .arg(config)
        .args(["1", &revision.to_string()]);
    command
}

fn success(command: &mut Command) -> Vec<u8> {
    let output = retire(command);
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "{output:?}"
    );
    output.stdout
}

fn status(config: &Path) -> Value {
    serde_json::from_slice(&success(&mut operator("quorum-status", config))).unwrap()
}

fn revision(report: &Value) -> i64 {
    report["revision"]
        .as_i64()
        .filter(|revision| *revision > 0)
        .unwrap()
}

fn selected_receipt(config: &Path, target: &Blob) -> i64 {
    let page: Value = serde_json::from_slice(&success(
        operator("quorum-inventory", config).args(["receipts", "16", "-"]),
    ))
    .unwrap();
    assert_eq!(page["schema"], "forge-quorum-inventory-v1");
    assert!(page["next_cursor"].is_null());
    let size = target.digest.size_bytes.to_string();
    let row = page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["sha256"] == target.digest.hash && row["size"] == size)
        .expect("exact output receipt");
    row["mod_revision"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap()
}

async fn download(channel: &Channel, digest: &api::Digest, expected: Option<&[u8]>) -> Result<()> {
    let mut stream = ByteStreamClient::new(channel.clone());
    let mut request = Request::new(ReadRequest {
        resource_name: format!("blobs/{}/{}", digest.hash, digest.size_bytes),
        ..Default::default()
    });
    request.set_timeout(CALL);
    tokio::time::timeout(CALL, async {
        let reply = stream.read(request).await;
        match (expected, reply) {
            (None, Err(status)) => rpc::expect_code::<()>(Err(status), Code::NotFound),
            // A refused delayed read must deliver zero frames.
            (None, Ok(reply)) => {
                rpc::expect_code(reply.into_inner().message().await, Code::NotFound)
            }
            (Some(mut remaining), reply) => {
                let mut body = reply?.into_inner();
                while let Some(frame) = body.message().await? {
                    assert!(!frame.data.is_empty(), "unexpected empty response frame");
                    remaining = remaining
                        .strip_prefix(frame.data.as_ref())
                        .expect("exact bytes under the retained digest");
                }
                assert!(remaining.is_empty(), "short ByteStream response");
                Ok(())
            }
        }
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires disposable Linux owners and trusted local etcd and etcdctl"]
async fn held_action_hit_loses_download_at_receipt_withdrawal_before_owner_sweep() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(120), exercise_lifetime()).await?
}

async fn exercise_lifetime() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = catalog::Catalog::start(&root).await;
    let config = &catalog.config;
    let ledger = Ledger::new(catalog.endpoints);
    let mut first = router(&root, config, 0);
    let mut second = router(&root, config, 0);
    let holding = Client::connect(&first).await?;
    let other = Client::connect(&second).await?;
    let delayed = connect(first.ready.address).await?;
    let witness = connect(second.ready.address).await?;

    let target = Blob::new(b"output from a metadata-only hit held by the client".to_vec());
    let keep = Blob::new(b"independent result kept hot through maintenance".to_vec());
    let key = rpc::digest(b"selected action");
    let keep_key = rpc::digest(b"independent action");
    let selected = result("held.out", &target);
    let retained = result("retained.out", &keep);
    other.put(&[&target]).await?;
    other.put(&[&keep]).await?;
    assert_eq!(other.update(&key, &selected).await?, selected);
    assert_eq!(other.update(&keep_key, &retained).await?, retained);

    let mut action = api::action_cache_client::ActionCacheClient::new(delayed.clone());
    let mut request = Request::new(api::GetActionResultRequest {
        action_digest: Some(key.clone()),
        digest_function: 1,
        ..Default::default()
    });
    request.set_timeout(CALL);
    let held = rpc::rpc_deadline(CALL, action.get_action_result(request))
        .await?
        .into_inner();
    assert_eq!(held, selected);
    let [file] = held.output_files.as_slice() else {
        panic!("expected one reference-only output");
    };
    assert!(file.contents.is_empty());
    let digest = file.digest.as_ref().expect("held output digest");
    let created = selected_receipt(config, &target);
    let before = ledger.receipts();
    let target_row = before
        .iter()
        .find(|(_, row)| row.mod_revision == created)
        .expect("distinct publication of the target receipt")
        .0
        .clone();

    assert_eq!(
        success(&mut turnover(config, "enable", revision(&status(config)))),
        b"enabled\n"
    );
    assert_eq!(
        success(turnover(config, "mark", revision(&status(config))).args([
            &digest.hash,
            &digest.size_bytes.to_string(),
            &created.to_string(),
        ])),
        b"marked=1\n"
    );
    let marked = status(config);
    let mark_revision = revision(&marked);
    assert_eq!(
        marked["marked_receipts"],
        serde_json::json!([{
            "sha256": digest.hash,
            "size": digest.size_bytes.to_string(),
            "mod_revision": created.to_string(),
        }])
    );
    assert_eq!(ledger.receipts(), before);

    // On this baseline the mark still allows a fresh action hit and a
    // direct CAS admission, but the committed action blocks retirement.
    assert_eq!(other.action(&key).await?, held);
    download(&witness, digest, Some(&target.bytes)).await?;
    let blocked = refusal(&mut turnover(config, "retire", mark_revision));
    assert!(
        blocked.contains("receipt is referenced by a stored action"),
        "{blocked}"
    );
    assert_eq!(ledger.receipts(), before);

    let during_mark = Blob::new(b"catalog activity while output is marked".to_vec());
    other.put(&[&during_mark]).await?;
    let selection = list_actions(config, "2", "-");
    let size = key.size_bytes.to_string();
    let row = selection["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["sha256"] == key.hash && row["size"] == size)
        .expect("exact action retirement selection");
    let action_revision = row["mod_revision"].as_str().unwrap();
    let before_action_retirement = ledger.receipts();
    assert_eq!(
        success(&mut retire_selection(config, row)),
        format!("retired action revision={action_revision}\n").into_bytes()
    );
    rpc::expect_code(other.action(&key).await, Code::NotFound)?;
    assert_eq!(ledger.receipts(), before_action_retirement);
    download(&witness, digest, Some(&target.bytes)).await?;

    assert_eq!(
        success(&mut turnover(config, "retire", mark_revision)),
        b"retired=1\n"
    );
    let withdrawn = revision(&status(config));
    assert!(withdrawn > mark_revision);
    let mut surviving = before_action_retirement;
    assert!(surviving.remove(&target_row).is_some());
    assert_eq!(ledger.receipts(), surviving);
    assert_eq!(ledger.usage(), [2, 1, retained.encoded_len() as u64]);

    // The held digest is used for its first client-side payload request
    // here, with independent writes on the other router. Physical owner
    // bytes still exist. Auxiliary diagnostic reads used a different channel.
    let pressure: [Blob; PRESSURE_KEYS] = std::array::from_fn(|index| {
        Blob::new(format!("unrelated CAS publication during held download {index}").into_bytes())
    });
    let fresh = pressure.each_ref();
    let (delayed_result, progress) =
        tokio::join!(download(&delayed, digest, None), other.put(&fresh),);
    delayed_result?;
    progress?;
    assert_eq!(holding.action(&keep_key).await?, retained);
    let present: Vec<_> = [&keep, &during_mark].into_iter().chain(fresh).collect();
    other.verify(&present, &[&target]).await?;

    let port = catalog.owners[0].ready.address.port();
    Client::connect(&catalog.owners[0])
        .await?
        .verify(&[&target], &[])
        .await?;
    let before_sweep = ledger.receipts();
    let dir = root.path().join("owner-0");
    assert!(catalog.owners[0].terminate(START)?.status.success());
    let output = success(
        operator("quorum-sweep", config)
            .args(["1", &withdrawn.to_string(), &port.to_string()])
            .arg(&dir)
            .args([&digest.hash, &digest.size_bytes.to_string()]),
    );
    let output = std::str::from_utf8(&output)?;
    let trimmed = output
        .strip_prefix("removed=1 trimmed_bytes=")
        .and_then(|value| value.strip_suffix('\n'))
        .unwrap()
        .parse::<u64>()?;
    // This fixture tests a manifest removal. The occupied suffix may be shared
    // or lie before other live objects; there is no minimum physical trim.
    assert_eq!(ledger.receipts(), before_sweep);
    assert!(revision(&status(config)) > withdrawn);
    let mut reopen = root.owner(&dir, port);
    reopen.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    catalog.owners[0] = root.start(reopen, START)?;
    Client::connect(&catalog.owners[0])
        .await?
        .verify(&[&keep], &[&target])
        .await?;
    for survivor in &catalog.owners[1..] {
        Client::connect(survivor)
            .await?
            .verify(&[&target, &keep], &[])
            .await?;
    }
    download(&delayed, digest, None).await?;
    assert_eq!(other.action(&keep_key).await?, retained);
    assert_eq!(
        ledger.usage(),
        [2 + PRESSURE_KEYS as u64, 1, retained.encoded_len() as u64]
    );
    println!("held download at withdrawal=NOT_FOUND before sweep; trimmed_bytes={trimmed}");

    assert!(first.terminate(START)?.status.success());
    assert!(second.terminate(START)?.status.success());
    catalog.stop().await;
    Ok(())
}

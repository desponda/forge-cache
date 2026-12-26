//! Real-voter proof for a held ActionResult and process-local withdrawal grace.
use super::*;
use crate::wire::google::bytestream as bs;
use rustix::process::{Pid, WaitId, WaitIdOptions, WaitIdStatus, waitid};
use serde_json::json;
use tokio::time::{Instant, sleep_until, timeout};
use tonic::{Request, transport::Channel};

const GRACE: Duration = Duration::from_secs(60);
const IN_FLIGHT_SAMPLE: Duration = Duration::from_secs(8);

fn operator(verb: &str, config: &Path) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2").arg(config);
    command
}

fn turnover(config: &Path, verb: &str, cut: &Value) -> Command {
    let mut command = service("quorum-turnover");
    command
        .env("FORGE_MIRROR_ACKS", "2")
        .arg(verb)
        .arg(config)
        .arg(cut["generation"].as_u64().unwrap().to_string())
        .arg(revision(cut).to_string());
    command
}

fn success(command: &mut Command) -> Vec<u8> {
    let output = retire(command);
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "{command:?}: {output:?}"
    );
    output.stdout
}

fn status(config: &Path) -> Value {
    let state: Value = serde_json::from_slice(&success(&mut operator("quorum-status", config)))
        .expect("catalog status JSON");
    assert_eq!(state["generation"], 1);
    assert_eq!(state["acks"], 2);
    assert_eq!(state["state"], "active");
    assert_eq!(state["repairs"], 0);
    state
}

fn revision(cut: &Value) -> i64 {
    cut["revision"].as_i64().filter(|rev| *rev > 0).unwrap()
}

fn mark(config: &Path, cut: &Value, digest: &api::Digest, created: i64) -> Value {
    let expected = json!([{
        "sha256": digest.hash,
        "size": digest.size_bytes.to_string(),
        "mod_revision": created.to_string(),
    }]);
    assert_eq!(
        success(turnover(config, "mark", cut).args([
            &digest.hash,
            &digest.size_bytes.to_string(),
            &created.to_string(),
        ])),
        b"marked=1\n"
    );
    let marked = status(config);
    assert_eq!(marked["marked_receipts"], expected);
    assert!(revision(&marked) > revision(cut));
    marked
}

fn cancel(config: &Path, marked: &Value) -> Value {
    assert_eq!(
        success(&mut turnover(config, "cancel", marked)),
        b"cancelled\n"
    );
    let cancelled = status(config);
    assert_eq!(cancelled["marked_receipts"], json!([]));
    assert!(revision(&cancelled) > revision(marked));
    cancelled
}

fn remove_action(config: &Path, key: &api::Digest) {
    let page = list_actions(config, "4", "-");
    assert!(page["next_cursor"].is_null(), "{page}");
    let size = key.size_bytes.to_string();
    let selection = page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["sha256"] == key.hash && row["size"] == size)
        .expect("exact action to retire");
    let revision = selection["mod_revision"].as_str().unwrap();
    assert_eq!(
        success(&mut retire_selection(config, selection)),
        format!("retired action revision={revision}\n").into_bytes()
    );
}

async fn download(channel: &Channel, digest: &api::Digest, expected: Option<&[u8]>) -> Result<()> {
    timeout(CALL, async {
        let mut client = bs::byte_stream_client::ByteStreamClient::new(channel.clone())
            .max_decoding_message_size(64 << 10);
        let mut request = Request::new(bs::ReadRequest {
            resource_name: format!("blobs/{}/{}", digest.hash, digest.size_bytes),
            ..Default::default()
        });
        request.set_timeout(CALL);
        let reply = client.read(request).await;
        let Some(mut bytes) = expected else {
            return match reply {
                Err(error) => rpc::expect_code::<()>(Err(error), Code::NotFound),
                Ok(reply) => rpc::expect_code(reply.into_inner().message().await, Code::NotFound),
            };
        };
        let mut stream = reply?.into_inner();
        while let Some(frame) = stream.message().await? {
            assert!(!frame.data.is_empty(), "unexpected empty ByteStream frame");
            bytes = bytes
                .strip_prefix(frame.data.as_ref())
                .expect("exact bytes addressed by the held ActionResult");
        }
        assert!(bytes.is_empty(), "incomplete download");
        Ok(())
    })
    .await?
}

struct Waiter {
    child: Managed,
    started: Instant,
}

impl Waiter {
    fn start(root: &TestRoot, label: &str, config: &Path, cut: &Value) -> Self {
        let started = Instant::now();
        let child = Managed::start(root.path(), label, &mut turnover(config, "retire", cut));
        Self { child, started }
    }

    async fn observe_pending_at(&self, offset: Duration) {
        sleep_until(self.started + offset).await;
        assert!(
            self.started.elapsed() < GRACE,
            "missed the in-grace observation"
        );
        self.child.alive();
        assert!(
            self.child.output().0.is_empty(),
            "retirement acknowledged during grace"
        );
    }

    async fn finish_after_grace(&self) -> WaitIdStatus {
        let pid = Pid::from_raw(self.child.pid().try_into().unwrap()).unwrap();
        let limit = (self.started + GRACE + START).saturating_duration_since(Instant::now());
        let result = until(limit, "bounded protected retirement", || {
            // Keep the group leader pinned for the existing Managed cleanup.
            waitid(
                WaitId::Pid(pid),
                WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
            )
            .expect("observe disposable retire process")
        })
        .await;
        assert!(
            self.started.elapsed() >= GRACE,
            "retirement completed before one minute: {:?}",
            self.child.output()
        );
        result
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Linux and trusted local etcd and etcdctl binaries"]
async fn protected_retirement_fences_hits_and_restarts_the_full_grace() -> Result<()> {
    timeout(Duration::from_secs(200), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let catalog = catalog::Catalog::start(&root).await;
    let config = &catalog.config;
    let bootstrap = fs::read(config)?;
    let ledger = Ledger::new(catalog.endpoints);
    let mut router_a = router(&root, config, 0);
    let mut router_b = router(&root, config, 0);
    let a = Client::connect(&router_a).await?;
    let mut b = Client::connect(&router_b).await?;
    let held_channel = connect(router_a.ready.address).await?;

    let target = Blob::new(b"exact bytes from the original held action hit".to_vec());
    let keep = Blob::new(b"unrelated action output remains available".to_vec());
    let extra = Blob::new(b"new publication while a protected waiter is active".to_vec());
    let action = rpc::digest(b"held ActionResult identity");
    let sibling = rpc::digest(b"unrelated ActionResult identity");
    let extra_action = rpc::digest(b"new ActionResult identity");
    let selected = result("held.out", &target);
    let unrelated = result("keep.out", &keep);
    let published = result("new.out", &extra);

    a.put(&[&target]).await?;
    let original = ledger.receipts();
    assert_eq!(original.len(), 1);
    let (receipt_key, receipt) = original.first_key_value().unwrap();
    let created = receipt.mod_revision;
    b.put(&[&keep]).await?;
    assert_eq!(a.update(&action, &selected).await?, selected);
    assert_eq!(b.update(&sibling, &unrelated).await?, unrelated);

    assert_eq!(
        success(&mut turnover(config, "enable", &status(config))),
        b"enabled\n"
    );
    let v3_mark = mark(config, &status(config), &target.digest, created);
    assert!(v3_mark.get("retirement_grace_seconds").is_none());
    assert_eq!(b.action(&action).await?, selected);
    let before = cancel(config, &v3_mark);
    let before_receipts = ledger.receipts();
    let before_actions = ledger.actions();
    assert_eq!(
        success(&mut turnover(config, "protect", &before)),
        b"protected grace_seconds=60\n"
    );
    let protected = status(config);
    assert!(revision(&protected) > revision(&before));
    let mut expected = before;
    expected["revision"] = protected["revision"].clone();
    expected["receipt_serial"] = json!(expected["receipt_serial"].as_u64().unwrap() + 1);
    expected["retirement_grace_seconds"] = json!(60);
    assert_eq!(protected, expected);
    assert_eq!(ledger.receipts(), before_receipts);
    assert_eq!(ledger.actions(), before_actions);

    let before_hit = list_actions(config, "4", "-");
    let mut ac = api::action_cache_client::ActionCacheClient::new(held_channel.clone());
    let mut request = Request::new(api::GetActionResultRequest {
        action_digest: Some(action.clone()),
        digest_function: 1,
        ..Default::default()
    });
    request.set_timeout(CALL);
    let held = rpc::rpc_deadline(CALL, ac.get_action_result(request))
        .await?
        .into_inner();
    assert_eq!(held, selected);
    let after_hit = list_actions(config, "4", "-");
    assert_eq!(
        after_hit["revision"], before_hit["revision"],
        "protected hit wrote catalog state"
    );
    let [file] = held.output_files.as_slice() else {
        panic!("expected one reference-only output");
    };
    assert!(file.contents.is_empty());
    let digest = file.digest.as_ref().unwrap();
    let first = mark(config, &protected, digest, created);
    assert_eq!(first["retirement_grace_seconds"], 60);
    rpc::expect_code(b.action(&action).await, Code::NotFound)?;
    assert_eq!(ledger.actions(), before_actions);
    assert_eq!(ledger.receipts(), before_receipts);
    b.verify(&[&target, &keep], &[]).await?;
    download(&held_channel, digest, Some(&target.bytes)).await?;

    remove_action(config, &action);
    let error = refusal(&mut turnover(config, "retire", &protected));
    assert!(!error.is_empty() && !error.contains("usage:"), "{error}");
    let stale = Waiter::start(&root, "cancelled-retire", config, &first);
    stale.observe_pending_at(IN_FLIGHT_SAMPLE).await;
    assert_eq!(ledger.receipts(), before_receipts);
    assert_eq!(b.action(&sibling).await?, unrelated);
    let cancelled = cancel(config, &first);
    assert!(
        stale.started.elapsed() < GRACE,
        "cancel missed the grace window"
    );
    assert_eq!(cancelled["retirement_grace_seconds"], 60);
    assert_eq!(ledger.receipts(), before_receipts);

    // Reuse the exact receipt across cancel and re-mark. Only CONFIG can
    // distinguish the stale waiter's cohort from the newly marked one.
    assert_eq!(b.update(&action, &selected).await?, selected);
    assert_eq!(b.action(&action).await?, selected);
    let marked = mark(config, &cancelled, digest, created);
    let mark_observed = Instant::now();
    assert_eq!(marked["marked_receipts"], first["marked_receipts"]);
    assert_eq!(marked["retirement_grace_seconds"], 60);

    // Strict router reopen while the dependent row is still present.
    let b_port = router_b.ready.address.port();
    drop(b);
    assert!(router_b.terminate(START)?.status.success());
    router_b = router(&root, config, b_port);
    b = Client::connect(&router_b).await?;
    assert_eq!(status(config), marked);
    rpc::expect_code(b.action(&action).await, Code::NotFound)?;
    assert_eq!(b.action(&sibling).await?, unrelated);
    b.verify(&[&target, &keep], &[]).await?;
    remove_action(config, &action);

    let interrupted = Waiter::start(&root, "killed-retire", config, &marked);
    interrupted.observe_pending_at(IN_FLIGHT_SAMPLE).await;
    interrupted.child.kill().await;
    assert!(interrupted.child.output().0.is_empty());
    drop(interrupted);
    assert_eq!(ledger.receipts(), before_receipts);
    assert_eq!(
        status(config)["marked_receipts"],
        marked["marked_receipts"],
        "interrupted waiter changed the mark"
    );

    let outcome = stale.finish_after_grace().await;
    let (stdout, stderr) = stale.child.output();
    assert_eq!(outcome.exit_status(), Some(1), "{stdout:?} {stderr:?}");
    assert!(stdout.is_empty() && !stderr.is_empty() && !stderr.contains("usage:"));
    drop(stale);
    assert_eq!(
        ledger.receipts(),
        before_receipts,
        "stale waiter removed a receipt"
    );
    let retry_cut = status(config);
    assert_eq!(revision(&retry_cut), revision(&marked));
    assert_eq!(retry_cut["marked_receipts"], marked["marked_receipts"]);

    // The mark itself is now old enough that crediting its age, or reusing
    // the interrupted process's elapsed time, would cut the retry short.
    sleep_until(mark_observed + GRACE).await;
    let fresh = Waiter::start(&root, "fresh-retire", config, &retry_cut);
    let writes = [&extra];
    let (downloaded, wrote) = tokio::join!(
        download(&held_channel, digest, Some(&target.bytes)),
        b.put(&writes),
    );
    downloaded?;
    wrote?;
    assert_eq!(b.update(&extra_action, &published).await?, published);
    let mut expected_receipts = ledger.receipts();
    assert_eq!(expected_receipts.get(receipt_key), Some(receipt));
    let expected_actions = ledger.actions();
    assert_eq!(expected_actions.len(), 2);
    let in_flight = status(config);
    assert_eq!(revision(&in_flight), revision(&retry_cut));

    let probes = async {
        fresh.observe_pending_at(Duration::from_secs(20)).await;
        download(&held_channel, digest, Some(&target.bytes)).await?;
        assert_eq!(b.action(&extra_action).await?, published);
        assert_eq!(ledger.receipts(), expected_receipts);
        assert_eq!(ledger.actions(), expected_actions);
        assert_eq!(
            status(config),
            in_flight,
            "read or wait changed catalog state"
        );

        // Start the late read without a blocking operator query in front
        // of it. The five-second RPC budget fits before the earliest cut.
        fresh.observe_pending_at(Duration::from_secs(50)).await;
        download(&held_channel, digest, Some(&target.bytes)).await
    };
    let (outcome, probes) = tokio::join!(fresh.finish_after_grace(), probes);
    probes?;
    let (stdout, stderr) = fresh.child.output();
    assert_eq!(outcome.exit_status(), Some(0), "{stdout:?} {stderr:?}");
    assert_eq!(stdout, "retired=1\n");
    assert!(stderr.is_empty(), "{stderr}");
    drop(fresh);

    assert!(expected_receipts.remove(receipt_key).is_some());
    assert_eq!(ledger.receipts(), expected_receipts);
    assert_eq!(ledger.actions(), expected_actions);
    assert_eq!(
        ledger.usage(),
        [
            2,
            2,
            (unrelated.encoded_len() + published.encoded_len()) as u64
        ]
    );
    let retired = status(config);
    assert!(revision(&retired) > revision(&retry_cut));
    assert_eq!(
        retired["receipt_serial"],
        json!(marked["receipt_serial"].as_u64().unwrap() + 1)
    );
    assert_eq!(retired["marked_receipts"], json!([]));
    assert_eq!(retired["retirement_grace_seconds"], 60);
    assert_eq!(fs::read(config)?, bootstrap);
    download(&held_channel, digest, None).await?;
    for client in [&a, &b] {
        rpc::expect_code(client.action(&action).await, Code::NotFound)?;
        assert_eq!(client.action(&sibling).await?, unrelated);
        assert_eq!(client.action(&extra_action).await?, published);
        client.verify(&[&keep, &extra], &[&target]).await?;
    }
    for owner in &catalog.owners {
        Client::connect(owner)
            .await?
            .verify(&[&target], &[])
            .await?;
    }

    assert!(router_a.terminate(START)?.status.success());
    assert!(router_b.terminate(START)?.status.success());
    catalog.stop().await;
    Ok(())
}

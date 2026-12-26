//! Exercise the operator and two serving routers against the real voter fixture.
use super::*;
use api::action_cache_client::ActionCacheClient;
use serde_json::Value;
use tonic::{Code, transport::Channel};

fn rows(catalog: &catalog::Catalog, prefix: &str) -> Value {
    let urls = catalog
        .endpoints
        .map(|port| format!("http://127.0.0.1:{port}"))
        .join(",");
    let output = process::output(
        Command::new(std::env::var_os("FORGE_TEST_ETCDCTL").unwrap())
            .env_clear()
            .args([
                &format!("--endpoints={urls}"),
                "--dial-timeout=500ms",
                "--command-timeout=2s",
                "--write-out=json",
                "get",
                prefix,
                "--prefix",
            ]),
        CALL,
        CAPTURE,
    )
    .unwrap();
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice::<Value>(&output.stdout).unwrap()
}

fn action_revision(catalog: &catalog::Catalog) -> i64 {
    let reply = rows(catalog, "/forge/v1/a/");
    assert_eq!(reply["count"], 1);
    let [action] = reply["kvs"].as_array().unwrap().as_slice() else {
        panic!("expected exactly one action");
    };
    action["mod_revision"].as_i64().unwrap()
}

fn retire(catalog: &catalog::Catalog, item: &Item, revision: i64) -> Output {
    process::output(
        service("quorum-retire-action")
            .env("FORGE_MIRROR_ACKS", "2")
            .arg(&catalog.config)
            .arg(&item.action.hash)
            .arg(item.action.size_bytes.to_string())
            .arg(revision.to_string()),
        START,
        CAPTURE,
    )
    .unwrap()
}

async fn get(
    channel: &Channel,
    item: &Item,
) -> std::result::Result<api::ActionResult, tonic::Status> {
    Ok(ActionCacheClient::new(channel.clone())
        .get_action_result(api::GetActionResultRequest {
            action_digest: Some(item.action.clone()),
            digest_function: 1,
            ..Default::default()
        })
        .await?
        .into_inner())
}

async fn replace_result(
    channel: &Channel,
    item: &Item,
    exit_code: i32,
) -> Result<api::ActionResult> {
    let mut expected = item.result();
    expected.exit_code = exit_code;
    let result = ActionCacheClient::new(channel.clone())
        .update_action_result(api::UpdateActionResultRequest {
            action_digest: Some(item.action.clone()),
            action_result: Some(expected.clone()),
            digest_function: 1,
            ..Default::default()
        })
        .await?
        .into_inner();
    assert_eq!(result, expected);
    Ok(expected)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn quorum_retire_action_checks_exact_revision_and_preserves_cas() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(100), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let catalog = catalog::Catalog::start(&root).await;
    let mut routers = [0, 1].map(|_| {
        let mut command = service("quorum-router");
        command.arg(&catalog.config).arg("0");
        command.env("FORGE_MIRROR_ACKS", "2");
        root.start(command, START).unwrap()
    });
    let a = connect(routers[0].ready.address).await?;
    let b = connect(routers[1].ready.address).await?;
    let item = Item::new(17);
    wire::seed(&a, &item).await?;
    verify(&b, &item).await?;
    let original = action_revision(&catalog);
    let expected = replace_result(&b, &item, 8).await?;
    let current = action_revision(&catalog);
    assert!(current > original);
    let receipts = rows(&catalog, "/forge/v1/b/")["kvs"].clone();
    assert_eq!(receipts.as_array().unwrap().len(), 1);

    let stale = retire(&catalog, &item, original);
    assert_eq!(stale.status.code(), Some(1), "{stale:?}");
    assert!(stale.stdout.is_empty(), "{stale:?}");
    assert!(String::from_utf8_lossy(&stale.stderr).contains("action revision changed"));
    assert_eq!(get(&a, &item).await?, expected);
    let retired = retire(&catalog, &item, current);
    assert!(retired.status.success(), "{retired:?}");
    assert_eq!(
        String::from_utf8(retired.stdout)?,
        format!("retired action revision={current}\n")
    );
    let empty = rows(&catalog, "/forge/v1/a/");
    assert_eq!(empty["count"].as_i64().unwrap_or(0), 0);
    assert!(empty["kvs"].is_null() || empty["kvs"].as_array().is_some_and(Vec::is_empty));
    for channel in [&a, &b] {
        assert_eq!(
            get(channel, &item).await.unwrap_err().code(),
            Code::NotFound
        );
        wire::cas(channel, &item).await?;
    }
    for owner in &catalog.owners {
        wire::cas(&connect(owner.ready.address).await?, &item).await?;
    }
    assert_eq!(rows(&catalog, "/forge/v1/b/")["kvs"], receipts);

    let expected = replace_result(&a, &item, 9).await?;
    assert!(action_revision(&catalog) > current);
    assert_eq!(retire(&catalog, &item, current).status.code(), Some(1));
    assert_eq!(get(&b, &item).await?, expected);
    drop((a, b));
    for router in &mut routers {
        assert!(router.terminate(START)?.status.success());
    }
    catalog.stop().await;
    Ok(())
}

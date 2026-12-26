//! Opt in with FORGE_TEST_CATALOG_PRESSURE=1 and at least 1 GiB free in TMPDIR.
//! FORGE_TEST_ETCD must name a trusted etcd launcher that replaces the fixture's
//! `--quota-backend-bytes 16777216` with `--quota-backend-bytes 134217728`,
//! forwarding all other arguments and execing etcd. The fixture default
//! backend quota is too small to reach the Forge quota this drill exercises.
//! Run with `--ignored --exact retire_action::pressure::catalog_action_pressure`.

use super::*;

const ACTION_BYTES: usize = 1 << 20;
const ACTIONS: u64 = 64;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires FORGE_TEST_CATALOG_PRESSURE=1, local etcd/etcdctl and 1 GiB scratch"]
async fn catalog_action_pressure() -> Result<()> {
    if std::env::var("FORGE_TEST_CATALOG_PRESSURE").as_deref() != Ok("1") {
        eprintln!("skipping action pressure drill, set FORGE_TEST_CATALOG_PRESSURE=1 to run");
        return Ok(());
    }
    tokio::time::timeout(Duration::from_secs(120), exercise()).await?
}

fn maximal_result(blob: &Blob) -> api::ActionResult {
    let mut result = api::ActionResult {
        stdout_digest: Some(blob.digest.clone()),
        execution_metadata: Some(api::ExecutedActionMetadata {
            worker: "a".repeat(ACTION_BYTES - 1024),
            ..Default::default()
        }),
        ..Default::default()
    };
    let padding = ACTION_BYTES - result.encoded_len();
    result
        .execution_metadata
        .as_mut()
        .unwrap()
        .worker
        .push_str(&"a".repeat(padding));
    assert_eq!(result.encoded_len(), ACTION_BYTES);
    result
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let catalog = catalog::Catalog::start(&root).await;
    let ledger = Ledger::new(catalog.endpoints);
    let mut first = router(&root, &catalog.config, 0);
    let mut second = router(&root, &catalog.config, 0);
    let a = Client::connect(&first).await?;
    let b = Client::connect(&second).await?;

    let blob = Blob::new(b"one shared output for all quota test actions".to_vec());
    a.put(&[&blob]).await?;
    let receipts = ledger.receipts();
    assert_eq!(receipts.len(), 1);
    assert_eq!(ledger.usage(), [1, 0, 0]);

    let mut keys: Vec<_> = (0..=ACTIONS)
        .map(|index| rpc::digest(format!("catalog-pressure-action-{index}").as_bytes()))
        .collect();
    let refused = keys.pop().unwrap();
    let result = maximal_result(&blob);
    for key in &keys {
        assert!(
            a.update(key, &result).await? == result,
            "wrong publish echo"
        );
    }
    let failure = match b.update(&refused, &result).await {
        Ok(_) => panic!("action publication exceeded the 64 MiB byte quota"),
        Err(status) => status,
    };
    assert_eq!(failure.code(), Code::ResourceExhausted);
    assert_eq!(failure.message(), "catalog action byte quota");
    rpc::expect_code(a.action(&refused).await, Code::NotFound)?;
    assert_eq!(ledger.usage(), [1, ACTIONS, 64 << 20]);

    keys.sort_unstable_by(|a, b| a.hash.cmp(&b.hash));
    let page = list_actions(&catalog.config, "1", "-");
    let [row] = page["entries"].as_array().unwrap().as_slice() else {
        panic!("expected one action on the first inventory page");
    };
    let revision: i64 = row["mod_revision"].as_str().unwrap().parse()?;
    assert!(revision > 0);
    check_selection(row, &keys[0], revision);
    assert_eq!(row["charged_bytes"], ACTION_BYTES.to_string());
    assert_eq!(page["remaining"], ACTIONS - 1);
    let retired = retire(&mut retire_selection(&catalog.config, row));
    assert!(retired.status.success(), "{retired:?}");
    assert!(retired.stderr.is_empty(), "{retired:?}");
    assert_eq!(
        retired.stdout,
        format!("retired action revision={revision}\n").into_bytes()
    );
    rpc::expect_code(b.action(&keys[0]).await, Code::NotFound)?;
    assert_eq!(ledger.usage(), [1, ACTIONS - 1, 63 << 20]);

    assert!(
        b.update(&refused, &result).await? == result,
        "wrong retry echo"
    );
    assert!(
        a.action(&refused).await? == result,
        "retried result changed"
    );
    assert!(
        b.action(&keys[1]).await? == result,
        "sibling action changed"
    );
    rpc::expect_code(a.action(&keys[0]).await, Code::NotFound)?;
    for client in [&a, &b] {
        client.verify(&[&blob], &[]).await?;
    }
    for owner in &catalog.owners {
        Client::connect(owner).await?.verify(&[&blob], &[]).await?;
    }
    assert_eq!(ledger.receipts(), receipts);
    assert_eq!(ledger.usage(), [1, ACTIONS, 64 << 20]);
    drop((a, b));
    assert!(first.terminate(START)?.status.success());
    assert!(second.terminate(START)?.status.success());
    catalog.stop().await;
    Ok(())
}

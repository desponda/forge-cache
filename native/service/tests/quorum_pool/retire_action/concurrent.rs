//! Real same-key publication and retirement on two live routers.
use super::*;
use tokio::sync::Barrier;

fn selection(config: &Path, action: &api::Digest, revision: i64) -> Value {
    let page = list_actions(config, "2", "-");
    let row = page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["sha256"] == action.hash)
        .expect("selected inventory action");
    check_selection(row, action, revision);
    row.clone()
}

async fn sample(
    start: &Barrier,
    client: &Client,
    action: &api::Digest,
    previous: &api::ActionResult,
    next: &api::ActionResult,
) -> Result<bool> {
    start.wait().await;
    let mut last = 0;
    let mut missing = false;
    for _ in 0..12 {
        let seen = match client.action(action).await {
            Ok(value) if &value == previous => 0,
            Ok(value) if &value == next => 2,
            Err(status) if status.code() == Code::NotFound => {
                missing = true;
                1
            }
            Err(status) => return Err(status.into()),
            Ok(value) => panic!("unexpected action payload: {value:?}"),
        };
        assert!(seen >= last, "action read reverted to an earlier state");
        last = seen;
    }
    Ok(missing)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn concurrent_catalog_retirement_preserves_publications() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(90), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let catalog = catalog::Catalog::start(&root).await;
    let ledger = Ledger::new(catalog.endpoints);
    let mut first = router(&root, &catalog.config, 0);
    let mut second = router(&root, &catalog.config, 0);
    let a = Client::connect(&first).await?;
    let b = Client::connect(&second).await?;

    let old = Blob::new(b"immutable old output".to_vec());
    let new = Blob::new(b"immutable replacement output".to_vec());
    let unrelated = Blob::new(b"unrelated output".to_vec());
    let blobs = [&old, &new, &unrelated];
    a.put(&blobs).await?;
    let receipts = ledger.receipts();
    assert_eq!(receipts.len(), blobs.len());
    let action = rpc::digest(b"concurrent action");
    let sibling = rpc::digest(b"unrelated action");
    let original = result("original.txt", &old);
    let unchanged = result("unrelated.txt", &unrelated);
    assert_eq!(a.update(&action, &original).await?, original);
    let keys = ledger.actions();
    let (key, initial) = keys.first_key_value().unwrap();
    assert_eq!(keys.len(), 1);
    let stale_row = selection(&catalog.config, &action, initial.mod_revision);
    assert_eq!(b.update(&sibling, &unchanged).await?, unchanged);
    let sibling_state = ledger.actions();
    let (sibling_key, sibling_row) = sibling_state.iter().find(|(k, _)| *k != key).unwrap();

    let mut previous = result("longer replacement.txt", &new);
    assert_eq!(b.update(&action, &previous).await?, previous);
    let stale = refusal(&mut retire_selection(&catalog.config, &stale_row));
    assert!(stale.contains("action revision changed"), "{stale}");
    assert_eq!(a.action(&action).await?, previous);

    let mut deletes = 0;
    for round in 0..4 {
        let next = result(&format!("racing output {round}.txt"), blobs[round % 2]);
        let before = ledger.actions();
        let revision = before[key].mod_revision;
        let row = selection(&catalog.config, &action, revision);
        let mut command = retire_selection(&catalog.config, &row);
        let start = Barrier::new(4);
        let retire = async {
            start.wait().await;
            tokio::task::spawn_blocking(move || super::retire(&mut command)).await
        };
        let publish = async {
            start.wait().await;
            b.update(&action, &next).await
        };
        let (retirement, published, from_a, from_b) = tokio::join!(
            retire,
            publish,
            sample(&start, &a, &action, &previous, &next),
            sample(&start, &b, &action, &previous, &next),
        );
        assert_eq!(published?, next);
        let retirement = retirement?;
        let saw_missing = from_a? | from_b?;
        if retirement.status.success() {
            assert!(retirement.stderr.is_empty(), "{retirement:?}");
            assert_eq!(
                retirement.stdout,
                format!("retired action revision={revision}\n").into_bytes()
            );
            deletes += 1;
        } else {
            assert_eq!(retirement.status.code(), Some(1));
            assert!(retirement.stdout.is_empty());
            let error = String::from_utf8(retirement.stderr)?;
            assert!(
                error.contains("action revision changed")
                    || error
                        .contains("action, catalog usage, or placement changed during retirement"),
                "{error}"
            );
            assert!(!saw_missing, "refused retirement removed the action");
        }
        assert_eq!(a.action(&action).await?, next);
        let after = ledger.actions();
        assert_eq!(after.len(), 2);
        assert!(after[key].mod_revision > revision);
        assert_eq!(&after[sibling_key], sibling_row);
        assert_eq!(
            ledger.usage(),
            [3, 2, (next.encoded_len() + unchanged.encoded_len()) as u64]
        );
        previous = next;
    }
    eprintln!(
        "concurrent retirements committed={deletes} refused={}",
        4 - deletes
    );

    let revision = ledger.actions()[key].mod_revision;
    let fresh = selection(&catalog.config, &action, revision);
    let retired = retire(&mut retire_selection(&catalog.config, &fresh));
    assert!(retired.status.success(), "{retired:?}");
    assert_eq!(
        retired.stdout,
        format!("retired action revision={revision}\n").into_bytes()
    );
    rpc::expect_code(a.action(&action).await, Code::NotFound)?;
    assert_eq!(ledger.usage(), [3, 1, unchanged.encoded_len() as u64]);
    let final_result = result("final republished output.txt", &new);
    assert_eq!(b.update(&action, &final_result).await?, final_result);
    let published = ledger.actions();
    assert_eq!(published.len(), 2);
    assert!(published[key].mod_revision > revision);
    assert_eq!(&published[sibling_key], sibling_row);
    assert_eq!(
        ledger.usage(),
        [
            3,
            2,
            (final_result.encoded_len() + unchanged.encoded_len()) as u64
        ]
    );
    assert_eq!(ledger.receipts(), receipts);

    drop((a, b));
    let ports = [first.ready.address.port(), second.ready.address.port()];
    assert!(first.terminate(START)?.status.success());
    assert!(second.terminate(START)?.status.success());
    let mut first = router(&root, &catalog.config, ports[0]);
    let mut second = router(&root, &catalog.config, ports[1]);
    for router in [&first, &second] {
        let client = Client::connect(router).await?;
        assert_eq!(client.action(&action).await?, final_result);
        assert_eq!(client.action(&sibling).await?, unchanged);
        client.verify(&blobs, &[]).await?;
    }
    for owner in &catalog.owners {
        Client::connect(owner).await?.verify(&blobs, &[]).await?;
    }
    assert_eq!(ledger.actions(), published);
    assert_eq!(ledger.receipts(), receipts);
    assert!(first.terminate(START)?.status.success());
    assert!(second.terminate(START)?.status.success());
    catalog.stop().await;
    Ok(())
}

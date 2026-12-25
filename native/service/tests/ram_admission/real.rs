use super::*;
use api::{
    action_cache_client::ActionCacheClient,
    content_addressable_storage_client::ContentAddressableStorageClient as Cas,
};
use std::path::Path;
use tokio::time::sleep;

fn owner(root: &TestRoot, dir: &Path, port: u16) -> Service {
    let mut command = root.owner(dir, port);
    command.env("FORGE_INVENTORY_PORT", "0");
    root.start(command, START).unwrap()
}

async fn seed(client: &Channel, items: &[&Blob], limit: Duration) {
    let replies = timeout(
        limit,
        Cas::new(client.clone()).batch_update_blobs(api::BatchUpdateBlobsRequest {
            requests: items
                .iter()
                .map(|blob| api::batch_update_blobs_request::Request {
                    digest: Some(blob.digest.clone()),
                    data: blob.bytes.clone(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner()
    .responses;
    assert_eq!(replies.len(), items.len());
    for (reply, blob) in replies.iter().zip(items) {
        assert_eq!(reply.digest.as_ref(), Some(&blob.digest));
        assert_eq!(reply.status.as_ref().map_or(0, |s| s.code), 0);
    }
}

pub(super) async fn counts(address: SocketAddrV4) -> [u64; 2] {
    let body = http::scrape(address).await;
    ["origin", "joined"].map(|role| {
        let prefix = format!("forge_cache_bytestream_reads_total{{role=\"{role}\"}} ");
        let mut rows = body.lines().filter_map(|line| line.strip_prefix(&prefix));
        let count = rows.next().expect("missing owner counter").parse().unwrap();
        assert!(rows.next().is_none(), "duplicate owner counter");
        count
    })
}

pub(super) async fn delta(address: SocketAddrV4, expected: u64, work: impl Future<Output = ()>) {
    let [origin, joined] = counts(address).await;
    work.await;
    assert_eq!(counts(address).await, [origin + expected, joined]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_scan_and_reuse_measure_second_hit_against_first_hit() {
    const SIZE: usize = FRAME + 19;
    let root = TestRoot::new().unwrap();
    let dir = root.store("scan-owner").unwrap();
    let owner = owner(&root, &dir, 0);
    let metrics = owner.ready.inventory.unwrap();
    let items: Vec<_> = (0..13).map(|id| Blob::new(vec![id; SIZE])).collect();
    let [hot, scan @ ..] = items.as_slice() else {
        unreachable!()
    };
    let owner_client = connect(owner.ready.address).await;
    seed(
        &owner_client,
        &items.iter().collect::<Vec<_>>(),
        ADMISSION_READ,
    )
    .await;

    for (policy, warmup, mixed) in [(None, 1, 24), (Some("second-hit"), 2, 12)] {
        let front = frontend(&root, owner.ready.address.port(), Some(SIZE), policy);
        let client = connect(front.ready.address).await;
        let full = |blob| exact(&client, blob, 0, 0, ADMISSION_READ);
        let range = |blob| exact(&client, blob, 0, 5, ADMISSION_READ);
        delta(metrics, warmup, async {
            full(hot).await;
            full(hot).await;
        })
        .await;
        delta(metrics, mixed, async {
            for cold in scan {
                full(cold).await;
                full(hot).await;
            }
        })
        .await;
        if policy.is_some() {
            let candidate = &scan[0];
            delta(metrics, 1, full(candidate)).await;
            delta(metrics, 0, range(candidate)).await;
            delta(metrics, 1, full(hot)).await;
            delta(metrics, 0, range(candidate)).await;
            delta(metrics, 1, full(hot)).await;
            delta(metrics, 0, range(hot)).await;
        }
        drop(client);
        stop(front);
    }
    for (policy, passes) in [("first-hit", [4, 0, 0]), ("second-hit", [4, 4, 0])] {
        let front = frontend(
            &root,
            owner.ready.address.port(),
            Some(4 * SIZE),
            Some(policy),
        );
        let client = connect(front.ready.address).await;
        for expected in passes {
            delta(metrics, expected, async {
                for blob in &scan[..4] {
                    exact(&client, blob, 0, 0, ADMISSION_READ).await;
                }
            })
            .await;
        }
        drop(client);
        stop(front);
    }
    drop(owner_client);
    stop(owner);
}

async fn replay(client: &Channel, blob: &Blob) {
    exact(client, blob, 1, 20, READ).await;
    exact(client, blob, 0, 0, READ).await;
    for _ in 0..4 {
        exact(client, blob, 0, 0, READ).await;
        exact(client, blob, FRAME - 1, 8, READ).await;
    }
    exact(client, blob, blob.bytes.len(), 0, READ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn verified_ram_survives_eviction_and_outage_while_metadata_stays_authoritative() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("replay-owner").unwrap();
    let process = owner(&root, &dir, 0);
    let port = process.ready.address.port();
    let metrics = process.ready.inventory.unwrap();
    let owner_client = connect(process.ready.address).await;
    let mut bytes = vec![17; 1 << 20];
    bytes.resize(bytes.len() + 327_680, 18);
    let a = Blob::new(bytes);
    let b = Blob::new(vec![81; a.bytes.len()]);
    let action = Blob::new(b"ram-fixture-action");
    seed(&owner_client, &[&a, &b], READ).await;
    timeout(
        READ,
        ActionCacheClient::new(owner_client.clone()).update_action_result(
            api::UpdateActionResultRequest {
                action_digest: Some(action.digest.clone()),
                action_result: Some(api::ActionResult {
                    output_files: vec![api::OutputFile {
                        path: "out".into(),
                        digest: Some(b.digest.clone()),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();

    let baseline = frontend(&root, port, None, None);
    let disabled = connect(baseline.ready.address).await;
    delta(metrics, 11, replay(&disabled, &a)).await;
    drop(disabled);
    stop(baseline);
    let front = frontend(&root, port, Some(RAM), None);
    let client = connect(front.ready.address).await;
    delta(metrics, 2, replay(&client, &a)).await;

    let mut other = a.request(0, 0);
    other.resource_name.insert_str(0, "other/");
    let mut compressed = a.request(0, 0);
    compressed
        .resource_name
        .replace_range(..5, "compressed-blobs/zstd");
    delta(metrics, 0, async {
        for request in [other, compressed, a.request(0, -1)] {
            assert_eq!(
                read(&client, request, &[], READ).await,
                Code::InvalidArgument
            );
        }
        assert_eq!(
            read(&client, a.request(a.bytes.len() as i64 + 1, 0), &[], READ).await,
            Code::OutOfRange
        );
    })
    .await;

    stall::hold(front.ready.address, &client, metrics, &a, &b).await;
    delta(metrics, 1, async {
        exact(&client, &b, 1, 1, READ).await;
        exact(&client, &a, 1, 1, READ).await;
    })
    .await;
    let mut wrong_size = b.request(0, 0);
    wrong_size.resource_name = format!("blobs/{}/{}", b.digest.hash, b.bytes.len() + 1);
    delta(metrics, 1, async {
        assert_eq!(read(&client, wrong_size, &[], READ).await, Code::NotFound);
    })
    .await;

    drop(owner_client);
    stop(process);
    exact(&client, &b, 0, 0, READ).await;
    let missing = api::FindMissingBlobsRequest {
        blob_digests: vec![b.digest.clone()],
        ..Default::default()
    };
    let get = api::GetActionResultRequest {
        action_digest: Some(action.digest),
        ..Default::default()
    };
    let mut cas = Cas::new(client.clone());
    let mut cache = ActionCacheClient::new(client.clone());
    assert_eq!(
        timeout(READ, cas.find_missing_blobs(missing.clone()))
            .await
            .unwrap()
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    assert_eq!(
        timeout(READ, cache.get_action_result(get.clone()))
            .await
            .unwrap()
            .unwrap_err()
            .code(),
        Code::Unavailable
    );

    let mut evict = Command::new("/bin/sh");
    evict
        .env_clear()
        .args(["-c", r#"exec "$@" >&2"#, "evict"])
        .arg(env!("CARGO_BIN_EXE_forge-service"))
        .args(["maintenance", "evict"])
        .arg(&dir)
        .arg(&b.digest.hash);
    // Keep stdout empty for the process supervisor, which interprets its first line as readiness.
    let Err(result) = root.start(evict, START) else {
        panic!("evict unexpectedly started a listener")
    };
    let exit = result.exit.expect("eviction CLI exited");
    assert!(exit.status.success(), "{exit:?}");
    let reclaimed = exit
        .stderr
        .strip_prefix("evicted=1 invalidations=1 reclaimed_bytes=")
        .and_then(|text| text.strip_suffix('\n'))
        .and_then(|number| number.parse::<u64>().ok());
    assert!(reclaimed.is_some(), "{exit:?}");
    let reopened = owner(&root, &dir, port);
    timeout(START, async {
        loop {
            match timeout(READ, cas.find_missing_blobs(missing.clone()))
                .await
                .unwrap()
            {
                Ok(reply) => {
                    assert_eq!(
                        reply.into_inner().missing_blob_digests,
                        std::slice::from_ref(&b.digest)
                    );
                    break;
                }
                Err(status) if status.code() == Code::Unavailable => {
                    sleep(Duration::from_millis(100)).await
                }
                Err(status) => panic!("unexpected reconnect status: {status}"),
            }
        }
    })
    .await
    .expect("reconnect deadline");
    assert_eq!(
        timeout(READ, cache.get_action_result(get))
            .await
            .unwrap()
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    let reply = timeout(
        READ,
        cas.batch_read_blobs(api::BatchReadBlobsRequest {
            digests: vec![b.digest.clone()],
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner()
    .responses;
    assert_eq!(reply.len(), 1);
    assert_eq!(reply[0].digest.as_ref(), Some(&b.digest));
    assert_eq!(
        reply[0].status.as_ref().map_or(0, |s| s.code),
        Code::NotFound as i32
    );
    assert!(reply[0].data.is_empty());

    let metrics = reopened.ready.inventory.unwrap();
    delta(metrics, 0, exact(&client, &b, 0, 0, READ)).await;
    drop((client, cas, cache));
    stop(front);
    let fresh = frontend(&root, port, Some(RAM), None);
    let client = connect(fresh.ready.address).await;
    delta(metrics, 1, async {
        assert_eq!(
            read(&client, b.request(0, 0), &[], READ).await,
            Code::NotFound
        );
    })
    .await;
    drop(client);
    stop(fresh);
    stop(reopened);
}

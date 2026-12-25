use super::*;
use prost::Message as _;
use std::{error::Error as _, fs::OpenOptions, os::unix::fs::FileExt};
use wire::build::bazel::remote::execution::v2::{ActionResult, OutputFile};

#[tokio::test]
async fn automatic_policy_selects_the_expected_victim_on_both_read_paths() {
    let root = TestRoot::new().unwrap();
    let [a, b, c, _, _] = blobs();
    // FIFO consumes A's slot. Second chance rotates A after the single
    // successful read, so it consumes B's tail slot instead.
    for (label, policy, via_stream, hits, miss, disk) in [
        ("default", None, false, [&a, &b], &c, [&a, &b]),
        ("fifo", Some("fifo"), true, [&b, &c], &a, [&c, &b]),
        (
            "chance-batch",
            Some("second-chance"),
            false,
            [&a, &c],
            &b,
            [&a, &c],
        ),
        (
            "chance-stream",
            Some("second-chance"),
            true,
            [&a, &c],
            &b,
            [&a, &c],
        ),
    ] {
        let dir = root.store(label).unwrap();
        let command = || owner_command(&root, &dir, policy, 2 * BLOCK, false);
        let (owner, client) = start(&root, command(), false).await;
        let mut wire = stream(&owner).await;
        client.put(&[&a]).await.unwrap();
        client.put(&[&b]).await.unwrap();
        if via_stream {
            stream_read(&mut wire, &a).await.unwrap();
        } else {
            client.read(&[&a], &[]).await.unwrap();
        }
        if policy.is_none() {
            batch(&client, &[(&c, Code::ResourceExhausted)]).await;
            rpc::expect_code(stream_write(&mut wire, &c).await, Code::ResourceExhausted).unwrap();
        } else if via_stream {
            client.put(&[&c]).await.unwrap();
        } else {
            stream_write(&mut wire, &c).await.unwrap();
        }
        client.verify(&hits, &[miss]).await.unwrap();
        rpc::expect_code(stream_read(&mut wire, miss).await, Code::NotFound).unwrap();
        segment(&dir, &disk);
        drop(wire);
        stop(owner, client).await;

        let (owner, client) = start(&root, command(), false).await;
        client.verify(&hits, &[miss]).await.unwrap();
        segment(&dir, &disk);
        stop(owner, client).await;
    }
}

async fn metrics(owner: &Service, expected: [u64; 8]) {
    let text = http::scrape(owner.ready.inventory.unwrap()).await;
    let mut actual: Vec<_> = text
        .lines()
        .filter(|line| line.starts_with("forge_cache_retention_"))
        .collect();
    let [
        stored,
        tail,
        gap,
        full,
        invalid,
        inspections,
        candidates,
        rotations,
    ] = expected;
    let mut expected: Vec<_> = [
        ("stored", stored),
        ("tail", tail),
        ("gap", gap),
        ("full", full),
        ("invalid", invalid),
    ]
    .into_iter()
    .map(|(name, amount)| {
        format!("forge_cache_retention_items_total{{outcome=\"{name}\"}} {amount}")
    })
    .collect();
    expected.extend([
        format!("forge_cache_retention_inspections_total {inspections}"),
        format!("forge_cache_retention_candidates_total {candidates}"),
        format!("forge_cache_retention_rotations_total {rotations}"),
    ]);
    actual.sort_unstable();
    expected.sort_unstable();
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn grouped_retry_protects_successful_keys_and_stops_after_one_replacement() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("grouped").unwrap();
    let [a, b, c, d, e] = blobs();
    let mismatched = Blob {
        digest: d.digest.clone(),
        bytes: e.bytes.clone(),
    };
    let command = || owner_command(&root, &dir, Some("fifo"), 3 * BLOCK, true);
    let (owner, client) = start(&root, command(), true).await;
    batch(
        &client,
        &[
            (&a, Code::Ok),
            (&b, Code::Ok),
            (&d, Code::Ok),
            (&c, Code::ResourceExhausted),
        ],
    )
    .await;
    client.verify(&[&a, &b, &d], &[&c]).await.unwrap();
    segment(&dir, &[&a, &b, &d]);

    batch(
        &client,
        &[
            (&mismatched, Code::InvalidArgument),
            (&c, Code::Ok),
            (&a, Code::Ok),
            (&e, Code::ResourceExhausted),
        ],
    )
    .await;
    client.verify(&[&a, &c, &d], &[&b, &e]).await.unwrap();
    segment(&dir, &[&a, &c, &d]);
    metrics(&owner, [4, 0, 1, 2, 1, 2, 1, 0]).await;
    stop(owner, client).await;

    let (owner, client) = start(&root, command(), true).await;
    client.verify(&[&a, &c, &d], &[&b, &e]).await.unwrap();
    segment(&dir, &[&a, &c, &d]);
    metrics(&owner, [0; 8]).await;
    stop(owner, client).await;
}

#[tokio::test]
async fn action_result_bytes_and_dependency_pins_survive_restart() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("action").unwrap();
    let [a, b, c, d, _] = blobs();
    let key = rpc::digest(b"compile");
    let one = ActionResult {
        output_files: vec![OutputFile {
            path: "out.o".to_owned(),
            digest: Some(a.digest.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let both = ActionResult {
        stdout_digest: Some(c.digest.clone()),
        ..one.clone()
    };
    // The Digest wire size is 69. The nested file and its path add 80
    // bytes in total, and the stdout field adds 71 more.
    assert_eq!(one.encoded_len(), 80);
    assert_eq!(both.encoded_len(), 151);
    let command = || owner_command(&root, &dir, Some("fifo"), 2 * BLOCK + 151, false);
    let (owner, client) = start(&root, command(), false).await;
    client.put(&[&a, &b]).await.unwrap();
    assert_eq!(client.update(&key, &one).await.unwrap(), one);
    client.put(&[&c]).await.unwrap();
    client.verify(&[&a, &c], &[&b]).await.unwrap();
    assert_eq!(
        client.action(&key).await.unwrap().output_files[0].digest,
        Some(a.digest.clone())
    );
    assert_eq!(client.update(&key, &both).await.unwrap(), both);
    segment(&dir, &[&a, &c]);
    stop(owner, client).await;

    let (owner, client) = start(&root, command(), false).await;
    batch(&client, &[(&d, Code::ResourceExhausted)]).await;
    client.verify(&[&a, &c], &[&b, &d]).await.unwrap();
    assert_eq!(client.action(&key).await.unwrap(), both);
    segment(&dir, &[&a, &c]);
    stop(owner, client).await;
}

#[tokio::test]
async fn a_frontend_read_protects_a_blob_with_singleton_sharing() {
    a_read_through_one_frontend_protects_the_blob_from_the_other(true).await;
}

#[tokio::test]
async fn a_frontend_read_protects_a_blob_without_singleton_sharing() {
    a_read_through_one_frontend_protects_the_blob_from_the_other(false).await;
}

async fn a_read_through_one_frontend_protects_the_blob_from_the_other(share_reads: bool) {
    let root = TestRoot::new().unwrap();
    let dir = root.store("frontend").unwrap();
    let [a, b, c, _, _] = blobs();
    let (owner, direct) = start(
        &root,
        owner_command(&root, &dir, Some("second-chance"), 2 * BLOCK, false),
        false,
    )
    .await;
    let (left, left_client) = start(&root, frontend(&owner, share_reads), false).await;
    let (right, right_client) = start(&root, frontend(&owner, share_reads), false).await;
    left_client.put(&[&a, &b]).await.unwrap();
    right_client.verify(&[&a], &[]).await.unwrap();
    left_client.put(&[&c]).await.unwrap();
    for client in [&left_client, &right_client, &direct] {
        client.verify(&[&a, &c], &[&b]).await.unwrap();
    }
    segment(&dir, &[&a, &c]);
    stop(right, right_client).await;
    stop(left, left_client).await;
    stop(owner, direct).await;
}

fn fenced_status(status: &Status) -> bool {
    match status.code() {
        Code::Unavailable | Code::DataLoss | Code::Cancelled => true,
        // A fenced process can close the connection before the client
        // finishes writing its HTTP/2 request. Require the actual I/O
        // cause. A server-authored status with the same text is insufficient.
        Code::Unknown if status.message() == "transport error" => {
            let mut source = status.source();
            while let Some(cause) = source {
                if let Some(io) = cause.downcast_ref::<std::io::Error>() {
                    return matches!(
                        io.kind(),
                        std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
                    );
                }
                source = cause.source();
            }
            false
        }
        // tonic maps a remote RST_STREAM(NO_ERROR) to INTERNAL. Require its
        // transport cause rather than accepting an application INTERNAL.
        Code::Internal => {
            let mut source = status.source();
            while let Some(cause) = source {
                if cause.to_string() == "stream error received: not a result of an error" {
                    return true;
                }
                source = cause.source();
            }
            false
        }
        _ => false,
    }
}

#[test]
fn a_generic_internal_error_cannot_satisfy_the_fence_probe() {
    let mut broken = Status::unknown("transport error");
    assert!(!fenced_status(&broken));
    broken.set_source(std::sync::Arc::new(std::io::Error::other("broken pipe")));
    assert!(!fenced_status(&broken));
    broken.set_source(std::sync::Arc::new(std::io::Error::from(
        std::io::ErrorKind::BrokenPipe,
    )));
    assert!(fenced_status(&broken));
    broken.set_source(std::sync::Arc::new(std::io::Error::other(
        "connection reset",
    )));
    assert!(!fenced_status(&broken));
    broken.set_source(std::sync::Arc::new(std::io::Error::from(
        std::io::ErrorKind::ConnectionReset,
    )));
    assert!(fenced_status(&broken));
    broken.set_source(std::sync::Arc::new(std::io::Error::from(
        std::io::ErrorKind::TimedOut,
    )));
    assert!(!fenced_status(&broken));
    assert!(!fenced_status(&Status::internal("storage failure")));
    assert!(!fenced_status(&Status::internal(
        "h2 protocol error: stream error received: not a result of an error"
    )));
    assert!(!fenced_status(&Status::deadline_exceeded("timed out")));
    let mut reset = Status::internal("h2 protocol error");
    reset.set_source(std::sync::Arc::new(std::io::Error::other(
        "stream error received: not a result of an error",
    )));
    assert!(fenced_status(&reset));
}

#[tokio::test]
async fn a_failed_victim_check_exits_without_replacing_the_damaged_extent() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("fence").unwrap();
    let [a, b, c, _, _] = blobs();
    let command = || owner_command(&root, &dir, Some("fifo"), BLOCK, false);
    let (mut owner, client) = start(&root, command(), false).await;
    client.put(&[&a]).await.unwrap();
    segment(&dir, &[&a]);
    let target = OpenOptions::new()
        .write(true)
        .open(dir.join("payload.v1.seg"))
        .unwrap();
    target.write_all_at(&b.bytes, 0).unwrap();
    let status = client
        .batch(&[&c])
        .await
        .expect_err("corrupt victim unexpectedly admitted");
    assert!(fenced_status(&status), "unexpected failure: {status:?}");
    drop(client);
    let exit = owner
        .wait(FENCE)
        .expect("owner must exit on its own after a failed victim check");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(
        exit.stderr
            .contains("retention state unavailable, restart required"),
        "{exit:?}"
    );
    segment(&dir, &[&b]);

    target.write_all_at(&a.bytes, 0).unwrap();
    drop(target);
    let (owner, client) = start(&root, command(), false).await;
    client.verify(&[&a], &[&c]).await.unwrap();
    segment(&dir, &[&a]);
    stop(owner, client).await;
}

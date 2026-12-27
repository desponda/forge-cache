//! A 128 MiB file action and a small sidecar on an explicitly launched large cluster.
//! Use a disposable Linux TMPDIR supporting O_TMPFILE with at least 1 GiB available.
//! cargo test --offline --locked --manifest-path native/service/Cargo.toml --test large_cluster supervised_file::maximum_file_action_survives_strict_reopen -- --ignored --exact --test-threads=1
use super::{
    BOUNDARY, Channel, Code, MAX_SIZE, READ_FRAME, RPC, START, Service, Streams, TestRoot,
    WRITE_FRAME, WriteRequest, api, assert_empty_spool, check_presence, check_router_limit,
    check_status, connect, fill, fs, large_digest, owner, owner_pin, read_exact, request, router,
    stop, timeout, upload_frames,
};
use crate::restart_ports::{release, reserve};
use api::action_cache_client::ActionCacheClient;
use sha2::{Digest as _, Sha256};
use std::time::Duration;

const SIDECAR_SIZE: usize = 73;
const QUOTA: usize = 256 << 20;
const BATCH_LIMIT: i64 = 3 << 20;

async fn standard_profile_limit(root: &TestRoot, upload: &str) {
    let owners: [Service; 3] = std::array::from_fn(|slot| {
        let dir = root.store(&format!("standard-owner-{slot}")).unwrap();
        root.start(root.owner(&dir, 0), START)
            .expect("start standard owner")
    });
    let dir = root.store("standard-authority").unwrap();
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let authority = root
        .start(root.router(&dir, 0, &[ports]), START)
        .expect("start standard authority without a spool");
    let channel = connect(authority.ready.address).await;
    let limits = api::capabilities_client::CapabilitiesClient::new(channel.clone())
        .get_capabilities(request(api::GetCapabilitiesRequest::default(), None))
        .await
        .expect("standard capabilities")
        .into_inner()
        .cache_capabilities
        .expect("standard CAS capabilities");
    assert_eq!(limits.max_cas_blob_size_bytes, BOUNDARY as i64);
    assert_eq!(limits.max_batch_total_size_bytes, BATCH_LIMIT);

    // Send only a valid first frame. The explicit size refusal distinguishes
    // the standard limit from rejecting an incomplete or malformed upload.
    let mut data = vec![0; WRITE_FRAME];
    fill(0, &mut data);
    let error = Streams::new(channel)
        .write(request(
            tokio_stream::iter([WriteRequest {
                resource_name: upload.to_owned(),
                data,
                ..Default::default()
            }]),
            None,
        ))
        .await
        .expect_err("standard authority accepted the large upload envelope");
    assert_eq!(error.code(), Code::InvalidArgument, "{error}");
    assert_eq!(error.message(), "blob exceeds 16 MiB");
    stop(authority);
    owners.into_iter().for_each(stop);
}

async fn get_file_action(channel: Channel, key: &api::Digest, expected: &api::ActionResult) {
    // If the server tries to inline the large object, the client still
    // refuses an oversized reply rather than buffering the output.
    let actual = ActionCacheClient::new(channel)
        .max_decoding_message_size(4096)
        .get_action_result(request(
            api::GetActionResultRequest {
                action_digest: Some(key.clone()),
                digest_function: 1,
                inline_stdout: true,
                inline_output_files: vec!["release.bin".into(), "release.map".into()],
                ..Default::default()
            },
            None,
        ))
        .await
        .expect("get bounded file action despite inline hints")
        .into_inner();
    assert_eq!(
        &actual, expected,
        "file action changed or included inline data"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated Linux volume for three 128 MiB replicas and scratch"]
async fn maximum_file_action_survives_strict_reopen() {
    timeout(Duration::from_secs(220), exercise())
        .await
        .expect("large file action test deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let space = rustix::fs::statvfs(root.path()).expect("measure disposable volume");
    assert!(
        space.f_bavail.saturating_mul(space.f_frsize) >= 1 << 30,
        "set TMPDIR to a disposable Linux volume with at least 1 GiB free"
    );
    let sizes = [MAX_SIZE, SIDECAR_SIZE];
    let digests = sizes.map(large_digest);
    let blobs = digests
        .each_ref()
        .map(|d| format!("blobs/{}/{}", d.hash, d.size_bytes));
    let uploads = blobs
        .each_ref()
        .map(|blob| format!("uploads/file-action/{blob}"));
    let [a, b, c, router_listener] = reserve::<4>().unwrap();
    standard_profile_limit(&root, &uploads[0]).await;

    let spool = root.store("scratch").unwrap().canonicalize().unwrap();
    let authority = root.store("large-authority").unwrap();
    let dirs =
        std::array::from_fn::<_, 3, _>(|slot| root.store(&format!("large-owner-{slot}")).unwrap());
    let owners = [(&dirs[0], a), (&dirs[1], b), (&dirs[2], c)]
        .map(|(dir, listener)| owner(&root, dir, release(listener), QUOTA, false));
    let peers = owners.each_ref().map(|owner| owner.ready.address.port());
    let cluster = router(
        &root,
        &authority,
        &spool,
        release(router_listener),
        peers,
        false,
    );
    let address = cluster.ready.address;
    let membership = || {
        ["placement.v1", "members.v1"]
            .map(|name| fs::read(authority.join(name)).expect("durable placement and membership"))
    };
    let original_membership = membership();
    let mut pins = Vec::with_capacity(3);
    for owner in &owners {
        let pin = owner_pin(connect(owner.ready.address).await, None).await;
        assert!(!pins.contains(&pin), "owners must have distinct pins");
        pins.push(pin);
    }

    let channel = connect(address).await;
    check_router_limit(channel.clone()).await;
    let mut streams = Streams::new(channel.clone()).max_decoding_message_size(READ_FRAME + 16);
    for (size, upload) in sizes.into_iter().zip(&uploads) {
        assert_empty_spool(&spool);
        let reply = timeout(
            RPC,
            streams.write(request(upload_frames(upload.clone(), size), None)),
        )
        .await
        .expect("file upload deadline")
        .expect("strict three-owner upload acknowledgment");
        assert_eq!(reply.into_inner().committed_size, size as i64);
        check_status(&mut streams, None, upload, Some(size as i64)).await;
    }
    drop(streams);

    let action = b"large release artifact with map sidecar";
    let key = api::Digest {
        hash: format!("{:x}", Sha256::digest(action)),
        size_bytes: action.len() as i64,
    };
    let expected = api::ActionResult {
        exit_code: 0,
        stdout_digest: Some(digests[1].clone()),
        output_files: ["release.bin", "release.map"]
            .into_iter()
            .zip(&digests)
            .enumerate()
            .map(|(index, (path, digest))| api::OutputFile {
                path: path.into(),
                digest: Some(digest.clone()),
                is_executable: index == 0,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let echoed = ActionCacheClient::new(channel.clone())
        .max_decoding_message_size(4096)
        .update_action_result(request(
            api::UpdateActionResultRequest {
                action_digest: Some(key.clone()),
                action_result: Some(expected.clone()),
                digest_function: 1,
                ..Default::default()
            },
            None,
        ))
        .await
        .expect("publish a file action referring to the exact 128 MiB object")
        .into_inner();
    assert_eq!(echoed, expected);
    get_file_action(channel, &key, &expected).await;
    assert_empty_spool(&spool);
    stop(cluster);
    owners.into_iter().for_each(stop);
    assert_empty_spool(&spool);

    let owners = std::array::from_fn::<_, 3, _>(|i| owner(&root, &dirs[i], peers[i], QUOTA, true));
    let cluster = router(&root, &authority, &spool, address.port(), peers, true);
    assert_eq!(cluster.ready.address, address);
    assert_eq!(membership(), original_membership);
    let channel = connect(address).await;
    get_file_action(channel.clone(), &key, &expected).await;
    let mut routed = Streams::new(channel).max_decoding_message_size(READ_FRAME + 16);
    for (size, blob) in sizes.into_iter().zip(&blobs) {
        read_exact(&mut routed, None, blob, 0, 0, size).await;
    }
    drop(routed);

    // Action Cache stays on the authority. Prove the dependencies behind
    // its retained result separately on every original pinned owner.
    for (owner, pin) in owners.iter().zip(&pins) {
        let channel = connect(owner.ready.address).await;
        owner_pin(channel.clone(), Some(pin)).await;
        for digest in &digests {
            check_presence(channel.clone(), Some(pin), digest, true).await;
        }
        let mut direct = Streams::new(channel).max_decoding_message_size(READ_FRAME + 16);
        for (size, blob) in sizes.into_iter().zip(&blobs) {
            read_exact(&mut direct, Some(pin), blob, 0, 0, size).await;
        }
    }
    stop(cluster);
    owners.into_iter().for_each(stop);
    assert_empty_spool(&spool);
    assert_eq!(membership(), original_membership);
}

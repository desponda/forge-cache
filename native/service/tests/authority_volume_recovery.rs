#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

//! Strict serving reopen refuses incomplete authority volumes and preserves commits.
#[allow(dead_code)]
mod support;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use forge_service::store::Store;
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeSet, ffi::OsString, fs, net::SocketAddrV4, path::Path, process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tonic::transport::{Channel, Endpoint};
use wire::build::bazel::remote::execution::v2::{
    ActionResult, BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest, GetActionResultRequest,
    UpdateActionResultRequest, action_cache_client::ActionCacheClient, batch_update_blobs_request,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

const START: Duration = Duration::from_secs(5);
const RPC: Duration = Duration::from_secs(3);
const PAYLOAD: [u8; 4096] = [0x57; 4096];
const OWED: [u8; 4096] = [0x81; 4096];
const REQUIRE_EXISTING: &str = "FORGE_REQUIRE_EXISTING_STORE";

fn channel(address: SocketAddrV4) -> Channel {
    Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(RPC)
        .timeout(RPC)
        .connect_lazy()
}

fn digest(bytes: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).expect("stop fixture service");
    assert!(exit.status.success(), "{exit:?}");
}

async fn read_exact(address: SocketAddrV4, key: &Digest, payload: &[u8]) {
    let reply = ContentAddressableStorageClient::new(channel(address))
        .batch_read_blobs(BatchReadBlobsRequest {
            digests: vec![key.clone()],
            digest_function: 1,
            ..Default::default()
        })
        .await
        .expect("read committed blob")
        .into_inner();
    let [item] = reply.responses.as_slice() else {
        panic!("expected one read result: {reply:?}");
    };
    assert_eq!(item.digest.as_ref(), Some(key));
    assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);
    assert_eq!(item.compressor, 0);
    assert_eq!(item.data.as_ref(), payload);
}

async fn write(address: SocketAddrV4, key: &Digest, payload: &[u8]) {
    let reply = ContentAddressableStorageClient::new(channel(address))
        .batch_update_blobs(BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(key.clone()),
                data: payload.to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .expect("acknowledge write through router")
        .into_inner();
    let [item] = reply.responses.as_slice() else {
        panic!("expected one write result: {reply:?}");
    };
    assert_eq!(item.digest.as_ref(), Some(key));
    assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);
}

async fn read_action(address: SocketAddrV4, key: &Digest, expected: &ActionResult) {
    let actual = ActionCacheClient::new(channel(address))
        .get_action_result(GetActionResultRequest {
            action_digest: Some(key.clone()),
            digest_function: 1,
            ..Default::default()
        })
        .await
        .expect("read committed action from reopened authority")
        .into_inner();
    assert_eq!(&actual, expected);
}

fn entries(path: &Path) -> BTreeSet<OsString> {
    fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect()
}

fn assert_refused(root: &TestRoot, command: Command, authority: &Path, case: &str) {
    let before = entries(authority);
    let Err(error) = root.start(command, START) else {
        panic!("router reported readiness with {case}");
    };
    let exit = error.exit.expect("router must exit before readiness");
    assert!(error.cleanup_error.is_none());
    assert_eq!(exit.status.code(), Some(1), "{case}: {exit:?}");
    assert!(exit.stdout.is_empty(), "{case}: {exit:?}");
    assert_eq!(
        entries(authority),
        before,
        "startup changed files with {case}"
    );
}

fn assert_pending(authority: &Path) {
    // Same bounds as the fixture's service command. Audit the durable index
    // only after the authority has exited and the original files are present.
    for name in ["index.v1.redb", "payload.v1.seg"] {
        assert!(authority.join(name).symlink_metadata().unwrap().is_file());
    }
    let store = Store::open(authority, 16 << 20, 1024, 4096).unwrap();
    let key: [u8; 32] = Sha256::digest(OWED).into();
    assert_eq!(
        store.pending_repairs(None).unwrap(),
        [(key, OWED.len() as u64)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_authority_reopen_refuses_incomplete_volumes_and_preserves_commits() {
    let root = TestRoot::new().unwrap();
    let authority = root.store("authority").unwrap();
    let saved = root.store("detached").unwrap();
    let dirs = std::array::from_fn::<_, 3, _>(|i| root.store(&format!("owner-{i}")).unwrap());
    let owners = dirs.each_ref().map(|dir| {
        root.start(root.owner(dir, 0), START)
            .expect("bootstrap owner")
    });
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let mut bootstrap = root.router(&authority, 0, &[ports]);
    bootstrap.env("FORGE_MIRROR_ACKS", "3");
    let service = root
        .start(bootstrap, START)
        .expect("bootstrap unflagged router");
    let address = service.ready.address;
    let reopen = |acks: &str| {
        let mut command = root.router(&authority, address.port(), &[ports]);
        command
            .env(REQUIRE_EXISTING, "1")
            .env("FORGE_MIRROR_ACKS", acks);
        command
    };
    let payload_key = digest(&PAYLOAD);
    write(address, &payload_key, &PAYLOAD).await;

    let action_key = digest(b"authority recovery fixture action");
    let action = ActionResult {
        exit_code: 7,
        stdout_digest: Some(payload_key.clone()),
        ..Default::default()
    };
    let mut actions = ActionCacheClient::new(channel(address));
    assert_eq!(
        actions
            .update_action_result(UpdateActionResultRequest {
                action_digest: Some(action_key.clone()),
                action_result: Some(action.clone()),
                digest_function: 1,
                ..Default::default()
            })
            .await
            .expect("commit action referencing the mirrored blob")
            .into_inner(),
        action
    );
    drop(actions);
    stop(service);
    owners.into_iter().for_each(stop);

    // Every direct read now comes from an owner that reopened its original store.
    let owners = std::array::from_fn::<_, 3, _>(|i| {
        let mut command = root.owner(&dirs[i], ports[i]);
        command.env(REQUIRE_EXISTING, "1");
        root.start(command, START)
            .expect("reopen owner at its enrolled port")
    });
    let service = root
        .start(reopen("3"), START)
        .expect("reopen intact authority");
    read_action(service.ready.address, &action_key, &action).await;
    stop(service);

    // Keep the same configured path and ports while replacing the directory.
    let original = saved.join("original");
    fs::rename(&authority, &original).unwrap();
    fs::create_dir(&authority).unwrap();
    assert_refused(&root, reopen("3"), &authority, "a blank replacement");
    for owner in &owners {
        read_exact(owner.ready.address, &payload_key, &PAYLOAD).await;
    }
    fs::remove_dir(&authority).unwrap();
    fs::rename(&original, &authority).unwrap();

    let members = authority.join("members.v1");
    let expected_members = fs::read(&members).unwrap();
    for missing in [
        &["index.v1.redb"][..],
        &["payload.v1.seg"][..],
        &["index.v1.redb", "payload.v1.seg"][..],
        &["members.v1"][..],
    ] {
        for name in missing {
            fs::rename(authority.join(name), saved.join(name)).unwrap();
        }
        assert_refused(
            &root,
            reopen("3"),
            &authority,
            &format!("missing {missing:?}"),
        );
        for owner in &owners {
            read_exact(owner.ready.address, &payload_key, &PAYLOAD).await;
        }
        for name in missing {
            fs::rename(saved.join(name), authority.join(name)).unwrap();
        }
        assert_eq!(fs::read(&members).unwrap(), expected_members);
    }

    let service = root
        .start(reopen("3"), START)
        .expect("reopen restored authority");
    read_exact(service.ready.address, &payload_key, &PAYLOAD).await;
    read_action(service.ready.address, &action_key, &action).await;
    stop(service);

    // A stopped third owner keeps the acknowledged repair obligation pending
    // across another flagged reopen. Verify the obligation in the durable index.
    let [first, second, third] = owners;
    stop(third);
    let service = root
        .start(reopen("2"), START)
        .expect("reopen with a missing peer");
    let owed_key = digest(&OWED);
    write(service.ready.address, &owed_key, &OWED).await;
    stop(service);
    assert_pending(&authority);
    let index = authority.join("index.v1.redb");
    let detached_index = saved.join("index.v1.redb");
    fs::rename(&index, &detached_index).unwrap();
    assert_refused(&root, reopen("2"), &authority, "the debt index detached");
    fs::rename(detached_index, index).unwrap();

    let service = root
        .start(reopen("2"), START)
        .expect("reopen with pending debt");
    for owner in [&first, &second] {
        read_exact(owner.ready.address, &owed_key, &OWED).await;
    }
    stop(service);
    assert_pending(&authority);
    stop(first);
    stop(second);
}

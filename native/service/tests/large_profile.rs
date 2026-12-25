//! Validate the large-owner configuration boundary with small CAS traffic.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use sha2::{Digest as _, Sha256};
use std::{collections::BTreeSet, ffi::OsString, fs, path::Path, process::Command, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{Code, Request, transport::Channel};
use wire::build::bazel::remote::execution::v2 as api;

const LARGE: &str = "FORGE_LARGE_BLOBS";
const STRICT: &str = "FORGE_REQUIRE_EXISTING_STORE";
const STANDARD_INDEX: &str = "index.v1.redb";
const LARGE_INDEX: &str = "index.large.v1.redb";
const PAYLOAD: &str = "payload.v1.seg";
const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(5);
const STOP: Duration = Duration::from_secs(5);
const DATA: &[u8] = b"small owner profile witness";
const STANDARD_LIMIT: i64 = 16 << 20;
const LARGE_LIMIT: i64 = 128 << 20;
const BATCH_LIMIT: i64 = 3 << 20;

type Cas = api::content_addressable_storage_client::ContentAddressableStorageClient<Channel>;

fn entries(dir: &Path) -> BTreeSet<OsString> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect()
}

fn profile(root: &TestRoot, dir: &Path, large: bool, strict: bool) -> Command {
    let mut cmd = root.owner(dir, 0);
    if large {
        cmd.env(LARGE, "1");
    }
    if strict {
        cmd.env(STRICT, "1");
    }
    cmd
}

fn refused(root: &TestRoot, dir: &Path, command: Command, case: &str, diagnostic: &str) {
    let before = entries(dir);
    let Err(error) = root.start(command, START) else {
        panic!("{case}: incompatible settings reported readiness");
    };
    assert!(error.cleanup_error.is_none(), "{case}: {error}");
    let exit = error
        .exit
        .expect("expected a startup rejection before readiness");
    assert_eq!(exit.status.code(), Some(1), "{case}: {exit:?}");
    assert!(exit.stdout.is_empty(), "{case}: {exit:?}");
    assert!(exit.stderr.contains(diagnostic), "{case}: {exit:?}");
    assert_eq!(
        entries(dir),
        before,
        "{case}: startup changed the store files"
    );
}

fn stop(mut service: Service) {
    let exit = service.terminate(STOP).expect("stop and reap owner");
    assert!(exit.status.success(), "{exit:?}");
}

fn request<T>(payload: T) -> Request<T> {
    let mut request = Request::new(payload);
    request.set_timeout(RPC);
    request
}

async fn client(service: &Service, expected_limit: i64) -> Cas {
    let address = service.ready.address;
    let channel = timeout(
        RPC,
        Channel::from_shared(format!("http://{address}"))
            .unwrap()
            .connect(),
    )
    .await
    .expect("connect deadline")
    .expect("connect to owner");
    let mut capabilities = api::capabilities_client::CapabilitiesClient::new(channel.clone());
    let cache = timeout(
        RPC,
        capabilities.get_capabilities(request(api::GetCapabilitiesRequest::default())),
    )
    .await
    .expect("capabilities deadline")
    .expect("get capabilities")
    .into_inner()
    .cache_capabilities
    .expect("owner cache capabilities");
    assert_eq!(cache.max_cas_blob_size_bytes, expected_limit);
    assert_eq!(cache.max_batch_total_size_bytes, BATCH_LIMIT);
    Cas::new(channel)
}

fn blob() -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(DATA)),
        size_bytes: DATA.len() as i64,
    }
}

fn read_request(digest: api::Digest) -> Request<api::BatchReadBlobsRequest> {
    request(api::BatchReadBlobsRequest {
        digests: vec![digest],
        ..Default::default()
    })
}

async fn check_batch_limit(cas: &mut Cas) {
    // Vary only the declared size. A miss at the boundary transfers no payload
    // while the one-byte excess must fail the batch before doing a lookup.
    let mut digest = api::Digest {
        hash: blob().hash,
        size_bytes: BATCH_LIMIT,
    };
    let accepted = timeout(RPC, cas.batch_read_blobs(read_request(digest.clone())))
        .await
        .expect("batch boundary deadline")
        .expect("batch at limit must reach per-item lookup")
        .into_inner();
    let [item] = accepted.responses.as_slice() else {
        panic!("expected one response at the batch boundary");
    };
    assert_eq!(item.digest.as_ref(), Some(&digest));
    assert!(item.data.is_empty());
    assert_eq!(
        item.status.as_ref().map(|s| s.code),
        Some(Code::NotFound as i32)
    );

    digest.size_bytes += 1;
    let status = timeout(RPC, cas.batch_read_blobs(read_request(digest)))
        .await
        .expect("over-limit batch deadline")
        .expect_err("over-limit batch must be rejected as a whole");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(status.message().contains("batch exceeds 3 MiB"), "{status}");
}

async fn seed(cas: &mut Cas) {
    let response = timeout(
        RPC,
        cas.batch_update_blobs(request(api::BatchUpdateBlobsRequest {
            requests: vec![api::batch_update_blobs_request::Request {
                digest: Some(blob()),
                data: DATA.to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        })),
    )
    .await
    .expect("CAS seed deadline")
    .expect("seed small blob")
    .into_inner();
    let [item] = response.responses.as_slice() else {
        panic!("expected one write acknowledgement");
    };
    assert_eq!(item.digest.as_ref(), Some(&blob()));
    assert!(
        item.status.as_ref().is_none_or(|status| status.code == 0),
        "{item:?}"
    );
}

async fn verify(cas: &mut Cas) {
    let response = timeout(RPC, cas.batch_read_blobs(read_request(blob())))
        .await
        .expect("CAS readback deadline")
        .expect("read small blob")
        .into_inner();
    let [item] = response.responses.as_slice() else {
        panic!("expected one read response");
    };
    assert_eq!(item.digest.as_ref(), Some(&blob()));
    assert!(
        item.status.as_ref().is_none_or(|status| status.code == 0),
        "{item:?}"
    );
    assert_eq!(item.compressor, api::compressor::Value::Identity as i32);
    assert_eq!(item.data.as_ref(), DATA);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serving_profiles_advertise_limits_and_require_matching_index_on_reopen() {
    let root = TestRoot::new().unwrap();
    for (large, index, other, limit) in [
        (false, STANDARD_INDEX, LARGE_INDEX, STANDARD_LIMIT),
        (true, LARGE_INDEX, STANDARD_INDEX, LARGE_LIMIT),
    ] {
        let dir = root.store(index).unwrap();
        let owner = root
            .start(profile(&root, &dir, large, false), START)
            .expect("start owner with matching profile");
        let mut cas = client(&owner, limit).await;
        check_batch_limit(&mut cas).await;
        seed(&mut cas).await;
        verify(&mut cas).await;
        drop(cas);
        stop(owner);

        assert!(dir.join(index).is_file(), "expected {index}");
        let payload = dir.join(PAYLOAD);
        assert!(payload.is_file());
        let size = payload.metadata().unwrap().len();
        assert!(size > 0, "small write must reach the payload file");
        assert!(!entries(&dir).contains(&OsString::from(other)));
        for strict in [false, true] {
            refused(
                &root,
                &dir,
                profile(&root, &dir, !large, strict),
                "wrong index profile",
                "different index format",
            );
            assert_eq!(payload.metadata().unwrap().len(), size);
        }

        let mut reopen = profile(&root, &dir, large, true);
        if large {
            // An explicit disabled option is compatible with large storage.
            reopen.envs([
                ("FORGE_RETENTION", "off"),
                ("FORGE_TRACK_OWNERS", "0"),
                ("FORGE_PREFILL_SOURCE", "0"),
                ("FORGE_LOCAL_VERIFY", "0"),
            ]);
        }
        let owner = root
            .start(reopen, START)
            .expect("strict reopen with matching profile");
        let mut cas = client(&owner, limit).await;
        verify(&mut cas).await;
        drop(cas);
        stop(owner);
        assert!(!entries(&dir).contains(&OsString::from(other)));
    }
}

#[test]
fn large_owner_rejects_each_incompatible_storage_feature_before_initializing() {
    let root = TestRoot::new().unwrap();
    for (setting, enabled) in [
        ("FORGE_RETENTION", "fifo"),
        ("FORGE_TRACK_OWNERS", "1"),
        ("FORGE_PREFILL_SOURCE", "1"),
        ("FORGE_LOCAL_VERIFY", "1"),
    ] {
        let dir = root.store(setting).unwrap();
        let mut command = profile(&root, &dir, true, false);
        command.env(setting, enabled);
        if setting == "FORGE_TRACK_OWNERS" {
            // A missing inventory port would fail even without large mode.
            command.env("FORGE_INVENTORY_PORT", "0");
        }
        refused(&root, &dir, command, setting, LARGE);
    }
}

#[test]
fn large_inventory_refuses_ineligible_startup_before_opening_storage() {
    let root = TestRoot::new().unwrap();
    for (name, large, value, diagnostic) in [
        (
            "ordinary",
            false,
            "1",
            "FORGE_LARGE_INVENTORY=1 requires FORGE_LARGE_BLOBS=1",
        ),
        ("invalid", true, "2", "FORGE_LARGE_INVENTORY must be 0 or 1"),
    ] {
        let dir = root.store(name).unwrap();
        let mut command = profile(&root, &dir, large, false);
        command.env("FORGE_LARGE_INVENTORY", value);
        refused(&root, &dir, command, name, diagnostic);
    }
}

#[test]
fn frontend_and_cluster_entry_points_reject_large_owner_mode() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("actions").unwrap();
    for role in ["frontend", "cluster", "cluster-current", "cluster-edge"] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command.env_clear().env(LARGE, "1").arg(role);
        match role {
            "frontend" => {
                command.args(["32001", "0"]);
            }
            "cluster" => {
                command.arg(&actions).args(["0", "32001,32002,32003"]);
            }
            "cluster-current" => {
                command.arg(&actions).arg("0");
            }
            "cluster-edge" => {
                command.arg(&actions).args(["0", "32001"]);
            }
            _ => unreachable!(),
        }
        refused(&root, &actions, command, role, LARGE);
    }
}

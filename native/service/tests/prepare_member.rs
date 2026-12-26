//! Offline identity provisioning must preserve the standard owner contract.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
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
use sha2::{Digest as _, Sha256, digest::Output as Hash};
use std::{
    fs,
    os::unix::fs::{PermissionsExt as _, symlink},
    path::Path,
    process::{Command, Output},
    time::Duration,
};
use support::TestRoot;
use tonic::{Request, transport::Endpoint};
use wire::build::bazel::remote::execution::v2::{
    GetCapabilitiesRequest, capabilities_client::CapabilitiesClient,
};

const START: Duration = Duration::from_secs(10);
const PAYLOAD: &str = "payload.v1.seg";
const INDEX: &str = "index.v1.redb";

fn command(dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().arg("prepare-member").arg(dir);
    command
}

fn run(command: &mut Command) -> Output {
    process::output(command, START, 4096).expect("bounded prepare-member subprocess")
}

fn prepared(dir: &Path) -> String {
    let output = run(&mut command(dir));
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let line = String::from_utf8(output.stdout).unwrap();
    let id = line
        .strip_suffix('\n')
        .expect("one newline-terminated identity");
    assert_eq!(id.len(), 64);
    assert!(id.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f')));
    assert!(id.bytes().any(|c| c != b'0'));
    id.to_owned()
}

fn refused(command: &mut Command, diagnostic: &str) {
    let output = run(command);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(diagnostic),
        "{output:?}"
    );
}

fn open(dir: &Path) -> Store {
    Store::open_existing(dir, 1 << 20, 1024, 4096).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fresh_identity_repeats_and_matches_strict_owner() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("candidate").unwrap();
    let id = prepared(&dir);
    assert_eq!(prepared(&dir), id);
    let mut entries = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    entries.sort_unstable();
    assert_eq!(entries, [INDEX, PAYLOAD].map(std::ffi::OsString::from));
    let persisted = open(&dir).member_id().unwrap().unwrap();
    assert_eq!(format!("{:x}", Hash::<Sha256>::from(persisted)), id);

    let mut cmd = root.owner(&dir, 0);
    cmd.env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_PREFILL_SOURCE", "1");
    let mut owner = root
        .start(cmd, START)
        .expect("strict standard owner starts");
    let mut caps = CapabilitiesClient::new(
        Endpoint::from_shared(format!("http://{}", owner.ready.address))
            .unwrap()
            .connect_timeout(START)
            .timeout(START)
            .connect_lazy(),
    );
    let response = caps
        .get_capabilities(Request::new(GetCapabilitiesRequest::default()))
        .await
        .unwrap();
    let pins = response.metadata().get_all("x-forge-static-replica-v1");
    assert_eq!(
        pins.iter()
            .map(|pin| pin.to_str().unwrap())
            .collect::<Vec<_>>(),
        [id.as_str()]
    );
    assert_eq!(
        response
            .into_inner()
            .cache_capabilities
            .unwrap()
            .max_cas_blob_size_bytes,
        16 << 20,
    );
    drop(caps);
    let busy = run(&mut command(&dir));
    assert_eq!(busy.status.code(), Some(1), "{busy:?}");
    assert!(busy.stdout.is_empty(), "{busy:?}");
    assert!(owner.terminate(START).unwrap().status.success());
    assert_eq!(prepared(&dir), id);
    assert_ne!(prepared(&root.store("different").unwrap()), id);
}

#[test]
fn a_receipt_alone_is_sufficient_to_refuse_owner_startup() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("actions").unwrap();
    let receipt = (8, [7; 32]);
    Store::open(&dir, 1 << 20, 1024, 4096)
        .unwrap()
        .accept_placement(receipt.0, receipt.1)
        .unwrap();
    // Exercise an incomplete volume restore, without either cluster file.
    let mut child = root.owner(&dir, 0);
    let result = process::output(&mut child, Duration::from_secs(3), 4096).unwrap();
    assert_eq!(result.status.code(), Some(1), "{result:?}");
    assert!(result.stdout.is_empty());
    let db = open(&dir);
    assert_eq!(db.member_id().unwrap(), None);
    assert_eq!(db.placement_receipt().unwrap(), Some(receipt));
}

#[test]
fn rejects_wrong_directory_files_and_environment_before_provisioning() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("empty").unwrap();
    let absent = dir.join("absent");
    let linked = root.path().join("symlink");
    symlink(&dir, &linked).unwrap();
    for path in [&absent, &linked] {
        let result = run(&mut command(path));
        assert_eq!(result.status.code(), Some(1), "{result:?}");
        assert!(result.stdout.is_empty(), "{result:?}");
    }
    assert!(!absent.exists());
    assert!(linked.symlink_metadata().unwrap().is_symlink());
    refused(command(&dir).arg("extra"), "usage");
    for flag in [
        "FORGE_REQUIRE_EXISTING_STORE",
        "FORGE_MAX_BYTES",
        "FORGE_INVENTORY_PORT",
        "FORGE_LARGE_BLOBS",
        "FORGE_CHUNK_MAPPING",
        "FORGE_PREFILL_SOURCE",
    ] {
        refused(command(&dir).env(flag, "1"), "FORGE_ settings");
    }
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    refused(&mut command(&dir), "private directory");
    assert!(fs::read_dir(&dir).unwrap().next().is_none());
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();

    let payload = dir.join(PAYLOAD);
    fs::write(&payload, b"partial").unwrap();
    refused(&mut command(&dir), "incomplete standard store pair");
    assert_eq!(fs::read(&payload).unwrap(), b"partial");
    assert!(!dir.join(INDEX).exists());
    let stranger = root.store("stranger").unwrap();
    fs::write(stranger.join("placement.v1"), b"do not replace").unwrap();
    refused(&mut command(&stranger), "standard store pair");
    assert_eq!(
        fs::read(stranger.join("placement.v1")).unwrap(),
        b"do not replace"
    );
    assert!(!stranger.join(PAYLOAD).exists());
}

#[test]
fn refuses_legacy_identity_absence_dirty_tail_and_nonempty_store() {
    let root = TestRoot::new().unwrap();
    let legacy = root.store("legacy").unwrap();
    drop(Store::open(&legacy, 1 << 20, 1024, 4096).unwrap());
    refused(&mut command(&legacy), "existing durable member identity");
    assert_eq!(open(&legacy).member_id().unwrap(), None);

    let tail = root.store("tail").unwrap();
    let id = prepared(&tail);
    fs::write(tail.join(PAYLOAD), b"unpublished tail").unwrap();
    refused(&mut command(&tail), "empty payload segment");
    assert_eq!(fs::read(tail.join(PAYLOAD)).unwrap(), b"unpublished tail");
    assert_eq!(
        format!(
            "{:x}",
            Hash::<Sha256>::from(open(&tail).member_id().unwrap().unwrap())
        ),
        id
    );

    let populated = root.store("actions-only").unwrap();
    let id = prepared(&populated);
    let key = Sha256::digest(b"action key").into();
    let mut store = open(&populated);
    store.put_action(key, 10, &[0x20, 7]).unwrap();
    drop(store);
    refused(&mut command(&populated), "empty standard owner store");
    let store = open(&populated);
    assert_eq!(
        store.get_action(key, 10).unwrap().as_deref(),
        Some(&[0x20, 7][..])
    );
    assert_eq!(
        format!(
            "{:x}",
            Hash::<Sha256>::from(store.member_id().unwrap().unwrap())
        ),
        id
    );
}

#[test]
fn rejects_other_store_formats_and_aliased_index_files() {
    let root = TestRoot::new().unwrap();
    let large = root.store("large").unwrap();
    let mapped = root.store("mapped").unwrap();
    drop(Store::open_large(&large, 1 << 20, 1024, 4096, false).unwrap());
    drop(Store::open_mapping(&mapped, 1 << 20, 1024, 4096, false).unwrap());
    for dir in [&large, &mapped] {
        refused(&mut command(dir), "standard store pair");
        assert!(!dir.join(INDEX).exists());
    }

    let alias = root.store("index-alias").unwrap();
    let id = prepared(&alias);
    let link = root.path().join("shared-index");
    fs::hard_link(alias.join(INDEX), &link).unwrap();
    refused(&mut command(&alias), "private regular store files");
    fs::remove_file(link).unwrap();
    assert_eq!(prepared(&alias), id);
}

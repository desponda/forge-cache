//! Prepare an empty dedicated large store and strictly reopen it as an owner.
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
use sha2::{Sha256, digest::Output as Hash};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{MetadataExt, symlink},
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
const LARGE_INDEX: &str = "index.large.v1.redb";
const STANDARD_INDEX: &str = "index.v1.redb";

fn prepare(dir: &Path, large: bool) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().arg("prepare-member");
    if large {
        command.arg("--large");
    }
    command.arg(dir);
    command
}

fn run(command: &mut Command) -> Output {
    process::output(command, START, 4096).expect("bounded prepare-member subprocess")
}

fn refused(command: &mut Command) {
    let output = run(command);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
}

// Check both identity and content so a refusal cannot recreate the same bytes.
fn files(dir: &Path) -> BTreeMap<String, (u64, u64, Vec<u8>)> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let metadata = entry.metadata().unwrap();
            assert!(metadata.is_file());
            let bytes = fs::read(entry.path()).unwrap();
            (
                entry.file_name().into_string().unwrap(),
                (metadata.dev(), metadata.ino(), bytes),
            )
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_large_volume_strictly_reopens_under_its_typed_owner_identity() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("large").unwrap();
    let output = run(&mut prepare(&dir, true));
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    let id = text.strip_suffix('\n').expect("one identity line");
    assert_eq!(id.len(), 64, "{id:?}");
    assert!(
        id.bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    );
    assert!(id.bytes().any(|byte| byte != b'0'));

    let prepared = files(&dir);
    assert_eq!(
        prepared.keys().map(String::as_str).collect::<Vec<_>>(),
        [LARGE_INDEX, PAYLOAD]
    );
    assert!(prepared[PAYLOAD].2.is_empty());
    refused(&mut prepare(&dir, true));
    refused(&mut prepare(&dir, false));
    assert!(Store::open_existing(&dir, 1 << 30, 1024, 4096).is_err());
    assert_eq!(files(&dir), prepared);

    let mut command = root.owner(&dir, 0);
    command
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1");
    let mut owner = root
        .start(command, START)
        .expect("strict large owner starts");
    let mut client = CapabilitiesClient::new(
        Endpoint::from_shared(format!("http://{}", owner.ready.address))
            .unwrap()
            .connect_timeout(START)
            .timeout(START)
            .connect_lazy(),
    );
    let response = client
        .get_capabilities(Request::new(GetCapabilitiesRequest::default()))
        .await
        .unwrap();
    let pins = response.metadata().get_all("x-forge-large-replica-v1");
    assert_eq!(
        pins.iter()
            .map(|pin| pin.to_str().unwrap())
            .collect::<Vec<_>>(),
        [id]
    );
    assert!(
        response
            .metadata()
            .get("x-forge-static-replica-v1")
            .is_none()
    );
    assert_eq!(
        response
            .into_inner()
            .cache_capabilities
            .unwrap()
            .max_cas_blob_size_bytes,
        128 << 20
    );
    drop(client);
    assert!(owner.terminate(START).unwrap().status.success());
    let store = Store::open_large(&dir, 1 << 30, 1024, 4096, true).unwrap();
    let persisted = store.member_id().unwrap().unwrap();
    assert_eq!(format!("{:x}", Hash::<Sha256>::from(persisted)), id);
    assert_eq!(store.object_limit(), 128 << 20);
}

#[test]
fn large_prepare_preserves_missing_partial_and_conflicting_volumes() {
    let root = TestRoot::new().unwrap();
    let absent = root.path().join("absent");
    refused(&mut prepare(&absent, true));
    assert!(!absent.exists());

    let empty = root.store("empty").unwrap();
    let linked = root.path().join("linked");
    symlink(&empty, &linked).unwrap();
    refused(&mut prepare(&linked, true));
    refused(&mut prepare(
        Path::new(&format!("{}/", linked.display())),
        true,
    ));
    refused(prepare(&empty, true).env("FORGE_LARGE_BLOBS", "1"));
    assert!(fs::read_dir(&empty).unwrap().next().is_none());

    let standard = root.store("standard").unwrap();
    let mut store = Store::open(&standard, 1 << 30, 1024, 4096).unwrap();
    let id = store.ensure_member_id().unwrap();
    drop(store);
    let partial = root.store("partial").unwrap();
    fs::write(partial.join(PAYLOAD), b"interrupted segment").unwrap();
    let mixed = root.store("mixed").unwrap();
    fs::write(mixed.join(PAYLOAD), b"unpublished bytes").unwrap();
    fs::copy(standard.join(STANDARD_INDEX), mixed.join(STANDARD_INDEX)).unwrap();
    fs::write(mixed.join(LARGE_INDEX), b"interrupted large index").unwrap();
    for dir in [&standard, &partial, &mixed] {
        let before = files(dir);
        refused(&mut prepare(dir, true));
        assert_eq!(files(dir), before);
    }
    let store = Store::open_existing(&standard, 1 << 30, 1024, 4096).unwrap();
    assert_eq!(store.member_id().unwrap(), Some(id));
}

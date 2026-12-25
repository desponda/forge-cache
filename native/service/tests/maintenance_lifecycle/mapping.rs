//! Exercise the offline mapping profile through the actual CLI and owner.
#[allow(dead_code)]
#[path = "../../examples/forge-verify/operator/rpc.rs"]
mod rpc;

use super::{
    EXIT, READY, TestRoot, cli, digest, locked, open, output, refused, segment, successful,
};
use rpc::{Blob, Client};
use std::{
    collections::BTreeSet,
    fs::{self, OpenOptions},
    io::{Read, Write},
    path::Path,
    process::Output,
};
use tonic::Code;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const PROFILE: &str = "FORGE_CHUNK_MAPPING";
const BLOCK: usize = 4096;
const QUOTA: usize = 2 * BLOCK;
const FORMAT: &str = "store uses a different index format";
const MISSING: &str = "expected an existing native store";

fn maintenance(dir: &Path, mapping: bool, verb: &str, key: Option<&str>) -> Output {
    let mut command = cli();
    command
        .env("FORGE_MAX_BYTES", QUOTA.to_string())
        .env("TOKIO_WORKER_THREADS", "2")
        .args(["maintenance", verb])
        .arg(dir)
        .args(key);
    if mapping {
        command.env(PROFILE, "1");
    }
    output(&mut command)
}

fn assert_report(dir: &Path, verb: &str, key: Option<&str>, report: &str) {
    assert_eq!(
        successful(maintenance(dir, true, verb, key)),
        report.as_bytes()
    );
}

async fn owner(root: &TestRoot, dir: &Path, existing: bool) -> (super::support::Service, Client) {
    let mut command = root.owner(dir, 0);
    command
        .env(PROFILE, "1")
        .env("FORGE_MAX_BYTES", QUOTA.to_string())
        .env("TOKIO_WORKER_THREADS", "2")
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if existing { "1" } else { "0" },
        );
    let service = root
        .start(command, READY)
        .expect("start dedicated mapping owner");
    let client = Client::connect(&service).await.unwrap();
    (service, client)
}

async fn stop(mut service: super::support::Service, client: Client) {
    drop(client);
    let result = tokio::task::spawn_blocking(move || service.terminate(EXIT))
        .await
        .unwrap()
        .expect("reap mapping owner");
    assert!(result.status.success(), "{result:?}");
}

async fn write(client: &Client, blob: &Blob) {
    assert_eq!(client.write(blob).await.unwrap(), blob.digest.size_bytes);
}

async fn full(client: &Client, blob: &Blob) {
    let error = client
        .write(blob)
        .await
        .expect_err("physical quota admitted a new extent");
    assert_eq!(error.code(), Code::ResourceExhausted, "{error:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mapping_cli_trims_charged_tail_and_compacts_after_retry() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("mapped").unwrap();
    let anchor = Blob::new(vec![0x35; BLOCK]);
    let retry = Blob::new(vec![0xad; BLOCK]);
    let extra = Blob::new(vec![0x81]);
    let tail = vec![0x59; BLOCK];

    let (initial, client) = owner(&root, &dir, false).await;
    write(&client, &anchor).await;
    client.verify(&[&anchor], &[&retry]).await.unwrap();
    stop(initial, client).await;
    assert_eq!(segment(&dir), anchor.bytes);
    assert!(dir.join("index.mapping.v1.redb").is_file());

    // Model a durable payload append whose redb transaction never committed.
    // The index remains the acknowledged prefix, but the next strict owner
    // must charge the entire segment, including this unpublished suffix.
    let mut payload = OpenOptions::new()
        .append(true)
        .open(dir.join("payload.v1.seg"))
        .unwrap();
    payload.write_all(&tail).unwrap();
    payload.sync_all().unwrap();
    drop(payload);
    let charged = [anchor.bytes.as_slice(), tail.as_slice()].concat();
    assert_eq!(charged.len(), QUOTA);
    assert_eq!(segment(&dir), charged);

    // A plain maintenance invocation must retain the mapping format fence
    // even when no owner holds the segment lock.
    let error = refused(maintenance(&dir, false, "trim", None));
    assert!(error.contains(FORMAT), "{error}");
    assert_eq!(segment(&dir), charged);

    let (live, client) = owner(&root, &dir, true).await;
    full(&client, &retry).await;
    client.verify(&[&anchor], &[&retry]).await.unwrap();
    let error = refused(maintenance(&dir, true, "trim", None));
    assert!(locked(&error), "{error}");
    assert_eq!(segment(&dir), charged);
    stop(live, client).await;

    assert_report(&dir, "trim", None, "reclaimed_bytes=4096\n");
    assert_eq!(segment(&dir), anchor.bytes);
    assert_report(&dir, "trim", None, "reclaimed_bytes=0\n");
    assert_eq!(segment(&dir), anchor.bytes);

    let (live, client) = owner(&root, &dir, true).await;
    client.verify(&[&anchor], &[&retry]).await.unwrap();
    write(&client, &retry).await;
    full(&client, &extra).await;
    client.verify(&[&anchor, &retry], &[&extra]).await.unwrap();
    stop(live, client).await;
    let committed = [anchor.bytes.as_slice(), retry.bytes.as_slice()].concat();
    assert_eq!(segment(&dir), committed);

    let (reopened, client) = owner(&root, &dir, true).await;
    client.verify(&[&anchor, &retry], &[&extra]).await.unwrap();
    stop(reopened, client).await;

    // Eviction leaves an interior whole block. Compact must move the live
    // tail into that hole, preserving the second object's exact bytes.
    let key = Some(anchor.digest.hash.as_str());
    assert_report(
        &dir,
        "preview",
        key,
        "found=1 parts=1 exclusive_chunks=1 exclusive_bytes=4096 invalidations=0 action_bytes=0 reclaimable_bytes=0\n",
    );
    assert_eq!(segment(&dir), committed);
    assert_report(
        &dir,
        "evict",
        key,
        "evicted=1 invalidations=0 reclaimed_bytes=0\n",
    );
    assert_eq!(segment(&dir), committed);
    assert_report(
        &dir,
        "compact",
        None,
        "moved_bytes=4096 reclaimed_bytes=4096\n",
    );
    assert_eq!(segment(&dir), retry.bytes);
    assert_report(&dir, "compact", None, "moved_bytes=0 reclaimed_bytes=0\n");
    assert_report(&dir, "preview", key, "found=0\n");

    let (reopened, client) = owner(&root, &dir, true).await;
    client.verify(&[&retry], &[&anchor, &extra]).await.unwrap();
    stop(reopened, client).await;
    assert!(!dir.join("index.v1.redb").exists());
    assert!(!dir.join("index.large.v1.redb").exists());
}

fn standard_index(dir: &Path) -> Vec<u8> {
    const LIMIT: u64 = 8 << 20;
    let mut bytes = Vec::new();
    fs::File::open(dir.join("index.v1.redb"))
        .unwrap()
        .take(LIMIT + 1)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(bytes.len() as u64 <= LIMIT);
    bytes
}

#[test]
fn mapped_maintenance_refuses_foreign_or_absent_volume_without_mutating_it() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("ordinary").unwrap();
    let data: &[u8] = b"ordinary owner payload";
    let mut store = open(&dir);
    let key = digest(data);
    store.put(key, data).unwrap();
    drop(store);
    let index = standard_index(&dir);
    let files = || {
        fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<BTreeSet<_>>()
    };
    let original_files = files();
    let key = Blob::new(data.to_vec()).digest.hash;
    let empty = root.store("empty").unwrap();
    let absent = root.path().join("absent");

    for (verb, hash) in [
        ("trim", None),
        ("compact", None),
        ("preview", Some(key.as_str())),
        ("evict", Some(key.as_str())),
    ] {
        let error = refused(maintenance(&dir, true, verb, hash));
        assert!(error.contains(FORMAT), "{verb}: {error}");
        assert_eq!(standard_index(&dir), index);
        assert_eq!(segment(&dir), data);
        assert_eq!(files(), original_files);
        for target in [&empty, &absent] {
            let error = refused(maintenance(target, true, verb, hash));
            assert!(error.contains(MISSING), "{verb}: {error}");
        }
        assert!(fs::read_dir(&empty).unwrap().next().is_none());
        assert!(!absent.exists(), "{verb} created an absent directory");
    }
}

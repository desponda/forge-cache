//! Exercise owner capacity through the Linux process and Migration wire boundary.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use sha2::{Digest as _, Sha256};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::MetadataExt,
    path::Path,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{
    Code, Request, Status,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2::{
        ActionResult, GetCapabilitiesRequest, capabilities_client::CapabilitiesClient,
    },
    forge::migration::v1::{
        CapacityQuota, CapacityRequest, CapacityResponse, Entry, ListRequest,
        migration_client::MigrationClient,
    },
};
use wire_client::{Blob, Client, digest};

const START: Duration = Duration::from_secs(8);
const RPC: Duration = Duration::from_secs(4);
const PIN: &str = "x-forge-static-replica-v1";
const CHUNK: u64 = 256 << 10;
const BYTE_LIMIT: u64 = CHUNK + 4;
const OBJECT_LIMIT: u64 = 3;
const PART_LIMIT: u64 = 4;
type Pin = MetadataValue<Ascii>;

fn owner(root: &TestRoot, path: &Path, prefill: bool, observe: bool, strict: bool) -> Service {
    let mut command = root.owner(path, 0);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MAX_BYTES", BYTE_LIMIT.to_string())
        .env("FORGE_MAX_OBJECTS", OBJECT_LIMIT.to_string())
        .env("FORGE_MAX_PARTS", PART_LIMIT.to_string())
        .env("FORGE_PREFILL_SOURCE", if prefill { "1" } else { "0" });
    if observe {
        command.env("FORGE_INVENTORY_PORT", "0");
    }
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START).expect("owner ready")
}

fn channel(owner: &Service) -> Channel {
    Endpoint::from_shared(format!("http://{}", owner.ready.address))
        .unwrap()
        .connect_timeout(RPC)
        .connect_lazy()
}

fn request<T>(message: T, pins: &[Pin]) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(RPC);
    for pin in pins {
        request.metadata_mut().append(PIN, pin.clone());
    }
    request
}

async fn pin(channel: Channel) -> Pin {
    let mut client = CapabilitiesClient::new(channel);
    let response = timeout(
        RPC,
        client.get_capabilities(request(GetCapabilitiesRequest::default(), &[])),
    )
    .await
    .expect("capabilities deadline")
    .unwrap();
    let pins = response.metadata().get_all(PIN);
    let mut pins = pins.iter();
    let pin = pins.next().expect("owner capabilities pin").clone();
    assert!(pins.next().is_none());
    let value = pin.as_encoded_bytes();
    assert_eq!(value.len(), 64);
    assert!(value.iter().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    pin
}

async fn capacity(
    client: &mut MigrationClient<Channel>,
    pins: &[Pin],
) -> Result<CapacityResponse, Status> {
    let reply = timeout(RPC, client.get_capacity(request(CapacityRequest {}, pins)))
        .await
        .expect("GetCapacity deadline")?;
    let headers = reply.metadata().get_all(PIN);
    let mut returned = headers.iter();
    assert_eq!(pins.len(), 1);
    assert_eq!(returned.next(), pins.first());
    assert!(returned.next().is_none());
    Ok(reply.into_inner())
}

#[derive(Default)]
struct Ledger {
    segment: u64,
    tail: u64,
    action: u64,
    objects: u64,
    parts: u64,
    indexed: Option<u64>,
}

fn quota(limit: u64, used: u64) -> Option<CapacityQuota> {
    Some(CapacityQuota {
        limit,
        used,
        remaining: limit - used,
    })
}

fn exact(report: CapacityResponse, path: &Path, ledger: &Ledger) {
    assert_eq!(
        report.bytes,
        quota(BYTE_LIMIT, ledger.segment + ledger.tail + ledger.action)
    );
    assert_eq!(report.objects, quota(OBJECT_LIMIT, ledger.objects));
    assert_eq!(report.parts, quota(PART_LIMIT, ledger.parts));
    assert_eq!(report.committed_end_bytes, ledger.segment);
    assert_eq!(report.reserved_tail_bytes, ledger.tail);
    assert_eq!(report.action_result_bytes, ledger.action);
    assert_eq!(report.indexed_chunk_bytes, ledger.indexed);
    assert!(report.segment_writable);

    // Apparent length and st_blocks are sampled from the private files with
    // the fixture idle. Free space on the shared filesystem may change.
    let payload = fs::metadata(path.join("payload.v1.seg")).unwrap();
    let index = fs::metadata(path.join("index.v1.redb")).unwrap();
    assert_eq!(report.payload_file_bytes, Some(payload.len()));
    assert_eq!(payload.len(), ledger.segment + ledger.tail);
    assert_eq!(report.payload_allocated_bytes, Some(payload.blocks() * 512));
    assert_eq!(report.index_file_bytes, Some(index.len()));
    assert_eq!(report.index_allocated_bytes, Some(index.blocks() * 512));
    assert!(report.payload_filesystem_available_bytes.is_some());
    assert!(report.index_filesystem_available_bytes.is_some());
}

fn result(exit_code: i32) -> ActionResult {
    ActionResult {
        exit_code,
        ..Default::default()
    }
}

async fn stop(mut service: Service) {
    // Keep driving the client runtime while the last HTTP/2 connection
    // drains. Blocking this task can prevent the owner from finishing.
    let exit = tokio::task::spawn_blocking(move || service.terminate(START))
        .await
        .unwrap()
        .expect("capacity owner shutdown");
    assert!(exit.status.success(), "{exit:?}");
}

#[tokio::test]
async fn pinned_capacity_tracks_pressure_and_strict_reopen() {
    let root = TestRoot::new().unwrap();
    let path = root.store("pinned-capacity").unwrap();
    let service = owner(&root, &path, false, false, false);
    let original_pin = pin(channel(&service)).await;
    let pins = std::slice::from_ref(&original_pin);
    let mut migration = MigrationClient::new(channel(&service));
    assert_eq!(
        capacity(&mut migration, pins).await.unwrap_err().code(),
        Code::Unimplemented
    );
    let disabled = timeout(
        RPC,
        migration.list_cas(request(ListRequest::default(), pins)),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(disabled.code(), Code::Unimplemented);
    drop(migration);
    stop(service).await;

    let service = owner(&root, &path, true, false, true);
    let mut migration = MigrationClient::new(channel(&service));
    assert_eq!(
        capacity(&mut migration, &[]).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    let mut wrong = original_pin.to_str().unwrap().as_bytes().to_vec();
    wrong[0] = if wrong[0] == b'0' { b'1' } else { b'0' };
    let wrong: Pin = std::str::from_utf8(&wrong).unwrap().parse().unwrap();
    for request_pins in [
        vec![wrong],
        vec![original_pin.clone(), original_pin.clone()],
    ] {
        let error = capacity(&mut migration, &request_pins).await.unwrap_err();
        assert_eq!(error.code(), Code::Unavailable);
        assert_eq!(error.message(), "wrong storage member");
    }
    exact(
        capacity(&mut migration, pins).await.unwrap(),
        &path,
        &Ledger::default(),
    );

    // Each constant run has one maximum-size CDC chunk. The double run
    // references that same chunk twice. No action is stored in the segment.
    let one = Blob::new(&vec![7; CHUNK as usize]);
    let two = Blob::new(&vec![7; 2 * CHUNK as usize]);
    let denied = Blob::new(b"x");
    let key = digest(b"pinned-capacity-action");
    let client = Client::new(&service);
    client.put(&[&one, &two]).await;
    let mut ledger = Ledger {
        segment: CHUNK,
        objects: 2,
        parts: 3,
        ..Ledger::default()
    };
    exact(
        capacity(&mut migration, pins).await.unwrap(),
        &path,
        &ledger,
    );

    let short = result(1);
    let replacement = result(128);
    assert_eq!(client.update(&key, &short).await.unwrap(), short);
    ledger.action = 2;
    ledger.objects += 1;
    ledger.parts += 1;
    exact(
        capacity(&mut migration, pins).await.unwrap(),
        &path,
        &ledger,
    );
    assert_eq!(
        client.update(&key, &replacement).await.unwrap(),
        replacement
    );
    ledger.action = 3;
    client
        .write(&[&denied, &two], &[Code::ResourceExhausted, Code::Ok])
        .await
        .unwrap();
    exact(
        capacity(&mut migration, pins).await.unwrap(),
        &path,
        &ledger,
    );
    drop(client);
    drop(migration);
    stop(service).await;

    // An unindexed suffix occupies bytes without adding an object, part or
    // committed chunk. Append it only while the private fixture is stopped.
    let mut segment = OpenOptions::new()
        .append(true)
        .open(path.join("payload.v1.seg"))
        .unwrap();
    segment.write_all(&[0xa5]).unwrap();
    segment.sync_data().unwrap();
    drop(segment);

    let service = owner(&root, &path, true, true, true);
    assert_eq!(pin(channel(&service)).await, original_pin);
    let mut migration = MigrationClient::new(channel(&service));
    ledger.tail = 1;
    ledger.indexed = Some(CHUNK);
    exact(
        capacity(&mut migration, pins).await.unwrap(),
        &path,
        &ledger,
    );
    let client = Client::new(&service);
    assert_eq!(
        client
            .update(&key, &result(16384))
            .await
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );
    assert_eq!(client.action(&key).await.unwrap(), replacement);
    client
        .read(
            &[&one, &denied, &two],
            &[Code::Ok, Code::NotFound, Code::Ok],
        )
        .await;
    let page = timeout(
        RPC,
        migration.list_cas(request(ListRequest::default(), pins)),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner();
    let mut expected = [&one, &two].map(|blob| Entry {
        digest: Sha256::digest(&blob.data).to_vec(),
        size: blob.data.len() as u64,
    });
    expected.sort_by(|a, b| a.digest.cmp(&b.digest));
    assert_eq!(page.entries, expected);
    assert!(!page.more);
    exact(
        capacity(&mut migration, pins).await.unwrap(),
        &path,
        &ledger,
    );
    drop(client);
    drop(migration);
    stop(service).await;
}

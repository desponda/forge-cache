use super::{Blob, CAPTURE, MAX_FILE, Pin, RPC, START, api, process, protocol, service};
use crate::wire::{
    forge::migration::v1::{Entry, ListRequest, migration_client::MigrationClient},
    google::bytestream::{ReadRequest, WriteRequest},
};
use api::{
    action_cache_client::ActionCacheClient, capabilities_client::CapabilitiesClient,
    content_addressable_storage_client::ContentAddressableStorageClient,
};
use prost::Message as _;
use serde_json::{Value, json};
use sha2::{Digest, Sha256, digest::Output};
use std::path::Path;
use tokio::time::timeout;
use tonic::{Code, Request, transport::Channel};

const PIN: &str = "x-forge-static-replica-v1";
const INVENTORY: &str = "x-forge-large-inventory-v1";
const BATCH: i64 = 3 << 20;

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(RPC);
    request
}

pub(super) fn digest(blob: &Blob) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Output::<Sha256>::from(blob.key)),
        size_bytes: blob.size as i64,
    }
}

pub(super) fn action(file: &Blob, companion: &Blob) -> api::ActionResult {
    api::ActionResult {
        stdout_digest: Some(digest(companion)),
        output_files: [("release.bin", file), ("release.map", companion)]
            .into_iter()
            .map(|(path, blob)| api::OutputFile {
                path: path.into(),
                digest: Some(digest(blob)),
                is_executable: path == "release.bin",
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

pub(super) async fn limits(channel: Channel) {
    let reply = CapabilitiesClient::new(channel)
        .max_decoding_message_size(4096)
        .get_capabilities(request(api::GetCapabilitiesRequest::default()))
        .await
        .expect("large quorum capabilities");
    assert!(reply.metadata().get(PIN).is_none());
    assert!(reply.metadata().get("x-forge-large-replica-v1").is_none());
    let caps = reply.into_inner().cache_capabilities.expect("CAS limits");
    assert_eq!(caps.max_cas_blob_size_bytes, MAX_FILE as i64);
    assert_eq!(caps.max_batch_total_size_bytes, BATCH);
}

pub(super) async fn over_limit(channel: Channel, file: &Blob) {
    let entry = digest(file);
    let mut streams = protocol::client(channel.clone());
    // Send a syntactically valid first frame so a failure from the declared
    // envelope is distinguishable from a missing upload stream.
    let error = streams
        .write(request(tokio_stream::iter([WriteRequest {
            resource_name: format!("uploads/too-large/blobs/{}/{}", entry.hash, MAX_FILE + 1),
            data: vec![1],
            ..Default::default()
        }])))
        .await
        .expect_err("router accepted a 128 MiB + 1 envelope");
    assert_eq!(
        (error.code(), error.message()),
        (Code::InvalidArgument, "blob exceeds 128 MiB")
    );

    let error = ContentAddressableStorageClient::new(channel)
        .batch_update_blobs(request(api::BatchUpdateBlobsRequest {
            requests: vec![api::batch_update_blobs_request::Request {
                digest: Some(api::Digest {
                    size_bytes: BATCH + 1,
                    ..entry
                }),
                data: Vec::new(),
                ..Default::default()
            }],
            digest_function: 1,
            ..Default::default()
        }))
        .await
        .expect_err("large profile lifted the unary batch limit");
    assert_eq!(
        (error.code(), error.message()),
        (Code::InvalidArgument, "batch exceeds 3 MiB")
    );
}

pub(super) async fn missing(channel: Channel, blobs: &[Blob; 2], present: bool) {
    let [file, sidecar] = blobs.each_ref().map(digest);
    let wrong_size = api::Digest {
        size_bytes: file.size_bytes - 1,
        ..file.clone()
    };
    let all = vec![file, sidecar, wrong_size.clone()];
    let reply = ContentAddressableStorageClient::new(channel)
        .find_missing_blobs(request(api::FindMissingBlobsRequest {
            digest_function: 1,
            blob_digests: all.clone(),
            ..Default::default()
        }))
        .await
        .expect("receipt-fenced presence")
        .into_inner();
    let expected = if present { vec![wrong_size] } else { all };
    assert_eq!(reply.missing_blob_digests, expected);
}

pub(super) async fn publish(channel: Channel, key: &api::Digest, expected: &api::ActionResult) {
    let result = ActionCacheClient::new(channel)
        .max_decoding_message_size(4096)
        .update_action_result(request(api::UpdateActionResultRequest {
            action_digest: Some(key.clone()),
            action_result: Some(expected.clone()),
            digest_function: 1,
            ..Default::default()
        }))
        .await
        .expect("publish a shared action after all pinned copies are verified")
        .into_inner();
    assert_eq!(&result, expected);
}

pub(super) async fn hit(channel: Channel, key: &api::Digest, expected: &api::ActionResult) {
    let result = ActionCacheClient::new(channel)
        .max_decoding_message_size(4096)
        .get_action_result(request(api::GetActionResultRequest {
            action_digest: Some(key.clone()),
            digest_function: 1,
            inline_stdout: true,
            inline_output_files: vec!["release.bin".into(), "release.map".into()],
            ..Default::default()
        }))
        .await
        .expect("metadata-only action hit")
        .into_inner();
    assert_eq!(&result, expected);
}

pub(super) async fn range(channel: Channel, file: &Blob) {
    const OFFSET: i64 = (16 << 20) - 7;
    // Independent bytes from seed 75 across the old 16 MiB boundary.
    const EXPECTED: &[u8] = &[
        0xe3, 0x97, 0xd4, 0x5b, 0xe4, 0x62, 0x2b, 0x1d, 0x52, 0xa6, 0x5b, 0x5a, 0x37, 0x17, 0xf1,
        0x82, 0x40, 0x94, 0x13, 0x99, 0x6b, 0x7d, 0x4c,
    ];
    let file = digest(file);
    timeout(RPC, async {
        let mut stream = protocol::client(channel)
            .read(request(ReadRequest {
                resource_name: format!("blobs/{}/{}", file.hash, file.size_bytes),
                read_offset: OFFSET,
                read_limit: EXPECTED.len() as i64,
            }))
            .await
            .expect("open range past the standard limit")
            .into_inner();
        let mut remaining = EXPECTED;
        while let Some(frame) = stream.message().await.expect("terminal range status") {
            assert!(!frame.data.is_empty());
            remaining = remaining
                .strip_prefix(frame.data.as_ref())
                .expect("exact range bytes");
        }
        assert!(remaining.is_empty(), "short range");
    })
    .await
    .expect("range deadline");
}

pub(super) async fn owner_inventory(channel: Channel, pin: &Pin, expected: Option<&Blob>) {
    let mut query = request(ListRequest::default());
    query.metadata_mut().insert(
        PIN,
        format!("large-v1.{}", pin.to_str().unwrap())
            .parse()
            .unwrap(),
    );
    query
        .metadata_mut()
        .insert(INVENTORY, Pin::from_static("1"));
    let page = MigrationClient::new(channel)
        .max_decoding_message_size(8192)
        .list_cas(query)
        .await
        .expect("typed pinned owner inventory");
    assert_eq!(page.metadata().get(INVENTORY), Some(&Pin::from_static("1")));
    let page = page.into_inner();
    assert!(!page.more);
    let entries: Vec<_> = expected
        .into_iter()
        .map(|blob| Entry {
            digest: blob.key.to_vec(),
            size: blob.size as u64,
        })
        .collect();
    assert_eq!(page.entries, entries);
}

fn observe(config: &Path, verb: &str, args: &[&str]) -> Value {
    let bytes = process::run_with_limit(service(verb).arg(config).args(args), START, CAPTURE)
        .unwrap_or_else(|error| panic!("{verb} evidence: {error}"));
    serde_json::from_slice(&bytes).expect("bounded catalog report")
}

pub(super) fn ledger(
    config: &Path,
    groups: [[u16; 3]; 2],
    blobs: &[Blob; 2],
    key: &api::Digest,
    result: &api::ActionResult,
) -> [Vec<Value>; 2] {
    let status = observe(config, "quorum-status", &[]);
    assert_eq!(status["state"], "active");
    assert_eq!(status["acks"], 2);
    assert_eq!(status["generation"], 1);
    assert_eq!(status["groups"], json!(groups));
    assert_eq!(status["objects"], 2);
    assert_eq!(status["actions"], 1);
    assert_eq!(status["repairs"], 0);
    assert_eq!(status.get("destination"), Some(&Value::Null));
    let epoch = status["revision"].as_i64().expect("placement revision");
    assert!(epoch > 0);
    let [receipts, actions] = ["receipts", "actions"].map(|kind| {
        let page = observe(config, "quorum-inventory", &[kind, "4", "-"]);
        assert_eq!(page["schema"], "forge-quorum-inventory-v1");
        assert_eq!(page["kind"], kind);
        assert_eq!(page["generation"], 1);
        assert_eq!(page["placement_revision"], epoch);
        assert_eq!(page["remaining"], 0);
        assert_eq!(page.get("next_cursor"), Some(&Value::Null));
        let cut = page["revision"].as_i64().expect("inventory cut");
        let rows = page["entries"].as_array().expect("inventory rows");
        assert!(rows.len() <= 4);
        for row in rows {
            let revision: i64 = row["mod_revision"].as_str().unwrap().parse().unwrap();
            assert!(epoch < revision && revision <= cut, "{row:?}");
        }
        rows.clone()
    });

    let mut ordered = blobs.each_ref();
    ordered.sort_unstable_by_key(|blob| blob.key);
    assert_eq!(receipts.len(), ordered.len());
    for (row, blob) in receipts.iter().zip(ordered) {
        assert_eq!(row["sha256"], digest(blob).hash);
        assert_eq!(row["size"], blob.size.to_string());
    }

    let [row] = actions.as_slice() else {
        panic!("expected the sole committed action: {actions:?}");
    };
    assert_eq!(row["sha256"], key.hash);
    assert_eq!(row["size"], key.size_bytes.to_string());
    assert_eq!(row["result_bytes"], result.encoded_len().to_string());
    assert_eq!(row["dependency_count"], 2);
    assert_eq!(
        row["dependency_bytes"],
        blobs
            .iter()
            .map(|blob| blob.size)
            .sum::<usize>()
            .to_string()
    );
    let mut closure = Sha256::new().chain_update(b"forge-quorum-inventory-closure-v1\0");
    for blob in ordered {
        closure.update(blob.key);
        closure.update((blob.size as u64).to_be_bytes());
    }
    assert_eq!(row["closure_sha256"], format!("{:x}", closure.finalize()));
    [receipts, actions]
}

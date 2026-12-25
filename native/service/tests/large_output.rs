//! Exercises a large action dependency through a dedicated owner and its inventory.
//! Uploads generate one 32 KiB frame at a time. The control batch holds only
//! 33 single-byte fixtures in total, and each inventory response is capped at 64 KiB.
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

use http_body_util::{BodyExt, Empty, Limited};
use hyper::{Request as HttpRequest, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use prost::Message;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{fs::OpenOptions, os::unix::fs::FileExt, path::Path, time::Duration};
use support::{Service, TestRoot};
use tokio::{net::TcpStream, time::timeout};
use tonic::{Code, Request, transport::Endpoint};
use wire::{
    build::bazel::remote::execution::v2 as api,
    google::bytestream::{
        QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
    },
};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(20);
const FRAME: usize = 32 << 10;
const PREFIX: usize = 16 << 20;
const REPEATED: u8 = 37;
const TAIL: &[u8] = b"distinct tail fragment for large blob";
const SIZE: i64 = (PREFIX + TAIL.len()) as i64;

fn owner(root: &TestRoot, dir: &Path, existing: bool) -> Service {
    let mut command = root.owner(dir, 0);
    command
        .env("FORGE_LARGE_BLOBS", "1")
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if existing { "1" } else { "0" },
        )
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env("FORGE_MAX_PARTS", "8192");
    root.start(command, START)
        .unwrap_or_else(|error| panic!("start dedicated inventory owner: {error}"))
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).expect("stop inventory owner");
    assert!(exit.status.success(), "{exit:?}");
}

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(RPC);
    request
}

fn digest(body: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(body)),
        size_bytes: body.len() as i64,
    }
}

fn large_digest() -> api::Digest {
    let mut hash = Sha256::new();
    for _ in 0..PREFIX / FRAME {
        hash.update([REPEATED; FRAME]);
    }
    api::Digest {
        hash: format!("{:x}", hash.chain_update(TAIL).finalize()),
        size_bytes: SIZE,
    }
}

fn upload_frames(name: String) -> impl tokio_stream::Stream<Item = WriteRequest> {
    tokio_stream::iter((0..=PREFIX).step_by(FRAME).map(move |offset| {
        let finish = offset == PREFIX;
        WriteRequest {
            resource_name: if offset == 0 {
                name.clone()
            } else {
                String::new()
            },
            write_offset: offset as i64,
            finish_write: finish,
            data: if finish {
                TAIL.to_vec()
            } else {
                vec![REPEATED; FRAME]
            },
        }
    }))
}

async fn inventory(service: &Service, cursor: Option<&str>) -> Value {
    let address = service.ready.inventory.expect("inventory address");
    let path = cursor.map_or_else(
        || "/api/inventory".to_owned(),
        |cursor| {
            assert!(cursor.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-'));
            format!("/api/inventory?cursor={cursor}")
        },
    );
    timeout(RPC, async {
        let socket = TcpStream::connect(address).await.unwrap();
        let (mut sender, connection) = http1::handshake(TokioIo::new(socket)).await.unwrap();
        let fetch = async {
            let response = sender
                .send_request(
                    HttpRequest::get(path)
                        .header("host", address.to_string())
                        .header("connection", "close")
                        .body(Empty::<Bytes>::new())
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = response.status();
            let bytes = Limited::new(response.into_body(), 64 << 10)
                .collect()
                .await
                .unwrap()
                .to_bytes();
            assert_eq!(status, 200, "{}", String::from_utf8_lossy(&bytes));
            serde_json::from_slice(&bytes).unwrap()
        };
        let (closed, reply) = tokio::join!(connection, fetch);
        closed.unwrap();
        reply
    })
    .await
    .expect("inventory request deadline")
}

async fn check_inventory(
    service: &Service,
    first: Value,
    objects: &[api::Digest],
    action: &api::Digest,
    result: &api::ActionResult,
) {
    assert_eq!(first["items"].as_array().unwrap().len(), 32);
    let next = inventory(service, Some(first["nextCursor"].as_str().unwrap())).await;
    assert_eq!(next["snapshot"], first["snapshot"]);
    assert_eq!(next["totals"], first["totals"]);
    assert!(next["nextCursor"].is_null());
    assert_eq!(first["totals"]["objects"], objects.len());
    assert_eq!(first["totals"]["actions"], 1);
    assert_eq!(first["totals"]["actionBytes"], result.encoded_len());

    let pages = [first, next];
    let mut items = pages
        .iter()
        .flat_map(|page| page["items"].as_array().unwrap());
    let mut sorted: Vec<_> = objects.iter().collect();
    sorted.sort_unstable_by(|a, b| a.hash.cmp(&b.hash));
    for digest in sorted {
        let item = items.next().expect("CAS row in pinned inventory");
        assert_eq!(item["kind"], "cas");
        assert_eq!(item["hash"], digest.hash);
        assert_eq!(item["sizeBytes"], digest.size_bytes);
    }
    let item = items.next().expect("action row in pinned inventory");
    assert_eq!(item["kind"], "action");
    assert_eq!(item["hash"], action.hash);
    assert_eq!(item["actionSizeBytes"], action.size_bytes.to_string());
    assert_eq!(item["sizeBytes"], result.encoded_len());
    assert!(items.next().is_none());
}

type Cas = api::content_addressable_storage_client::ContentAddressableStorageClient<
    tonic::transport::Channel,
>;
type Actions = api::action_cache_client::ActionCacheClient<tonic::transport::Channel>;
type Streams = ByteStreamClient<tonic::transport::Channel>;

async fn clients(service: &Service) -> (Cas, Actions, Streams) {
    let channel = Endpoint::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_timeout(START)
        .connect()
        .await
        .expect("connect to the fixture owner");
    (
        Cas::new(channel.clone()),
        Actions::new(channel.clone()),
        Streams::new(channel),
    )
}

async fn controls(cas: &mut Cas, values: impl Iterator<Item = u8>) -> Vec<api::Digest> {
    let requests: Vec<_> = values
        .map(|byte| api::batch_update_blobs_request::Request {
            digest: Some(digest(&[byte])),
            data: vec![byte],
            ..Default::default()
        })
        .collect();
    let expected: Vec<_> = requests
        .iter()
        .map(|request| request.digest.clone().unwrap())
        .collect();
    let response = cas
        .batch_update_blobs(request(api::BatchUpdateBlobsRequest {
            requests,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.responses.len(), expected.len());
    for (row, digest) in response.responses.into_iter().zip(&expected) {
        assert_eq!(row.digest.as_ref(), Some(digest));
        // The owner omits the default OK status on a successful update.
        assert_eq!(row.status, None);
    }
    expected
}

async fn check_presence(cas: &mut Cas, large: &api::Digest, present: bool) {
    let mut wrong_size = large.clone();
    wrong_size.size_bytes -= 1;
    let reply = cas
        .find_missing_blobs(request(api::FindMissingBlobsRequest {
            blob_digests: vec![large.clone(), wrong_size.clone(), digest(&[])],
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    let expected = if present {
        vec![wrong_size]
    } else {
        vec![large.clone(), wrong_size]
    };
    assert_eq!(reply.missing_blob_digests, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_output_survives_strict_reopen_and_fails_closed_after_payload_damage() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let large = large_digest();
    let blob = format!("blobs/{}/{}", large.hash, large.size_bytes);
    let upload = format!("uploads/large-output/{blob}");
    let action = digest(b"large-output action");
    let result = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "large.o".into(),
            digest: Some(large.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let query = || {
        request(QueryWriteStatusRequest {
            resource_name: upload.clone(),
        })
    };
    let update = || {
        request(api::UpdateActionResultRequest {
            action_digest: Some(action.clone()),
            action_result: Some(result.clone()),
            ..Default::default()
        })
    };
    let get = || {
        request(api::GetActionResultRequest {
            action_digest: Some(action.clone()),
            inline_output_files: vec!["large.o".into()],
            ..Default::default()
        })
    };
    let read = |offset, limit| {
        request(ReadRequest {
            resource_name: blob.clone(),
            read_offset: offset,
            read_limit: limit,
        })
    };

    let first = owner(&root, &dir, false);
    let (mut cas, mut actions, mut streams) = clients(&first).await;
    check_presence(&mut cas, &large, false).await;
    assert_eq!(
        streams
            .query_write_status(query())
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert_eq!(
        actions
            .update_action_result(update())
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    let reply = streams
        .write(request(upload_frames(upload.clone())))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.committed_size, SIZE);
    check_presence(&mut cas, &large, true).await;
    let reply = streams
        .query_write_status(query())
        .await
        .unwrap()
        .into_inner();
    assert_eq!((reply.committed_size, reply.complete), (SIZE, true));
    assert_eq!(
        actions
            .update_action_result(update())
            .await
            .unwrap()
            .into_inner(),
        result
    );
    assert_eq!(
        actions.get_action_result(get()).await.unwrap().into_inner(),
        result
    );

    let mut expected = controls(&mut cas, 0..32).await;
    expected.push(large.clone());
    let pinned = inventory(&first, None).await;
    let late = controls(&mut cas, 32..33).await;
    check_inventory(&first, pinned, &expected, &action, &result).await;
    expected.extend(late);
    drop((cas, actions, streams));
    stop(first);

    let reopened = owner(&root, &dir, true);
    let (mut cas, mut actions, mut streams) = clients(&reopened).await;
    check_presence(&mut cas, &large, true).await;
    let reply = streams
        .query_write_status(query())
        .await
        .unwrap()
        .into_inner();
    assert_eq!((reply.committed_size, reply.complete), (SIZE, true));
    assert_eq!(
        actions.get_action_result(get()).await.unwrap().into_inner(),
        result
    );
    assert_eq!(
        actions
            .update_action_result(update())
            .await
            .unwrap()
            .into_inner(),
        result
    );
    let mut tail = streams
        .read(read(PREFIX as i64, TAIL.len() as i64))
        .await
        .unwrap()
        .into_inner();
    timeout(RPC, async {
        let mut remaining = TAIL;
        while let Some(frame) = tail.message().await.unwrap() {
            assert!(!frame.data.is_empty());
            remaining = remaining
                .strip_prefix(frame.data.as_ref())
                .expect("exact uncorrupted tail bytes");
        }
        assert!(remaining.is_empty());
    })
    .await
    .expect("tail read deadline");
    check_inventory(
        &reopened,
        inventory(&reopened, None).await,
        &expected,
        &action,
        &result,
    )
    .await;
    drop((cas, actions, streams, tail));
    stop(reopened);

    // The large blob was the first write. Corrupt its first physical chunk
    // while stopped, far from the distinct bytes requested by the cold range.
    let payload = OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("payload.v1.seg"))
        .unwrap();
    let mut byte = [0];
    payload.read_exact_at(&mut byte, 0).unwrap();
    assert_eq!(byte, [REPEATED]);
    payload.write_all_at(&[REPEATED ^ 1], 0).unwrap();
    payload.sync_data().unwrap();
    drop(payload);

    let damaged = owner(&root, &dir, true);
    let (mut cas, mut actions, mut streams) = clients(&damaged).await;
    assert_eq!(
        streams
            .read(read(PREFIX as i64, TAIL.len() as i64))
            .await
            .unwrap_err()
            .code(),
        Code::DataLoss
    );
    assert_eq!(
        streams.read(read(0, 0)).await.unwrap_err().code(),
        Code::DataLoss
    );
    assert_eq!(
        actions.get_action_result(get()).await.unwrap_err().code(),
        Code::DataLoss
    );
    assert_eq!(
        actions
            .update_action_result(update())
            .await
            .unwrap_err()
            .code(),
        Code::DataLoss
    );
    check_presence(&mut cas, &large, true).await;
    drop((cas, actions, streams));
    stop(damaged);
}

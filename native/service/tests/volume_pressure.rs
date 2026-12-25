//! Run on Linux with cargo test --locked --offline --test volume_pressure.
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

use forge_service::store::Store;
use prost::Message;
use sha2::{Digest as _, Sha256};
use std::{fs, path::Path, time::Duration};
use support::{Service, TestRoot};
use tokio::{task::block_in_place, time::timeout};
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2::{
        ActionResult, BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest,
        GetActionResultRequest, UpdateActionResultRequest, action_cache_client::ActionCacheClient,
        batch_update_blobs_request::Request as Put,
        batch_update_blobs_response::Response as PutResult,
        content_addressable_storage_client::ContentAddressableStorageClient,
    },
    google::bytestream::{
        QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
    },
};

const BLOCK: usize = 4096;
const START: Duration = Duration::from_secs(10);
const STOP: Duration = Duration::from_secs(4);
const RPC: Duration = Duration::from_secs(6);
const ACTION: &[u8] = b"volume-pressure existing action";
const NEW_ACTION: &[u8] = b"volume-pressure new action";

struct Blob {
    digest: Digest,
    bytes: [u8; BLOCK],
}

impl Blob {
    fn new(fill: u8) -> Self {
        let bytes = [fill; BLOCK];
        Self {
            digest: digest(&bytes),
            bytes,
        }
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes)
    }

    fn upload_name(&self) -> String {
        format!("uploads/volume-pressure/{}", self.resource())
    }
}

fn digest(bytes: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn code(status: Option<i32>) -> Code {
    status.map_or(Code::Ok, Code::from_i32)
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}

struct Client(Channel);

impl Client {
    async fn connect(owner: &Service) -> Self {
        Self(
            Endpoint::from_shared(format!("http://{}", owner.ready.address))
                .unwrap()
                .connect_timeout(STOP)
                .timeout(RPC)
                .connect()
                .await
                .expect("connect to fixture owner"),
        )
    }

    async fn batch(&self, blobs: &[&Blob]) -> Result<Vec<PutResult>, Status> {
        let mut cas = ContentAddressableStorageClient::new(self.0.clone());
        let outcome = cas
            .batch_update_blobs(request(BatchUpdateBlobsRequest {
                digest_function: 1,
                requests: blobs
                    .iter()
                    .map(|blob| Put {
                        digest: Some(blob.digest.clone()),
                        data: blob.bytes.to_vec(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }))
            .await?;
        Ok(outcome.into_inner().responses)
    }

    async fn put(&self, blobs: &[&Blob]) {
        let replies = self.batch(blobs).await.unwrap();
        assert_eq!(replies.len(), blobs.len());
        for (reply, blob) in replies.iter().zip(blobs) {
            assert_eq!(reply.digest.as_ref(), Some(&blob.digest));
            assert_eq!(
                code(reply.status.as_ref().map(|status| status.code)),
                Code::Ok,
                "{reply:?}"
            );
        }
    }

    async fn read(&self, present: &[&Blob], missing: &[&Blob]) {
        let mut cas = ContentAddressableStorageClient::new(self.0.clone())
            .max_decoding_message_size(32 << 10);
        let expected: Vec<_> = present
            .iter()
            .map(|&blob| (blob, Code::Ok, blob.bytes.as_slice()))
            .chain(missing.iter().map(|&blob| (blob, Code::NotFound, &[][..])))
            .collect();
        let replies = cas
            .batch_read_blobs(request(BatchReadBlobsRequest {
                digest_function: 1,
                digests: expected
                    .iter()
                    .map(|(blob, _, _)| blob.digest.clone())
                    .collect(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner()
            .responses;
        assert_eq!(replies.len(), expected.len());
        for (reply, (blob, status, bytes)) in replies.iter().zip(expected) {
            assert_eq!(reply.digest.as_ref(), Some(&blob.digest));
            assert_eq!(reply.compressor, 0);
            assert_eq!(
                code(reply.status.as_ref().map(|status| status.code)),
                status,
                "{reply:?}"
            );
            assert!(
                reply.data.as_ref() == bytes,
                "wrong readback bytes for {:?}",
                blob.digest
            );
        }
    }

    async fn stream_write(&self, blob: &Blob) -> Result<i64, Status> {
        let mut stream = ByteStreamClient::new(self.0.clone());
        let response = stream
            .write(request(tokio_stream::once(WriteRequest {
                resource_name: blob.upload_name(),
                data: blob.bytes.to_vec(),
                finish_write: true,
                ..Default::default()
            })))
            .await?;
        Ok(response.into_inner().committed_size)
    }

    async fn stream_read(&self, blob: &Blob) {
        let mut stream = ByteStreamClient::new(self.0.clone()).max_decoding_message_size(8192);
        timeout(RPC, async {
            let mut reply = stream
                .read(request(ReadRequest {
                    resource_name: blob.resource(),
                    ..Default::default()
                }))
                .await
                .unwrap()
                .into_inner();
            let mut offset = 0;
            while let Some(frame) = reply.message().await.unwrap() {
                let end = offset + frame.data.len();
                assert!(end > offset && end <= blob.bytes.len());
                assert_eq!(frame.data.as_ref(), &blob.bytes[offset..end]);
                offset = end;
            }
            assert_eq!(offset, blob.bytes.len());
        })
        .await
        .expect("ByteStream read deadline");
    }

    async fn missing_upload(&self, blob: &Blob) {
        let mut stream = ByteStreamClient::new(self.0.clone());
        let error = stream
            .query_write_status(request(QueryWriteStatusRequest {
                resource_name: blob.upload_name(),
            }))
            .await
            .expect_err("refused stream had an acknowledgement");
        assert_eq!(error.code(), Code::NotFound);
    }

    async fn action(&self, key: &[u8]) -> Result<ActionResult, Status> {
        let mut cache = ActionCacheClient::new(self.0.clone());
        let response = cache
            .get_action_result(request(GetActionResultRequest {
                action_digest: Some(digest(key)),
                digest_function: 1,
                ..Default::default()
            }))
            .await?;
        Ok(response.into_inner())
    }

    async fn update(&self, key: &[u8], result: &ActionResult) -> Result<ActionResult, Status> {
        let mut cache = ActionCacheClient::new(self.0.clone());
        let response = cache
            .update_action_result(request(UpdateActionResultRequest {
                action_digest: Some(digest(key)),
                action_result: Some(result.clone()),
                digest_function: 1,
                ..Default::default()
            }))
            .await?;
        Ok(response.into_inner())
    }
}

fn start(root: &TestRoot, dir: &Path, port: u16, policy: &str, cap: u64, reserve: u64) -> Service {
    let mut cmd = root.owner(dir, port);
    cmd.env("FORGE_RETENTION", policy)
        .env("FORGE_MIN_FREE_BYTES", reserve.to_string())
        .env("FORGE_MAX_BYTES", cap.to_string());
    block_in_place(|| root.start(cmd, START)).expect("start owner")
}

fn stop(service: &mut Service, client: Client) {
    drop(client);
    let exit = block_in_place(|| service.terminate(STOP)).expect("SIGTERM and reap owner");
    assert!(exit.status.success(), "{exit:?}");
}

fn refused<T: std::fmt::Debug>(result: Result<T, Status>) {
    let error = result.expect_err("reserve admitted a write");
    assert_eq!(error.code(), Code::ResourceExhausted, "{error}");
}

fn stopped(dir: &Path, cap: u64, objects: u64, actions: u64) -> Option<[u8; 32]> {
    let store = Store::open(dir, cap, 1024, 4096).expect("open stopped owner");
    let audit = store.audit(None).unwrap();
    let summary = store.inventory_summary().unwrap();
    assert_eq!(
        (summary.objects, summary.chunks, summary.actions),
        (objects, objects, actions)
    );
    assert_eq!(
        (audit.parts, audit.end, summary.tail_bytes),
        (objects, objects * BLOCK as u64, 0)
    );
    store.member_id().unwrap()
}

async fn exercise(policy: &str) {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let [keeper, victim, batch, streamed] = [1, 2, 3, 4].map(Blob::new);
    let before = ActionResult {
        exit_code: 1,
        stdout_digest: Some(keeper.digest.clone()),
        ..Default::default()
    };
    let updated = ActionResult {
        exit_code: 2,
        ..before.clone()
    };
    assert_eq!(before.encoded_len(), updated.encoded_len());
    let retaining = policy == "fifo";
    let cap = ((if retaining { 2 } else { 4 }) * BLOCK + 2 * before.encoded_len()) as u64;
    let mut owner = start(&root, &dir, 0, policy, cap, 0);
    let port = owner.ready.address.port();
    let client = Client::connect(&owner).await;
    client.put(&[&keeper, &victim]).await;
    assert_eq!(client.update(ACTION, &before).await.unwrap(), before);
    stop(&mut owner, client);
    let member = stopped(&dir, cap, 2, 1);
    assert_eq!(member.is_none(), retaining);
    let segment = dir.join("payload.v1.seg");
    let original = [&keeper.bytes[..], &victim.bytes[..]].concat();
    assert!(fs::read(&segment).unwrap() == original);

    // Raising the floor leaves the existing filesystem and quota unchanged.
    // FIFO would have an unpinned victim if this were a logical quota refusal.
    owner = start(&root, &dir, port, policy, cap, u64::MAX);
    let client = Client::connect(&owner).await;
    client.read(&[&keeper, &victim], &[&batch, &streamed]).await;
    assert_eq!(client.action(ACTION).await.unwrap(), before);
    refused(client.batch(&[&batch]).await);
    refused(client.stream_write(&streamed).await);
    refused(client.update(ACTION, &updated).await);
    refused(client.update(NEW_ACTION, &updated).await);
    assert_eq!(client.update(ACTION, &before).await.unwrap(), before);
    client.missing_upload(&streamed).await;
    client.read(&[&keeper, &victim], &[&batch, &streamed]).await;
    assert_eq!(client.action(ACTION).await.unwrap(), before);
    assert_eq!(
        client.action(NEW_ACTION).await.unwrap_err().code(),
        Code::NotFound
    );
    assert!(fs::read(&segment).unwrap() == original);
    stop(&mut owner, client);
    assert_eq!(stopped(&dir, cap, 2, 1), member);
    assert!(fs::read(&segment).unwrap() == original);

    owner = start(&root, &dir, port, policy, cap, 0);
    let client = Client::connect(&owner).await;
    client.read(&[&keeper, &victim], &[&batch, &streamed]).await;
    assert_eq!(client.action(ACTION).await.unwrap(), before);
    assert_eq!(
        client.action(NEW_ACTION).await.unwrap_err().code(),
        Code::NotFound
    );

    client.put(&[&batch]).await;
    if retaining {
        client.read(&[&keeper, &batch], &[&victim, &streamed]).await;
    }
    assert_eq!(client.stream_write(&streamed).await.unwrap(), BLOCK as i64);
    client.stream_read(&streamed).await;
    assert_eq!(client.update(ACTION, &updated).await.unwrap(), updated);
    assert_eq!(client.update(NEW_ACTION, &updated).await.unwrap(), updated);
    assert_eq!(client.action(ACTION).await.unwrap(), updated);
    assert_eq!(client.action(NEW_ACTION).await.unwrap(), updated);
    if retaining {
        client.read(&[&keeper, &streamed], &[&victim, &batch]).await;
    } else {
        client
            .read(&[&keeper, &victim, &batch, &streamed], &[])
            .await;
    }
    stop(&mut owner, client);
    assert_eq!(stopped(&dir, cap, if retaining { 2 } else { 4 }, 2), member);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reserve_refusals_preserve_standard_owner_state_across_restart() {
    exercise("off").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reserve_refusals_never_select_a_retention_victim() {
    exercise("fifo").await;
}

#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
//! Two-group batch CAS acknowledgement and durable debt through a local edge.
//! Run `cargo test --offline --locked --manifest-path native/service/Cargo.toml --test edge_debt_batch`.

#[allow(dead_code)] // This fixture uses the shared process lifecycle.
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Generated protobuf bindings.
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use forge_service::store::Store;
use sha2::{Digest as _, Sha256};
use std::{
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::{sleep, timeout};
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest,
    batch_update_blobs_request::Request as PutItem,
    batch_update_blobs_response::Response as PutResult,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

const START: Duration = Duration::from_secs(12);
const RPC: Duration = Duration::from_secs(10);
const STOP: Duration = Duration::from_secs(3);
const RECONNECT: Duration = Duration::from_secs(12);
const REPAIR: Duration = Duration::from_secs(20);

#[tokio::test]
async fn mixed_edge_batch_requires_durable_debt_and_repairs_only_acknowledged_keys() {
    timeout(Duration::from_secs(95), exercise())
        .await
        .expect("edge batch fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let action_dir = root.store("authority").unwrap();
    let wrong_dir = root.store("wrong-owner").unwrap();
    let paths: [PathBuf; 6] =
        std::array::from_fn(|member| root.store(&format!("owner-{member}")).unwrap());
    let mut owners = paths.each_ref().map(|dir| start(&root, root.owner(dir, 0)));
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let groups = [
        [ports[0], ports[1], ports[2]],
        [ports[3], ports[4], ports[5]],
    ];
    let mut authority = start(&root, repair_mode(root.router(&action_dir, 0, &groups)));
    let authority_port = authority.ready.address.port();
    let mut edge_process = start(&root, repair_mode(edge(&action_dir, authority_port)));
    let edge = Cas::connect(&edge_process).await;

    // Fixed vectors for the initial 1:1 layout. Each positively acknowledged
    // digest is checked directly on the assigned owners below.
    let beta = Blob::new(b"beta", 20212);
    let south = Blob::new(b"south", 43565);
    let left = Blob::new(b"left", 3894);
    let right = Blob::new(b"right", 1063);
    let healthy = Blob::new(b"partial", 13464);
    let wrong_member = Blob::new(b"three", 23435);

    crash(&mut owners[5]);
    let mut impostor = start(&root, root.owner(&wrong_dir, ports[5]));
    let wrong_store = Cas::connect(&impostor).await;
    // Demand the pin refusal from the replacement. A transient reconnect
    // alone does not establish that the wrong store rejected the write.
    timeout(RECONNECT, async {
        loop {
            let error = edge
                .write(vec![wrong_member.put()])
                .await
                .expect_err("an identity mismatch was acknowledged as degraded");
            assert_eq!(error.code(), Code::Unavailable, "{error}");
            if error.message() == "wrong storage member" {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("did not reach the replacement owner");
    wrong_store.missing(&wrong_member).await;
    crash(&mut impostor);
    crash(&mut owners[2]);

    let batch = vec![
        south.put(),
        beta.put(),
        beta.put_bytes(b"bEta"),
        south.put(),
        left.put_bytes(b"LEFT"),
        beta.put(),
    ];
    let response = edge
        .write(batch)
        .await
        .expect("mixed batch acknowledgement");
    // Kill the live authority before checking the durable index. Both
    // original missing owners are still down, so debt cannot drain.
    crash(&mut authority);
    assert_updates(
        &response,
        &[
            (&south, Code::Ok),
            (&beta, Code::Ok),
            (&beta, Code::InvalidArgument),
            (&south, Code::Ok),
            (&left, Code::InvalidArgument),
            (&beta, Code::Ok),
        ],
    );
    assert_debt(&action_dir, &[&beta, &south]);

    edge.exact(&[&south, &beta, &south]).await;
    for member in [0, 1] {
        let owner = Cas::connect(&owners[member]).await;
        owner.exact(&[&beta]).await;
        owner.missing(&left).await;
        owner.missing(&south).await;
    }
    for member in [3, 4] {
        let owner = Cas::connect(&owners[member]).await;
        owner.exact(&[&south]).await;
        owner.missing(&beta).await;
    }

    let error = edge
        .write(vec![right.put(), left.put(), right.put()])
        .await
        .expect_err("a degraded batch was acknowledged with no authority");
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    assert_debt(&action_dir, &[&beta, &south]);

    owners[2] = start(&root, root.owner(&paths[2], ports[2]));
    let returned_zero = Cas::connect(&owners[2]).await;
    returned_zero.missing(&beta).await;
    returned_zero.missing(&left).await;
    let response = reconnected(async || edge.write(vec![healthy.put(), healthy.put()]).await).await;
    assert_updates(&response, &[(&healthy, Code::Ok), (&healthy, Code::Ok)]);
    for service in &owners[..3] {
        Cas::connect(service).await.exact(&[&healthy]).await;
    }
    assert_debt(&action_dir, &[&beta, &south]);

    owners[5] = start(&root, root.owner(&paths[5], ports[5]));
    let returned_one = Cas::connect(&owners[5]).await;
    returned_one.missing(&south).await;
    returned_one.missing(&right).await;
    returned_one.missing(&wrong_member).await;
    authority = start(
        &root,
        repair_mode(root.router(&action_dir, authority_port, &groups)),
    );
    assert_eq!(authority.ready.address.port(), authority_port);
    returned_zero.repaired(&beta).await;
    returned_one.repaired(&south).await;
    returned_zero.missing(&left).await;
    returned_one.missing(&right).await;
    returned_one.missing(&wrong_member).await;
    edge.exact(&[&south, &healthy, &beta, &south]).await;

    crash(&mut edge_process);
    crash(&mut authority);
    for owner in &mut owners {
        crash(owner);
    }
}

fn start(root: &TestRoot, command: Command) -> Service {
    root.start(command, START)
        .expect("fixture service readiness")
}

fn edge(dir: &Path, authority_port: u16) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .arg("cluster-edge")
        .arg(dir)
        .arg("0")
        .arg(authority_port.to_string());
    command
}

fn repair_mode(mut command: Command) -> Command {
    command
        .env("FORGE_EDGE_REPAIR", "1")
        .env("FORGE_MIRROR_ACKS", "2");
    command
}

fn crash(service: &mut Service) {
    let exit = service.crash(STOP).expect("reap fixture service");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
}

async fn reconnected<T>(call: impl AsyncFn() -> Result<T, Status>) -> T {
    timeout(RECONNECT, async {
        loop {
            match call().await {
                Ok(value) => return value,
                Err(error) if error.code() == Code::Unavailable => {
                    sleep(Duration::from_millis(50)).await;
                }
                Err(error) => panic!("unexpected error after owner reconnect: {error}"),
            }
        }
    })
    .await
    .expect("edge did not resume batch writes")
}

struct Blob {
    data: &'static [u8],
    key: [u8; 32],
    digest: Digest,
}

impl Blob {
    fn new(data: &'static [u8], bucket: u16) -> Self {
        let hash = Sha256::digest(data);
        let key: [u8; 32] = hash.into();
        assert_eq!(u16::from_le_bytes([key[0], key[1]]), bucket);
        let digest = Digest {
            hash: format!("{hash:x}"),
            size_bytes: data.len() as i64,
        };
        Self { data, key, digest }
    }

    fn put(&self) -> PutItem {
        self.put_bytes(self.data)
    }

    fn put_bytes(&self, bytes: &[u8]) -> PutItem {
        PutItem {
            digest: Some(self.digest.clone()),
            data: bytes.to_vec(),
            ..Default::default()
        }
    }
}

fn assert_updates(actual: &[PutResult], expected: &[(&Blob, Code)]) {
    assert_eq!(actual.len(), expected.len());
    for (item, (blob, status)) in actual.iter().zip(expected) {
        assert_eq!(item.digest.as_ref(), Some(&blob.digest));
        assert_eq!(
            code(item.status.as_ref().map(|status| status.code)),
            *status,
            "{item:?}"
        );
    }
}

fn assert_debt(action_dir: &Path, expected: &[&Blob]) {
    let store =
        Store::open(action_dir, 16 << 20, 1024, 4096).expect("open stopped authority store");
    let mut keys: Vec<_> = expected
        .iter()
        .map(|blob| (blob.key, blob.data.len() as u64))
        .collect();
    keys.sort_unstable();
    assert_eq!(
        store.pending_repairs(None).unwrap(),
        keys,
        "durable repair ledger"
    );
}

fn code(raw: Option<i32>) -> Code {
    raw.map_or(Code::Ok, Code::from_i32)
}

fn request<T>(data: T) -> Request<T> {
    let mut request = Request::new(data);
    request.set_timeout(RPC);
    request
}

struct Cas(Channel);

impl Cas {
    async fn connect(service: &Service) -> Self {
        let channel = Endpoint::from_shared(format!("http://{}", service.ready.address))
            .unwrap()
            .connect_timeout(Duration::from_secs(3))
            .timeout(RPC)
            .connect()
            .await
            .expect("connect to fixture service");
        Self(channel)
    }

    async fn write(&self, batch: Vec<PutItem>) -> Result<Vec<PutResult>, Status> {
        let mut client =
            ContentAddressableStorageClient::new(self.0.clone()).max_decoding_message_size(8192);
        let response = client
            .batch_update_blobs(request(BatchUpdateBlobsRequest {
                requests: batch,
                digest_function: 1,
                ..Default::default()
            }))
            .await?;
        Ok(response.into_inner().responses)
    }

    async fn read(&self, blobs: &[&Blob]) -> Vec<(Code, Vec<u8>)> {
        let mut client =
            ContentAddressableStorageClient::new(self.0.clone()).max_decoding_message_size(8192);
        let replies = client
            .batch_read_blobs(request(BatchReadBlobsRequest {
                digests: blobs.iter().map(|blob| blob.digest.clone()).collect(),
                digest_function: 1,
                ..Default::default()
            }))
            .await
            .expect("fixture batch read transport")
            .into_inner()
            .responses;
        assert_eq!(replies.len(), blobs.len());
        replies
            .into_iter()
            .zip(blobs)
            .map(|(reply, blob)| {
                assert_eq!(reply.digest.as_ref(), Some(&blob.digest));
                assert_eq!(reply.compressor, 0);
                let status = code(reply.status.as_ref().map(|status| status.code));
                if status != Code::Ok {
                    assert!(reply.data.is_empty(), "failed read returned payload");
                }
                (status, reply.data.to_vec())
            })
            .collect()
    }

    async fn exact(&self, blobs: &[&Blob]) {
        for ((status, bytes), blob) in self.read(blobs).await.iter().zip(blobs) {
            assert_eq!(*status, Code::Ok, "{:?}", blob.digest);
            assert_eq!(bytes, blob.data);
        }
    }

    async fn missing(&self, blob: &Blob) {
        assert_eq!(self.read(&[blob]).await, [(Code::NotFound, Vec::new())]);
    }

    async fn repaired(&self, blob: &Blob) {
        timeout(REPAIR, async {
            loop {
                let [(status, data)] = self.read(&[blob]).await.try_into().unwrap();
                match status {
                    Code::Ok => {
                        assert_eq!(data, blob.data);
                        return;
                    }
                    Code::NotFound => sleep(Duration::from_millis(50)).await,
                    other => panic!("repair read failed for {:?}: {other}", blob.digest),
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("expected repair of {:?}", blob.digest));
    }
}

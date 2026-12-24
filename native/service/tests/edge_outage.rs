#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
//! Exercise two live cluster edges through loss and restart of their action authority.
//! Run with `cargo test --locked --offline --manifest-path native/service/Cargo.toml --test edge_outage`.

#[allow(dead_code)] // This fixture uses a subset of the shared process controls.
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Generated protobuf bindings.
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use prost::bytes::BytesMut;
use sha2::{Digest as _, Sha256};
use std::{
    fs::{File, TryLockError},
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
use wire::{
    build::bazel::remote::execution::v2::{
        ActionResult, Digest, FindMissingBlobsRequest, GetActionResultRequest,
        UpdateActionResultRequest, action_cache_client::ActionCacheClient,
        content_addressable_storage_client::ContentAddressableStorageClient,
    },
    google::bytestream::{ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient},
};

const START: Duration = Duration::from_secs(12);
const RPC: Duration = Duration::from_secs(10);
const STOP: Duration = Duration::from_secs(3);
const RECONNECT: Duration = Duration::from_secs(15);

#[tokio::test]
async fn edges_keep_strict_cas_live_during_authority_loss_and_reconnect_ac() {
    timeout(Duration::from_secs(90), edge_outage())
        .await
        .expect("edge outage fixture deadline");
}

async fn edge_outage() {
    let root = TestRoot::new().expect("create fixture root");
    let action_dir = root.store("authority").unwrap();
    let wrong_dir = root.store("wrong-authority").unwrap();
    let owners: [PathBuf; 3] =
        std::array::from_fn(|member| root.store(&format!("owner-{member}")).unwrap());
    let [mut owner_zero, mut owner_one, mut owner_two] = owners
        .each_ref()
        .map(|dir| start(&root, root.owner(dir, 0)));
    let ports = [&owner_zero, &owner_one, &owner_two].map(|svc| svc.ready.address.port());

    let mut authority = start(&root, root.router(&action_dir, 0, &[ports]));
    let authority_port = authority.ready.address.port();
    let mut edge_zero = start(&root, edge(&action_dir, authority_port));
    let mut tuned_edge = edge(&action_dir, authority_port);
    tuned_edge
        .env("FORGE_CLUSTER_PARALLEL", "1")
        .env("FORGE_CLUSTER_READ_FALLBACK", "1");
    let mut edge_one = start(&root, tuned_edge);
    let first = Client::connect(&edge_zero).await;
    let second = Client::connect(&edge_one).await;

    let before = Blob::new(b"CAS acknowledged before authority stops");
    let during = Blob::new(b"CAS acknowledged while authority is down");
    let retry = Blob::new(b"strict write retried after member restart");
    let action = digest(b"fixture action");
    let rejected_action = digest(b"action written while authority is unavailable");
    let recorded = before.action_result();

    first.upload("before", &before).await.unwrap();
    assert_eq!(
        second.missing(&[&before, &during]).await.unwrap(),
        std::slice::from_ref(&during.digest)
    );
    second.verify(&before).await;
    assert_eq!(first.update(&action, &recorded).await.unwrap(), recorded);
    for client in [&first, &second] {
        assert_eq!(client.action(&action).await.unwrap(), recorded);
    }

    crash(&mut authority);
    let placement = File::open(action_dir.join("placement.v1")).expect("open placement lock");
    assert!(matches!(
        placement.try_lock(),
        Err(TryLockError::WouldBlock)
    ));
    second.upload("during", &during).await.unwrap();
    assert!(first.missing(&[&during, &before]).await.unwrap().is_empty());
    first.verify(&during).await;
    second.verify(&before).await;
    for client in [&first, &second] {
        assert_eq!(
            client.action(&action).await.unwrap_err().code(),
            Code::Unavailable
        );
        assert_eq!(
            client
                .update(&rejected_action, &during.action_result())
                .await
                .unwrap_err()
                .code(),
            Code::Unavailable
        );
    }

    // Direct reads pin the outage acknowledgement to all three stores.
    for service in [&owner_zero, &owner_one, &owner_two] {
        let owner = Client::connect(service).await;
        owner.verify(&before).await;
        owner.verify(&during).await;
    }

    let mut wrong = start(&root, root.router(&wrong_dir, authority_port, &[ports]));
    let replacement = Client::connect(&wrong).await;
    let decoy = during.action_result();
    assert_eq!(replacement.update(&action, &decoy).await.unwrap(), decoy);
    assert_eq!(replacement.action(&action).await.unwrap(), decoy);
    for client in [&first, &second] {
        rejected_by_replacement(async || client.action(&action).await).await;
        rejected_by_replacement(async || client.update(&rejected_action, &decoy).await).await;
    }
    assert_eq!(
        replacement
            .action(&rejected_action)
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    first.verify(&during).await;
    crash(&mut wrong);

    // Use the same edge connections while the original authority is still
    // down. Presence and uploads must both fail when a member is unavailable.
    crash(&mut owner_two);
    assert_eq!(
        first
            .upload("member-down", &retry)
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    assert_eq!(
        second
            .missing(&[&before, &during])
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    second.verify(&before).await;
    first.verify(&during).await;

    owner_two = start(&root, root.owner(&owners[2], ports[2]));
    assert_eq!(owner_two.ready.address.port(), ports[2]);
    for client in [&first, &second] {
        assert_eq!(
            reconnected(async || client.missing(&[&before, &retry, &during]).await).await,
            std::slice::from_ref(&retry.digest)
        );
    }
    second.upload("member-recovered", &retry).await.unwrap();
    assert!(
        first
            .missing(&[&before, &during, &retry])
            .await
            .unwrap()
            .is_empty()
    );
    first.verify(&retry).await;
    for service in [&owner_zero, &owner_one, &owner_two] {
        Client::connect(service).await.verify(&retry).await;
    }

    authority = start(&root, root.router(&action_dir, authority_port, &[ports]));
    assert_eq!(authority.ready.address.port(), authority_port);
    for client in [&first, &second] {
        assert_eq!(
            reconnected(async || client.action(&action).await).await,
            recorded
        );
        assert_eq!(
            client.action(&rejected_action).await.unwrap_err().code(),
            Code::NotFound
        );
    }
    assert_eq!(second.update(&action, &decoy).await.unwrap(), decoy);
    assert_eq!(first.action(&action).await.unwrap(), decoy);

    for service in [
        &mut edge_zero,
        &mut edge_one,
        &mut authority,
        &mut owner_zero,
        &mut owner_one,
        &mut owner_two,
    ] {
        crash(service);
    }
    placement
        .try_lock()
        .expect("edges released the placement lock");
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

fn crash(service: &mut Service) {
    let exit = service.crash(STOP).expect("reap fixture service");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
}

async fn rejected_by_replacement<T>(call: impl AsyncFn() -> Result<T, Status>) {
    timeout(RECONNECT, async {
        loop {
            let Err(error) = call().await else {
                panic!("edge sent an action RPC to the replacement authority");
            };
            assert_eq!(error.code(), Code::Unavailable, "{error}");
            // Distinguish an admission refusal from a stale connection to
            // the old process or a reconnect still in flight.
            if error.message() == "wrong storage member" {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("replacement authority did not refuse the edge pin");
}

async fn reconnected<T>(call: impl AsyncFn() -> Result<T, Status>) -> T {
    timeout(RECONNECT, async {
        loop {
            match call().await {
                Ok(value) => return value,
                Err(error) if error.code() == Code::Unavailable => {
                    sleep(Duration::from_millis(50)).await;
                }
                Err(error) => panic!("edge returned {error} after peer restart"),
            }
        }
    })
    .await
    .expect("edge did not reconnect to the restarted peer")
}

fn digest(data: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

struct Blob {
    data: &'static [u8],
    digest: Digest,
}

impl Blob {
    fn new(data: &'static [u8]) -> Self {
        Self {
            data,
            digest: digest(data),
        }
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes)
    }

    fn action_result(&self) -> ActionResult {
        ActionResult {
            stdout_digest: Some(self.digest.clone()),
            ..Default::default()
        }
    }
}

struct Client(Channel);

impl Client {
    async fn connect(service: &Service) -> Self {
        Self(
            Endpoint::from_shared(format!("http://{}", service.ready.address))
                .unwrap()
                .connect_timeout(RPC)
                .timeout(RPC)
                .connect()
                .await
                .expect("connect to ready loopback service"),
        )
    }

    async fn upload(&self, upload: &str, blob: &Blob) -> Result<(), Status> {
        let mut client = ByteStreamClient::new(self.0.clone());
        let frames = tokio_stream::iter([WriteRequest {
            resource_name: format!("uploads/{upload}/{}", blob.resource()),
            data: blob.data.to_vec(),
            finish_write: true,
            ..Default::default()
        }]);
        let result = client.write(request(frames)).await?.into_inner();
        assert_eq!(result.committed_size, blob.digest.size_bytes);
        Ok(())
    }

    async fn verify(&self, blob: &Blob) {
        timeout(RPC, async {
            let mut client = ByteStreamClient::new(self.0.clone()).max_decoding_message_size(4096);
            let mut response = client
                .read(request(ReadRequest {
                    resource_name: blob.resource(),
                    ..Default::default()
                }))
                .await
                .expect("start fixture read")
                .into_inner();
            let mut output = BytesMut::with_capacity(blob.data.len());
            while let Some(frame) = response.message().await.expect("read fixture frame") {
                assert!(frame.data.len() <= blob.data.len() - output.len());
                output.extend_from_slice(&frame.data);
            }
            assert_eq!(output.as_ref(), blob.data);
        })
        .await
        .expect("fixture read deadline");
    }

    async fn missing(&self, blobs: &[&Blob]) -> Result<Vec<Digest>, Status> {
        let mut client = ContentAddressableStorageClient::new(self.0.clone());
        let request = request(FindMissingBlobsRequest {
            blob_digests: blobs.iter().map(|blob| blob.digest.clone()).collect(),
            digest_function: 1,
            ..Default::default()
        });
        Ok(client
            .find_missing_blobs(request)
            .await?
            .into_inner()
            .missing_blob_digests)
    }

    async fn action(&self, digest: &Digest) -> Result<ActionResult, Status> {
        let mut client = ActionCacheClient::new(self.0.clone());
        let request = request(GetActionResultRequest {
            action_digest: Some(digest.clone()),
            digest_function: 1,
            ..Default::default()
        });
        Ok(client.get_action_result(request).await?.into_inner())
    }

    async fn update(&self, digest: &Digest, value: &ActionResult) -> Result<ActionResult, Status> {
        let mut client = ActionCacheClient::new(self.0.clone());
        let request = request(UpdateActionResultRequest {
            action_digest: Some(digest.clone()),
            action_result: Some(value.clone()),
            digest_function: 1,
            ..Default::default()
        });
        Ok(client.update_action_result(request).await?.into_inner())
    }
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}

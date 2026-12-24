//! Verify action dependencies through real loopback owners and a cluster router.
//! Run on Linux with cargo test --offline --locked --test verify_live in native/service.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)] // This fixture uses a subset of the process supervisor.
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use forge_service::store::Store;
use sha2::{Digest as _, Sha256};
use std::{
    fs::{self, OpenOptions},
    net::Ipv4Addr,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    process::Command,
    sync::{Arc, Mutex},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    net::TcpListener,
    sync::oneshot,
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Request, Response, Status,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint, Server},
};
use wire::{
    build::bazel::remote::execution::v2::{
        ActionResult, Digest, FindMissingBlobsRequest, GetActionResultRequest,
        GetCapabilitiesRequest, OutputFile, UpdateActionResultRequest,
        action_cache_client::ActionCacheClient, capabilities_client::CapabilitiesClient,
        content_addressable_storage_client::ContentAddressableStorageClient,
    },
    forge::migration::v1::{
        Entry,
        content_verifier_client::ContentVerifierClient,
        content_verifier_server::{ContentVerifier, ContentVerifierServer},
    },
    google::bytestream::{ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient},
};

const PIN: &str = "x-forge-static-replica-v1";
const VERIFY: &str = "FORGE_LOCAL_VERIFY";
const START: Duration = Duration::from_secs(10);
const STOP: Duration = Duration::from_secs(4);
const RPC: Duration = Duration::from_secs(10);
const FRAME: usize = 64 << 10;

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}

fn code<T: std::fmt::Debug>(result: Result<T, Status>, expected: Code) {
    let status = result.expect_err("operation unexpectedly succeeded");
    assert_eq!(status.code(), expected, "{status}");
}

#[derive(Clone)]
struct Client(Channel);

impl Client {
    fn new(port: u16) -> Self {
        Self(
            Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
                .unwrap()
                .connect_timeout(Duration::from_secs(2))
                .timeout(RPC)
                .connect_lazy(),
        )
    }

    async fn identity(&self) -> MetadataValue<Ascii> {
        let mut client = CapabilitiesClient::new(self.0.clone()).max_decoding_message_size(4096);
        let result = client
            .get_capabilities(request(GetCapabilitiesRequest::default()))
            .await
            .expect("owner capabilities");
        let pins = result.metadata().get_all(PIN);
        let mut values = pins.iter();
        let pin = values.next().expect("standard owner identity").clone();
        assert!(values.next().is_none());
        let hex = pin.to_str().unwrap().as_bytes();
        assert_eq!(hex.len(), 64);
        assert!(
            hex.iter()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(c))
        );
        pin
    }

    async fn verify(
        &self,
        entry: &Entry,
        pins: &[&MetadataValue<Ascii>],
    ) -> Result<Response<Entry>, Status> {
        let mut rpc = ContentVerifierClient::new(self.0.clone()).max_decoding_message_size(128);
        let mut request = request(entry.clone());
        for &pin in pins {
            request.metadata_mut().append(PIN, pin.clone());
        }
        rpc.verify(request).await
    }

    async fn verify_exact(&self, entry: &Entry, pin: &MetadataValue<Ascii>) {
        let reply = self.verify(entry, &[pin]).await.expect("verify payload");
        assert_eq!(
            reply.metadata().get_all(PIN).iter().collect::<Vec<_>>(),
            [pin]
        );
        assert_eq!(reply.into_inner(), *entry);
    }

    async fn upload(&self, blob: &Blob<'_>) {
        let name = format!("uploads/verify-fixture/{}", blob.resource());
        let frames = blob
            .bytes
            .chunks(FRAME)
            .enumerate()
            .map(|(index, data)| WriteRequest {
                resource_name: if index == 0 {
                    name.clone()
                } else {
                    String::new()
                },
                write_offset: (index * FRAME) as i64,
                data: data.to_vec(),
                finish_write: index * FRAME + data.len() == blob.bytes.len(),
            })
            .collect::<Vec<_>>();
        let mut client = ByteStreamClient::new(self.0.clone());
        let reply = client
            .write(request(tokio_stream::iter(frames)))
            .await
            .expect("upload fixture CAS blob");
        assert_eq!(reply.get_ref().committed_size, blob.digest.size_bytes);
    }

    async fn read_exact(&self, blob: &Blob<'_>) {
        timeout(RPC, async {
            let mut client =
                ByteStreamClient::new(self.0.clone()).max_decoding_message_size(FRAME + 32);
            let mut frames = client
                .read(request(ReadRequest {
                    resource_name: blob.resource(),
                    ..Default::default()
                }))
                .await
                .expect("open fixture CAS read")
                .into_inner();
            let mut offset = 0;
            while let Some(frame) = frames.message().await.expect("read fixture CAS frame") {
                let end = offset + frame.data.len();
                assert!(end > offset && end <= blob.bytes.len());
                assert_eq!(frame.data.as_ref(), &blob.bytes[offset..end]);
                offset = end;
            }
            assert_eq!(offset, blob.bytes.len());
        })
        .await
        .expect("fixture CAS read deadline");
    }

    async fn get(&self, action: &Digest) -> Result<ActionResult, Status> {
        let mut client = ActionCacheClient::new(self.0.clone());
        Ok(client
            .get_action_result(request(GetActionResultRequest {
                action_digest: Some(action.clone()),
                digest_function: 1,
                ..Default::default()
            }))
            .await?
            .into_inner())
    }

    async fn missing(&self, digest: &Digest) -> Result<Vec<Digest>, Status> {
        let mut client = ContentAddressableStorageClient::new(self.0.clone());
        Ok(client
            .find_missing_blobs(request(FindMissingBlobsRequest {
                blob_digests: vec![digest.clone()],
                digest_function: 1,
                ..Default::default()
            }))
            .await?
            .into_inner()
            .missing_blob_digests)
    }

    async fn update(&self, action: &Digest, value: &ActionResult) -> Result<ActionResult, Status> {
        let mut client = ActionCacheClient::new(self.0.clone());
        Ok(client
            .update_action_result(request(UpdateActionResultRequest {
                action_digest: Some(action.clone()),
                action_result: Some(value.clone()),
                digest_function: 1,
                ..Default::default()
            }))
            .await?
            .into_inner())
    }
}

fn digest(bytes: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

struct Blob<'a> {
    bytes: &'a [u8],
    digest: Digest,
}

impl<'a> Blob<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            digest: digest(bytes),
        }
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes)
    }

    fn entry(&self) -> Entry {
        Entry {
            digest: Sha256::digest(self.bytes).to_vec(),
            size: self.bytes.len() as u64,
        }
    }
}

fn action_result(digest: &Digest) -> ActionResult {
    ActionResult {
        output_files: vec![OutputFile {
            path: "verified.out".to_owned(),
            digest: Some(digest.clone()),
            ..Default::default()
        }],
        ..Default::default()
    }
}

struct Cluster {
    root: TestRoot,
    dirs: [PathBuf; 3],
    owners: [Service; 3],
    ports: [u16; 3],
    authority: PathBuf,
    router: Service,
}

fn start(root: &TestRoot, mut cmd: Command, verify: bool) -> Service {
    if verify {
        cmd.env(VERIFY, "1");
    }
    root.start(cmd, START).expect("service readiness")
}

impl Cluster {
    fn new(verify: bool) -> Self {
        let root = TestRoot::new().unwrap();
        let dirs = std::array::from_fn(|i| root.store(&format!("owner-{i}")).unwrap());
        let owners = dirs
            .each_ref()
            .map(|dir| start(&root, root.owner(dir, 0), verify));
        let ports = owners.each_ref().map(|svc| svc.ready.address.port());
        let authority = root.store("authority").unwrap();
        let router = start(&root, root.router(&authority, 0, &[ports]), verify);
        Self {
            root,
            dirs,
            owners,
            ports,
            authority,
            router,
        }
    }

    fn client(&self) -> Client {
        Client::new(self.router.ready.address.port())
    }

    fn restart_authority(&mut self, verify: bool, tolerate_one: bool) {
        self.stop_authority();
        self.reopen_authority(verify, tolerate_one);
    }

    fn stop_authority(&mut self) {
        let exit = self.router.terminate(STOP).expect("stop authority");
        assert!(exit.status.success(), "{exit:?}");
    }

    fn reopen_authority(&mut self, verify: bool, tolerate_one: bool) {
        let port = self.router.ready.address.port();
        let mut cmd = self.root.router(&self.authority, port, &[self.ports]);
        if tolerate_one {
            cmd.env("FORGE_MIRROR_ACKS", "2");
        }
        self.router = start(&self.root, cmd, verify);
        assert_eq!(self.router.ready.address.port(), port);
    }

    fn stop_owner(&mut self, member: usize) {
        let exit = self.owners[member].terminate(STOP).expect("stop owner");
        assert!(exit.status.success(), "{exit:?}");
    }

    fn reopen_owner(&mut self, member: usize, verify: bool) {
        let port = self.ports[member];
        self.owners[member] = start(
            &self.root,
            self.root.owner(&self.dirs[member], port),
            verify,
        );
        assert_eq!(self.owners[member].ready.address.port(), port);
    }
}

fn replace_byte(path: &Path, offset: u64, expected: u8, replacement: u8) {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let mut existing = [0];
    file.read_exact_at(&mut existing, offset).unwrap();
    assert_eq!(existing, [expected]);
    file.write_all_at(&[replacement], offset).unwrap();
    file.sync_data().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_action_checks_reverify_warm_owner_bytes_and_recover_after_restart() {
    timeout(Duration::from_secs(90), async {
        let mut cluster = Cluster::new(true);
        let router = cluster.client();
        let owner = Client::new(cluster.ports[1]);
        let pin = owner.identity().await;
        let mut bytes = vec![0; 4 << 20];
        for (i, block) in bytes.chunks_mut(256 << 10).enumerate() {
            block.fill(0x40 + i as u8);
        }
        let large = Blob::new(&bytes);
        let stable = Blob::new(b"previous published output");
        let large_key = digest(b"large fixture action");
        let stable_key = digest(b"previous stable fixture action");
        let large_result = action_result(&large.digest);
        let stable_result = action_result(&stable.digest);

        router.upload(&large).await;
        let segment = cluster.dirs[1].join("payload.v1.seg");
        // Map the injected byte independently before any other blob is stored.
        assert_eq!(fs::metadata(&segment).unwrap().len(), bytes.len() as u64);
        assert_eq!(fs::read(&segment).unwrap(), bytes);
        router.upload(&stable).await;
        router.read_exact(&large).await;
        owner.read_exact(&large).await;
        assert_eq!(
            router.update(&large_key, &large_result).await.unwrap(),
            large_result
        );
        assert_eq!(router.get(&large_key).await.unwrap(), large_result);
        assert_eq!(
            router.update(&stable_key, &stable_result).await.unwrap(),
            stable_result
        );

        let entry = large.entry();
        owner.verify_exact(&entry, &pin).await;
        code(owner.verify(&entry, &[]).await, Code::FailedPrecondition);
        code(owner.verify(&entry, &[&pin, &pin]).await, Code::Unavailable);
        let wrong_pin = Client::new(cluster.ports[0]).identity().await;
        assert_ne!(pin, wrong_pin);
        code(owner.verify(&entry, &[&wrong_pin]).await, Code::Unavailable);

        let missing = Blob::new(b"fixture output never uploaded");
        let wrong_size_entry = Entry {
            size: entry.size + 1,
            ..entry.clone()
        };
        let wrong_size_digest = Digest {
            size_bytes: large.digest.size_bytes + 1,
            ..large.digest.clone()
        };
        for (entry, digest) in [
            (missing.entry(), missing.digest.clone()),
            (wrong_size_entry, wrong_size_digest),
        ] {
            code(owner.verify(&entry, &[&pin]).await, Code::NotFound);
            code(
                router.update(&stable_key, &action_result(&digest)).await,
                Code::FailedPrecondition,
            );
        }
        assert_eq!(router.get(&stable_key).await.unwrap(), stable_result);

        // The owner and router stay running. The corrupted suffix comes
        // after proven reads and a successful verification of this entry.
        let offset = bytes.len() as u64 - 1;
        let original = *bytes.last().unwrap();
        let corrupt = original ^ 1;
        replace_byte(&segment, offset, original, corrupt);
        code(
            router.update(&stable_key, &large_result).await,
            Code::DataLoss,
        );
        code(owner.verify(&entry, &[&pin]).await, Code::DataLoss);
        assert_eq!(router.get(&stable_key).await.unwrap(), stable_result);

        cluster.stop_owner(1);
        let error = router.update(&stable_key, &large_result).await.unwrap_err();
        assert!(
            matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded),
            "{error}"
        );
        replace_byte(&segment, offset, corrupt, original);
        cluster.reopen_owner(1, true);
        let reopened = Client::new(cluster.ports[1]);
        assert_eq!(reopened.identity().await, pin);
        reopened.verify_exact(&entry, &pin).await;
        reopened.read_exact(&large).await;
        // Strict presence reaches all three owners and never retries an
        // ambiguous ActionCache mutation during reconnection.
        timeout(Duration::from_secs(15), async {
            loop {
                match router.missing(&large.digest).await {
                    Ok(missing) => {
                        assert!(missing.is_empty());
                        break;
                    }
                    Err(error)
                        if matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded) =>
                    {
                        sleep(Duration::from_millis(50)).await
                    }
                    Err(error) => panic!("restarted owner verification failed: {error}"),
                }
            }
        })
        .await
        .expect("routed verification did not recover");
        assert_eq!(router.get(&stable_key).await.unwrap(), stable_result);
        assert_eq!(
            router.update(&stable_key, &large_result).await.unwrap(),
            large_result
        );
        assert_eq!(router.get(&stable_key).await.unwrap(), large_result);
    })
    .await
    .expect("live verification fixture deadline");
}

#[derive(Clone, Copy, Debug)]
enum Fault {
    Digest,
    Size,
    MissingPin,
    DuplicatePin,
    WrongPin,
}

#[derive(Clone)]
struct MalformedVerifier {
    pin: MetadataValue<Ascii>,
    other_pin: MetadataValue<Ascii>,
    expected: Entry,
    state: Arc<Mutex<(Fault, usize)>>,
}

#[tonic::async_trait]
impl ContentVerifier for MalformedVerifier {
    async fn verify(&self, request: Request<Entry>) -> Result<Response<Entry>, Status> {
        if request.metadata().get_all(PIN).iter().collect::<Vec<_>>() != [&self.pin]
            || request.get_ref() != &self.expected
        {
            return Err(Status::invalid_argument(
                "unexpected fixture verification request",
            ));
        }
        let fault = {
            let mut state = self.state.lock().unwrap();
            state.1 += 1;
            state.0
        };
        let mut reply = Response::new(request.into_inner());
        if !matches!(fault, Fault::MissingPin) {
            reply.metadata_mut().insert(PIN, self.pin.clone());
        }
        match fault {
            Fault::Digest => reply.get_mut().digest[0] ^= 1,
            Fault::Size => reply.get_mut().size += 1,
            Fault::MissingPin => {}
            Fault::DuplicatePin => {
                reply.metadata_mut().append(PIN, self.pin.clone());
            }
            Fault::WrongPin => {
                reply.metadata_mut().insert(PIN, self.other_pin.clone());
            }
        }
        Ok(reply)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_verification_success_cannot_replace_an_action_even_in_two_ack_mode() {
    timeout(Duration::from_secs(90), async {
        let mut cluster = Cluster::new(true);
        let blob = Blob::new(b"all real replicas initially contain this output");
        let key = digest(b"malformed verifier reply action");
        let before = action_result(&blob.digest);
        let after = ActionResult {
            exit_code: 9,
            ..before.clone()
        };
        let router = cluster.client();
        router.upload(&blob).await;
        assert_eq!(router.update(&key, &before).await.unwrap(), before);
        let pin = Client::new(cluster.ports[2]).identity().await;
        let other_pin = Client::new(cluster.ports[0]).identity().await;
        assert_ne!(pin, other_pin);
        cluster.stop_owner(2);

        // All other processes are real. Substitute one bounded reply source
        // at the enrolled port to test successful replies a real owner won't send.
        let state = Arc::new(Mutex::new((Fault::Digest, 0)));
        let fixture = MalformedVerifier {
            pin,
            other_pin,
            expected: blob.entry(),
            state: state.clone(),
        };
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, cluster.ports[2]))
            .await
            .unwrap();
        let (shutdown, done) = oneshot::channel();
        let mut server = JoinSet::new();
        server.spawn(
            Server::builder()
                .add_service(ContentVerifierServer::new(fixture).max_decoding_message_size(128))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = done.await;
                }),
        );

        cluster.restart_authority(true, true);
        let router = cluster.client();
        for fault in [
            Fault::Digest,
            Fault::Size,
            Fault::MissingPin,
            Fault::DuplicatePin,
            Fault::WrongPin,
        ] {
            *state.lock().unwrap() = (fault, 0);
            let error = router.update(&key, &after).await.unwrap_err();
            assert_eq!(error.code(), Code::DataLoss, "{fault:?}: {error}");
            assert_eq!(state.lock().unwrap().1, 1, "wrong call count for {fault:?}");
        }
        cluster.stop_authority();
        shutdown.send(()).unwrap();
        timeout(STOP, server.join_next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .unwrap();
        cluster.reopen_owner(2, true);
        cluster.reopen_authority(true, true);
        assert_eq!(cluster.client().get(&key).await.unwrap(), before);
    })
    .await
    .expect("malformed verifier fixture deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn verifier_default_and_mixed_owner_versions_preserve_action_and_cas_contracts() {
    timeout(Duration::from_secs(90), async {
        let mut cluster = Cluster::new(false);
        let blob = Blob::new(b"CAS remains usable with default-configured owners");
        let key = digest(b"mixed verifier version action");
        let before = action_result(&blob.digest);
        let after = ActionResult {
            exit_code: 7,
            ..before.clone()
        };
        let router = cluster.client();
        router.upload(&blob).await;
        assert_eq!(router.update(&key, &before).await.unwrap(), before);
        assert_eq!(router.get(&key).await.unwrap(), before);
        let disabled = Client::new(cluster.ports[2]);
        let pin = disabled.identity().await;
        code(
            disabled.verify(&blob.entry(), &[&pin]).await,
            Code::Unimplemented,
        );

        cluster.restart_authority(true, true);
        let router = cluster.client();
        code(router.get(&key).await, Code::Unimplemented);
        code(router.update(&key, &after).await, Code::Unimplemented);
        router.read_exact(&blob).await;

        for member in [0, 1] {
            cluster.stop_owner(member);
            cluster.reopen_owner(member, true);
            let owner = Client::new(cluster.ports[member]);
            owner
                .verify_exact(&blob.entry(), &owner.identity().await)
                .await;
        }
        cluster.restart_authority(true, true);
        let router = cluster.client();
        // Two compatible owners cannot turn UNIMPLEMENTED into repair debt.
        code(router.update(&key, &after).await, Code::Unimplemented);

        cluster.stop_owner(2);
        cluster.reopen_owner(2, true);
        cluster.restart_authority(true, true);
        let router = cluster.client();
        assert_eq!(router.get(&key).await.unwrap(), before);
        assert_eq!(router.update(&key, &after).await.unwrap(), after);
        assert_eq!(router.get(&key).await.unwrap(), after);

        // A genuinely unavailable owner is different from a version error.
        // Stop the authority before opening the index, keeping the member
        // offline so the worker cannot clear the obligation before inspection.
        cluster.stop_owner(2);
        let degraded = ActionResult {
            exit_code: 8,
            ..after
        };
        assert_eq!(router.update(&key, &degraded).await.unwrap(), degraded);
        assert_eq!(router.get(&key).await.unwrap(), degraded);
        cluster.stop_authority();
        let actions = Store::open(&cluster.authority, 16 << 20, 1024, 4096).unwrap();
        assert_eq!(
            actions.pending_repairs(None).unwrap(),
            [(Sha256::digest(blob.bytes).into(), blob.bytes.len() as u64)]
        );
    })
    .await
    .expect("mixed verifier fixture deadline");
}

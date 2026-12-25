//! Configuration and placement boundaries for the dedicated mapping owner.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "../examples/forge-verify/operator/rpc.rs"]
#[allow(dead_code)]
mod rpc;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use rpc::{Blob, Client};
use std::{
    fs,
    io::Read,
    net::{Ipv4Addr, TcpListener},
    path::Path,
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{
    Code, Request, Response,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    self as api, GetChunkMappingRequest, capabilities_client::CapabilitiesClient,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const FLAG: &str = "FORGE_CHUNK_MAPPING";
const PIN: &str = "x-forge-static-replica-v1";
const DEDICATED: &str = "FORGE_CHUNK_MAPPING requires a dedicated standard owner";
const CLUSTER: &str = "FORGE_CHUNK_MAPPING is unsupported on cluster routers";
const FORMAT_MISMATCH: &str = "store uses a different index format";
const STANDARD_INDEX: &str = "index.v1.redb";
const LARGE_INDEX: &str = "index.large.v1.redb";
const MAPPING_INDEX: &str = "index.mapping.v1.redb";
const START: Duration = Duration::from_secs(7);
const STOP: Duration = Duration::from_secs(4);
const RPC: Duration = Duration::from_secs(5);
const MAX_CHUNK: usize = 256 << 10;

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().env("TOKIO_WORKER_THREADS", "2");
    command
}

fn refused(root: &TestRoot, command: Command, expected: &str) {
    let description = format!("{command:?}");
    let Err(error) = root.start(command, START) else {
        panic!("unexpected readiness for {description}");
    };
    assert!(error.cleanup_error.is_none(), "{description}: {error}");
    let exit = error.exit.expect("failed child must be reaped");
    assert_eq!(exit.status.code(), Some(1), "{description}: {exit:?}");
    assert!(exit.stdout.is_empty(), "{description}: {exit:?}");
    assert!(exit.stderr.contains(expected), "{description}: {exit:?}");
}

fn assert_empty(dir: &Path) {
    assert!(
        fs::read_dir(dir).unwrap().next().is_none(),
        "unexpected entries in {dir:?}"
    );
}

#[test]
fn chunk_mapping_refuses_incompatible_owner_settings_before_store_creation() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("invalid-owner").unwrap();
    for value in ["2", "true", ""] {
        let mut cmd = root.owner(&dir, 0);
        cmd.env(FLAG, value);
        refused(&root, cmd, "FORGE_CHUNK_MAPPING must be 0 or 1");
        assert_empty(&dir);
    }
    for extras in [
        &[("FORGE_RETENTION", "fifo")][..],
        &[("FORGE_RETENTION", "second-chance")],
        &[("FORGE_PREFILL_SOURCE", "1")],
        &[("FORGE_LOCAL_VERIFY", "1")],
        &[("FORGE_TRACK_OWNERS", "1"), ("FORGE_INVENTORY_PORT", "0")],
        &[("FORGE_LARGE_BLOBS", "1")],
    ] {
        let mut cmd = root.owner(&dir, 0);
        cmd.env(FLAG, "1").envs(extras.iter().copied());
        refused(&root, cmd, DEDICATED);
        assert_empty(&dir);
    }
}

#[test]
fn chunk_mapping_refuses_managed_and_routing_roles_before_volume_open() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("invalid-role").unwrap();
    let config = dir.join("catalog.conf");
    let dir_arg = dir.to_str().unwrap();
    for (args, expected) in [
        (
            &["local-cluster", dir_arg, "19092", "19101", "19102", "19103"][..],
            "FORGE_CHUNK_MAPPING is unsupported by local-cluster",
        ),
        (&["cluster", dir_arg, "0", "19101,19102,19103"], CLUSTER),
        (&["cluster-current", dir_arg, "0"], CLUSTER),
        (&["cluster-edge", dir_arg, "0", "19092"], CLUSTER),
        (&["cluster-live-edge", dir_arg, "0", "19092"], CLUSTER),
        (
            &["quorum-router", config.to_str().unwrap(), "0"],
            "FORGE_CHUNK_MAPPING is unsupported on quorum routers",
        ),
        (
            &["frontend", "19101", "0"],
            "FORGE_CHUNK_MAPPING applies only to storage",
        ),
    ] {
        let mut cmd = command();
        cmd.args(args).env(FLAG, "1");
        refused(&root, cmd, expected);
        assert_empty(&dir);
    }
    #[cfg(feature = "guest-lab")]
    {
        let mut cmd = command();
        // A valid lab port exercises the profile guard before any bind.
        cmd.args(["guest-owner", dir_arg, "19101"]).env(FLAG, "1");
        refused(&root, cmd, DEDICATED);
        assert_empty(&dir);
    }
}

fn start_owner(root: &TestRoot, dir: &Path, mapping: bool, strict: bool) -> Service {
    let mut cmd = root.owner(dir, 0);
    cmd.env("TOKIO_WORKER_THREADS", "2")
        .env(FLAG, if mapping { "1" } else { "0" });
    if strict {
        cmd.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(cmd, START).expect("standalone owner ready")
}

fn channel(service: &Service) -> Channel {
    Endpoint::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_timeout(Duration::from_secs(2))
        .connect_lazy()
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}

async fn capabilities(service: &Service) -> Response<api::ServerCapabilities> {
    timeout(
        RPC,
        CapabilitiesClient::new(channel(service))
            .get_capabilities(request(api::GetCapabilitiesRequest::default())),
    )
    .await
    .expect("capabilities deadline")
    .expect("capabilities reply")
}

fn mapping_request(parent: &Blob) -> Request<GetChunkMappingRequest> {
    request(GetChunkMappingRequest {
        blob_digest: Some(parent.digest.clone()),
        digest_function: api::digest_function::Value::Sha256 as i32,
        ..Default::default()
    })
}

async fn mapping_refused(service: &Service, blob: &Blob) {
    let outcome = timeout(RPC, async {
        let mut cas = ContentAddressableStorageClient::new(channel(service));
        match cas.get_chunk_mapping(mapping_request(blob)).await {
            Err(error) => error,
            Ok(reply) => reply
                .into_inner()
                .message()
                .await
                .expect_err("mapping was served"),
        }
    })
    .await
    .expect("mapping refusal deadline");
    assert_eq!(outcome.code(), Code::Unimplemented, "{outcome}");
}

async fn read_aliases(service: &Service, parent: &Blob) -> Vec<Blob> {
    timeout(RPC, async {
        let mut cas = ContentAddressableStorageClient::new(channel(service))
            .max_decoding_message_size(16 << 10);
        let mut stream = cas
            .get_chunk_mapping(mapping_request(parent))
            .await
            .unwrap()
            .into_inner();
        let mut aliases = Vec::new();
        let mut offset = 0usize;
        while let Some(page) = stream.message().await.unwrap() {
            assert!(
                !page.chunk_digests.is_empty(),
                "nonempty fixture must make progress"
            );
            for supplied in page.chunk_digests {
                let len = usize::try_from(supplied.size_bytes).unwrap();
                assert!((1..=MAX_CHUNK).contains(&len));
                let end = offset + len;
                let chunk = Blob::new(parent.bytes.get(offset..end).unwrap().to_vec());
                assert_eq!(chunk.digest, supplied);
                assert_ne!(chunk.digest, parent.digest);
                aliases.push(chunk);
                offset = end;
            }
        }
        assert_eq!(offset, parent.bytes.len());
        assert!(aliases.len() >= 2);
        aliases
    })
    .await
    .expect("read published mapping and its final status")
}

async fn stop(mut service: Service) {
    let exit = tokio::task::spawn_blocking(move || service.terminate(STOP))
        .await
        .expect("fixture shutdown task")
        .expect("stop and reap fixture");
    assert!(exit.status.success(), "{exit:?}");
}

fn persisted(dir: &Path, index: &str) -> [Vec<u8>; 2] {
    [index, "payload.v1.seg"].map(|name| {
        const MAX: u64 = 8 << 20;
        let mut bytes = Vec::new();
        fs::File::open(dir.join(name))
            .unwrap()
            .take(MAX + 1)
            .read_to_end(&mut bytes)
            .unwrap();
        assert!(bytes.len() as u64 <= MAX, "fixture file too large: {name}");
        bytes
    })
}

async fn assert_mapping_capabilities(owner: &Service) {
    let reply = capabilities(owner).await;
    let capabilities = reply.get_ref();
    for version in [
        &capabilities.low_api_version,
        &capabilities.high_api_version,
    ] {
        let version = version.as_ref().expect("mapping API version");
        assert_eq!((version.major, version.minor, version.patch), (2, 13, 0));
    }
    let cache = capabilities.cache_capabilities.as_ref().unwrap();
    assert!(cache.split_blob_support);
    assert!(!cache.splice_blob_support);
    assert!(
        !reply.metadata().contains_key(PIN),
        "dedicated owner advertised an enrollment pin"
    );
}

fn supervised_refused(root: &TestRoot, dir: &Path, strict: &str) {
    let listeners: [TcpListener; 4] =
        std::array::from_fn(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let ports = listeners
        .each_ref()
        .map(|l| l.local_addr().unwrap().port().to_string());
    let mut supervisor = command();
    supervisor
        .arg("local-cluster")
        .arg(dir)
        .args(ports)
        .env("FORGE_REQUIRE_EXISTING_STORE", strict);
    drop(listeners);
    refused(root, supervisor, FORMAT_MISMATCH);
}

#[tokio::test]
async fn dedicated_mapping_volume_stays_direct_and_reopens_with_aliases() {
    timeout(Duration::from_secs(48), exercise())
        .await
        .expect("dedicated profile fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let supervised = root.store("supervised").unwrap();
    let dir = supervised.join("owner-1");
    fs::create_dir(&dir).unwrap();
    let direct = start_owner(&root, &dir, true, false);
    assert_mapping_capabilities(&direct).await;

    let mut data = vec![0; MAX_CHUNK];
    data.extend_from_slice(b"fixture tail");
    let parent = Blob::new(data);
    Client::connect(&direct)
        .await
        .unwrap()
        .put(&[&parent])
        .await
        .unwrap();
    let aliases = read_aliases(&direct, &parent).await;
    let stored: Vec<_> = std::iter::once(&parent).chain(&aliases).collect();

    let normal = ["normal-a", "normal-b"]
        .map(|name| start_owner(&root, &root.store(name).unwrap(), false, false));
    let groups = [[
        direct.ready.address.port(),
        normal[0].ready.address.port(),
        normal[1].ready.address.port(),
    ]];
    let actions = root.store("failed-enrollment").unwrap();
    refused(
        &root,
        root.router(&actions, 0, &groups),
        "expected a standard storage member",
    );
    // Discovery may persist a base placement hint, but it must not enroll
    // an unpinned peer or initialize an action store.
    for name in [
        "members.v1",
        "members.pending",
        "index.v1.redb",
        "payload.v1.seg",
    ] {
        assert!(!actions.join(name).exists(), "enrollment created {name}");
    }
    for owner in normal {
        stop(owner).await;
    }
    stop(direct).await;

    let before = persisted(&dir, MAPPING_INDEX);
    for strict in ["0", "1"] {
        for flag in [None, Some("0")] {
            let mut ordinary = root.owner(&dir, 0);
            ordinary.env("FORGE_REQUIRE_EXISTING_STORE", strict);
            if let Some(value) = flag {
                ordinary.env(FLAG, value);
            }
            refused(&root, ordinary, FORMAT_MISMATCH);
        }
        let mut large = root.owner(&dir, 0);
        large
            .env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_REQUIRE_EXISTING_STORE", strict);
        refused(&root, large, FORMAT_MISMATCH);
        // Given a mapped owner in a managed role, reject its format before
        // interpreting the other absent roles as a bootstrap opportunity.
        supervised_refused(&root, &supervised, strict);
        assert_eq!(
            fs::read_dir(&supervised).unwrap().count(),
            1,
            "launcher provisioned roles before refusal"
        );
    }
    let mut incompatible = root.owner(&dir, 0);
    incompatible
        .env(FLAG, "1")
        .env("FORGE_PREFILL_SOURCE", "1")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1");
    refused(&root, incompatible, DEDICATED);
    assert_eq!(
        persisted(&dir, MAPPING_INDEX),
        before,
        "refusal changed acknowledged storage"
    );

    assert!(!dir.join(STANDARD_INDEX).exists() && !dir.join(LARGE_INDEX).exists());
    let reopened = start_owner(&root, &dir, true, true);
    assert_mapping_capabilities(&reopened).await;
    // Read aliases before GetChunkMapping can publish them again.
    Client::connect(&reopened)
        .await
        .unwrap()
        .read(&stored, &[])
        .await
        .unwrap();
    let replay = read_aliases(&reopened, &parent).await;
    assert!(
        replay
            .iter()
            .map(|chunk| &chunk.digest)
            .eq(aliases.iter().map(|chunk| &chunk.digest))
    );
    stop(reopened).await;
}

#[tokio::test]
async fn mapping_owner_refuses_existing_standard_and_large_volumes() {
    timeout(Duration::from_secs(40), async {
        let root = TestRoot::new().unwrap();
        let witness = Blob::new(b"original bytes in a non-mapping profile".to_vec());
        for (role, index, large) in [
            ("standard", STANDARD_INDEX, "0"),
            ("large", LARGE_INDEX, "1"),
        ] {
            let dir = root.store(role).unwrap();
            let owner = |strict| {
                let mut cmd = root.owner(&dir, 0);
                cmd.env("FORGE_LARGE_BLOBS", large)
                    .env("FORGE_REQUIRE_EXISTING_STORE", strict)
                    .env("TOKIO_WORKER_THREADS", "2");
                root.start(cmd, START)
                    .expect("start original owner profile")
            };
            let original = owner("0");
            Client::connect(&original)
                .await
                .unwrap()
                .put(&[&witness])
                .await
                .unwrap();
            stop(original).await;
            let before = persisted(&dir, index);
            for strict in ["0", "1"] {
                let mut convert = root.owner(&dir, 0);
                convert
                    .env(FLAG, "1")
                    .env("FORGE_REQUIRE_EXISTING_STORE", strict);
                refused(&root, convert, FORMAT_MISMATCH);
                assert!(!dir.join(MAPPING_INDEX).exists());
                assert_eq!(persisted(&dir, index), before);
            }
            let reopened = owner("1");
            Client::connect(&reopened)
                .await
                .unwrap()
                .read(&[&witness], &[])
                .await
                .unwrap();
            stop(reopened).await;
        }
    })
    .await
    .expect("foreign-format fixture deadline");
}

#[tokio::test]
async fn frontend_never_advertises_unimplemented_mapping_from_its_owner() {
    let root = TestRoot::new().unwrap();
    let owner = start_owner(&root, &root.store("frontend-owner").unwrap(), true, false);
    let caps = capabilities(&owner)
        .await
        .into_inner()
        .cache_capabilities
        .unwrap();
    assert!(
        caps.split_blob_support,
        "the upstream must actually offer mapping"
    );

    let blob = Blob::new(b"ordinary CAS through a single frontend".to_vec());
    Client::connect(&owner)
        .await
        .unwrap()
        .put(&[&blob])
        .await
        .unwrap();
    let mut frontend = command();
    frontend.args(["frontend", &owner.ready.address.port().to_string(), "0"]);
    let frontend = root
        .start(frontend, START)
        .expect("frontend still supports ordinary CAS");
    Client::connect(&frontend)
        .await
        .unwrap()
        .read(&[&blob], &[])
        .await
        .unwrap();
    mapping_refused(&frontend, &blob).await;
    let caps = capabilities(&frontend)
        .await
        .into_inner()
        .cache_capabilities
        .unwrap();
    assert!(
        !caps.split_blob_support,
        "frontend advertised mapping that its own RPC refused"
    );
    assert!(!caps.splice_blob_support);
    stop(frontend).await;
    stop(owner).await;
}

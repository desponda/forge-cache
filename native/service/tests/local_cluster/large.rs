//! The supervised large profile must reclaim no existing store on a profile
//! mismatch. Verify retained bytes with direct pinned reads after strict reopen.
//! cargo test --offline --locked --manifest-path native/service/Cargo.toml --test local_cluster large::supervised_large_store_refuses_a_standard_reopen_and_preserves_pins -- --exact
use super::{
    Launch, PORT_FIXTURE, START, TestRoot, address, api, closed, ready, refused, request, reserve,
    timeout, wire,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Read},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

#[path = "../large_two_ack/protocol.rs"]
mod protocol;

const SIZE: usize = (16 << 20) + 37;
const MAX_OBSERVED_FILE: u64 = 32 << 20;

fn profile(
    launch: &Launch,
    cache: &Path,
    ports: [u16; 4],
    strict: bool,
    scratch: Option<&Path>,
) -> Command {
    let mut command = launch.command(cache, ports, strict);
    command
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env("FORGE_MIRROR_ACKS", "2");
    if !strict {
        command.env("FORGE_LOCAL_CREATE_NEW", "1");
    }
    if let Some(scratch) = scratch {
        command.env("FORGE_CLUSTER_SPOOL_DIR", scratch);
    }
    command
}

fn assert_empty(scratch: &Path) {
    assert!(scratch.read_dir().unwrap().next().is_none(), "{scratch:?}");
}

#[derive(Debug, PartialEq, Eq)]
struct Witness {
    identity: (u64, u64),
    mode: u32,
    modified: (i64, i64),
    changed: (i64, i64),
    length: u64,
    digest: Option<[u8; 32]>,
}

// Compare directory entries, file identity, times and bytes on a stopped,
// disposable fixture. Hash in chunks so refusal checks never load a segment.
fn snapshot(cache: &Path) -> BTreeMap<PathBuf, Witness> {
    let mut paths = vec![PathBuf::new()];
    let mut result = BTreeMap::new();
    let mut frame = [0; 64 << 10];
    while let Some(relative) = paths.pop() {
        assert!(result.len() < 32, "unexpected store tree");
        let path = if relative.as_os_str().is_empty() {
            cache.to_owned()
        } else {
            cache.join(&relative)
        };
        let meta = path.symlink_metadata().unwrap();
        let digest = if meta.is_dir() {
            for entry in path.read_dir().unwrap() {
                paths.push(relative.join(entry.unwrap().file_name()));
                assert!(paths.len() + result.len() <= 32, "unexpected store tree");
            }
            None
        } else {
            assert!(
                meta.is_file() && meta.len() <= MAX_OBSERVED_FILE,
                "{path:?}"
            );
            let mut input = File::open(path).unwrap().take(MAX_OBSERVED_FILE + 1);
            let mut digest = Sha256::new();
            let mut length = 0;
            loop {
                let count = input.read(&mut frame).unwrap();
                if count == 0 {
                    break;
                }
                length += count as u64;
                digest.update(&frame[..count]);
            }
            assert_eq!(length, meta.len());
            Some(digest.finalize().into())
        };
        assert!(
            result
                .insert(
                    relative,
                    Witness {
                        identity: (meta.dev(), meta.ino()),
                        mode: meta.mode(),
                        modified: (meta.mtime(), meta.mtime_nsec()),
                        changed: (meta.ctime(), meta.ctime_nsec()),
                        length: meta.len(),
                        digest,
                    }
                )
                .is_none()
        );
    }
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn supervised_large_store_refuses_a_standard_reopen_and_preserves_pins() {
    let _ports = PORT_FIXTURE.lock().await;
    timeout(Duration::from_secs(150), exercise())
        .await
        .expect("large supervisor acceptance deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let cache = root.path().join("large cache");
    let scratch = root.store("large scratch").unwrap().canonicalize().unwrap();
    let bad_scratch = root.path().join("non-directory scratch");
    fs::write(&bad_scratch, b"unrelated scratch sentinel").unwrap();
    let sentinel = snapshot(&bad_scratch);

    let (held, ports) = reserve();
    let [_, a, b, c] = ports;
    let owners = [a, b, c];
    drop(held);

    let mut invalid = Launch::new(&root, "large-invalid-scratch");
    let diagnostic = refused(root.start(
        profile(&invalid, &cache, ports, false, Some(&bad_scratch)),
        START,
    ));
    assert!(
        diagnostic.contains("spool") || diagnostic.contains("scratch"),
        "{diagnostic}"
    );
    invalid.assert_reaped();
    assert_eq!(
        cache.symlink_metadata().unwrap_err().kind(),
        io::ErrorKind::NotFound,
        "invalid scratch must not create the cache root"
    );
    assert_eq!(snapshot(&bad_scratch), sentinel);
    assert_empty(&scratch);
    ports.into_iter().for_each(closed);

    let mut fresh = Launch::new(&root, "large-fresh");
    let cluster = ready(
        &root,
        profile(&fresh, &cache, ports, false, Some(&scratch)),
        ports,
    );
    let channel = protocol::connect(cluster.ready.address).await;
    let capabilities = api::capabilities_client::CapabilitiesClient::new(channel.clone())
        .get_capabilities(request(api::GetCapabilitiesRequest::default()))
        .await
        .unwrap()
        .into_inner()
        .cache_capabilities
        .unwrap();
    assert_eq!(capabilities.max_cas_blob_size_bytes, (128 << 20) as i64);
    let blob = protocol::Blob::new(69, SIZE);
    let mut client = protocol::client(channel);
    protocol::write(&mut client, &blob).await;
    protocol::status(&mut client, None, &blob, true).await;
    drop(client);
    assert_empty(&scratch);

    let mut pins = Vec::with_capacity(3);
    for port in owners {
        let pin = protocol::owner_pin(protocol::connect(address(port)).await, None).await;
        assert!(!pins.contains(&pin), "owner identities must be distinct");
        pins.push(pin);
    }
    let original_files = super::profile_files(&cache, "index.large.v1.redb");
    fresh.stop(cluster).await;
    ports.into_iter().for_each(closed);

    let before = snapshot(&cache);
    let mut wrong_profile = Launch::new(&root, "standard-over-large-cache");
    let diagnostic = refused(root.start(profile(&wrong_profile, &cache, ports, true, None), START));
    assert!(
        ["profile", "format", "large"]
            .into_iter()
            .any(|word| diagnostic.contains(word)),
        "{diagnostic}"
    );
    wrong_profile.assert_reaped();
    assert_eq!(
        snapshot(&cache),
        before,
        "wrong-profile reopen touched the cache"
    );
    assert_eq!(snapshot(&bad_scratch), sentinel);
    assert_empty(&scratch);
    ports.into_iter().for_each(closed);

    let mut reopen = Launch::new(&root, "large-strict-reopen");
    let cluster = ready(
        &root,
        profile(&reopen, &cache, ports, true, Some(&scratch)),
        ports,
    );
    assert_eq!(
        super::profile_files(&cache, "index.large.v1.redb"),
        original_files
    );
    let mut routed = protocol::client(protocol::connect(cluster.ready.address).await);
    protocol::status(&mut routed, None, &blob, true).await;
    protocol::read(&mut routed, None, &blob).await;
    drop(routed);
    for (port, pin) in owners.into_iter().zip(&pins) {
        let channel = protocol::connect(address(port)).await;
        protocol::owner_pin(channel.clone(), Some(pin)).await;
        let mut direct = protocol::client(channel);
        protocol::status(&mut direct, Some(pin), &blob, true).await;
        protocol::read(&mut direct, Some(pin), &blob).await;
    }
    assert_empty(&scratch);
    reopen.stop(cluster).await;
    ports.into_iter().for_each(closed);
    assert_empty(&scratch);
}

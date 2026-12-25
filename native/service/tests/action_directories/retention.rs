//! Strict reopen restores Tree pins, and replacing one action releases its old pins.

use super::*;
use hyper::Method;
use serde_json::Value;

#[allow(dead_code)]
#[path = "../telemetry/http.rs"]
mod http;

const OLD: &[u8] = b"tree action being replaced";
const KEEP: &[u8] = b"tree action sharing surviving output";

#[derive(Clone, Copy)]
enum Victim {
    Descriptor,
    NestedLeaf,
}

impl Victim {
    fn select<'a>(self, descriptor: &'a Blob, leaf: &'a Blob) -> &'a Blob {
        match self {
            Self::Descriptor => descriptor,
            Self::NestedLeaf => leaf,
        }
    }
}

async fn retaining(
    root: &TestRoot,
    path: &Path,
    capacity: u64,
    existing: bool,
) -> (Service, Client) {
    let mut command = root.owner(path, 0);
    command
        .env("FORGE_DIRECTORY_OUTPUTS", "1")
        .env("FORGE_RETENTION", "fifo")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_MAX_BYTES", capacity.to_string())
        .env("FORGE_MAX_OBJECTS", MAX_OBJECTS.to_string())
        .env("FORGE_MAX_PARTS", MAX_PARTS.to_string());
    if existing {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    let service = root.start(command, OPEN).expect("start retention owner");
    let client = Client::connect(&service).await.unwrap();
    (service, client)
}

async fn pins(service: &Service, expected: &[(&Blob, u64)]) {
    let address = service.ready.inventory.unwrap();
    for (blob, count) in expected {
        let path = format!("/api/ownership?hash={}", blob.digest.hash);
        let reply = http::request(address, Method::GET, &path, &[]).await;
        assert_eq!(reply.status, 200, "{path}: {}", reply.body);
        let row: Value = serde_json::from_str(&reply.body).unwrap();
        assert_eq!(row["dependentActions"], *count, "{path}");
    }
}

fn choose_old(corpus: &Corpus, kept_tree: &Blob, victim_kind: Victim) -> (Blob, Blob) {
    // After reopen the cold FIFO sorts by digest and tries at most four
    // victims. Choose a fixed bounded nonce search so the tail is eligible.
    for nonce in 0..=255u8 {
        let mut bytes = vec![0x5a; corpus.leaf.bytes.len()];
        bytes[0] = nonce;
        let leaf = Blob::new(bytes);
        let tree = corpus.tree(&leaf, |_| {});
        let victim = victim_kind.select(&tree, &leaf);
        let earlier = corpus
            .blobs()
            .into_iter()
            .chain([kept_tree, &tree, &leaf])
            .filter(|blob| blob.digest.hash < victim.digest.hash)
            .count();
        if earlier < 4 {
            return (tree, leaf);
        }
    }
    panic!("no deterministic tail candidate in the first four FIFO entries");
}

async fn exercise_retention(victim_kind: Victim) {
    let root = TestRoot::new().unwrap();
    let path = root.store("owner").unwrap();
    let corpus = Corpus::new();
    let kept_tree = corpus.tree(&corpus.leaf, |_| {});
    let (old_tree, old_leaf) = choose_old(&corpus, &kept_tree, victim_kind);
    let victim = victim_kind.select(&old_tree, &old_leaf);
    let pressure = Blob::new(vec![0xe7; victim.bytes.len()]);
    let old = corpus.result(&old_tree);
    let kept = corpus.result(&kept_tree);
    assert_eq!(old.encoded_len(), kept.encoded_len());
    let old_key = digest(OLD);
    let keep_key = digest(KEEP);
    let blobs: Vec<_> = corpus
        .blobs()
        .into_iter()
        .chain([&kept_tree, &old_tree, &old_leaf])
        .collect();
    let prefix: Vec<_> = blobs
        .iter()
        .copied()
        .filter(|blob| blob.digest != victim.digest)
        .collect();
    let surviving: Vec<_> = prefix.iter().copied().chain([&pressure]).collect();

    let (owner, client) = retaining(&root, &path, MAX_BYTES, false).await;
    client.put(&prefix).await.unwrap();
    client.put(&[victim]).await.unwrap();
    assert_eq!(client.update(&old_key, &old).await.unwrap(), old);
    assert_eq!(client.update(&keep_key, &kept).await.unwrap(), kept);
    stop(owner, client).await;

    // Sum real row lengths and independent payload sizes to fill the byte
    // quota exactly without relying on the envelope's private byte layout.
    let payload = blobs
        .iter()
        .map(|blob| blob.bytes.len() as u64)
        .sum::<u64>();
    assert!(payload < 4096, "interior extents cannot supply a full gap");
    let capacity = {
        let store = Store::open_existing(&path, MAX_BYTES, MAX_OBJECTS, MAX_PARTS).unwrap();
        let [old_bytes, kept_bytes] = [OLD, KEEP].map(|name| {
            store
                .get_action(Sha256::digest(name).into(), name.len() as u64)
                .unwrap()
                .unwrap()
                .len() as u64
        });
        assert_eq!(
            old_bytes, kept_bytes,
            "replacement must leave no append headroom"
        );
        let capacity = payload + old_bytes + kept_bytes;
        assert_eq!(
            store.inventory_summary().unwrap().bytes_quota.used,
            capacity
        );
        capacity
    };

    let (owner, client) = retaining(&root, &path, capacity, true).await;
    pins(
        &owner,
        &[
            (&old_tree, 1),
            (&old_leaf, 1),
            (&kept_tree, 1),
            (&corpus.leaf, 1),
            (&corpus.manifest, 2),
            (&corpus.output, 2),
            (&corpus.stdout, 2),
            (&corpus.stderr, 2),
        ],
    )
    .await;
    expect_code(client.write(&pressure).await, Code::ResourceExhausted).unwrap();
    assert_eq!(client.action(&old_key).await.unwrap(), old);
    assert_eq!(client.action(&keep_key).await.unwrap(), kept);
    client.verify(&blobs, &[&pressure]).await.unwrap();
    stop(owner, client).await;

    // Rebuild the cold FIFO after the refusal rotated candidates. Test the
    // release of the prior pins in this running owner before any reopen.
    let (owner, client) = retaining(&root, &path, capacity, true).await;
    assert_eq!(client.update(&old_key, &kept).await.unwrap(), kept);
    pins(
        &owner,
        &[
            (&old_tree, 0),
            (&old_leaf, 0),
            (&kept_tree, 2),
            (&corpus.leaf, 2),
            (&corpus.manifest, 2),
            (&corpus.output, 2),
            (&corpus.stdout, 2),
            (&corpus.stderr, 2),
        ],
    )
    .await;
    assert_eq!(
        client.write(&pressure).await.unwrap(),
        pressure.digest.size_bytes
    );
    client.verify(&surviving, &[victim]).await.unwrap();
    assert_eq!(client.action(&old_key).await.unwrap(), kept);
    assert_eq!(client.action(&keep_key).await.unwrap(), kept);
    stop(owner, client).await;

    let (owner, client) = retaining(&root, &path, capacity, true).await;
    client.verify(&surviving, &[victim]).await.unwrap();
    pins(
        &owner,
        &[(&kept_tree, 2), (&corpus.leaf, 2), (&corpus.manifest, 2)],
    )
    .await;
    assert_eq!(client.action(&old_key).await.unwrap(), kept);
    assert_eq!(client.action(&keep_key).await.unwrap(), kept);
    stop(owner, client).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retaining_reopen_pins_tree_descriptor_until_action_replacement() {
    exercise_retention(Victim::Descriptor).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retaining_reopen_pins_nested_leaf_until_action_replacement() {
    exercise_retention(Victim::NestedLeaf).await;
}

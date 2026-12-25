//! Cross-shard Tree action closure on a real local authority and two triples.
use super::*;

#[path = "cluster/mirror_damage.rs"]
mod mirror_damage;
#[path = "cluster/repair_lifecycle.rs"]
mod repair_lifecycle;

const DESCRIPTOR_GROUP: usize = 0;
const LEAF_GROUP: usize = 1;
const COPIES: usize = 3;
const OWNERS: usize = 2 * COPIES;

fn initial_group(blob: &Blob) -> usize {
    // For two initial groups the low bit of the little-endian digest prefix
    // selects the group. Direct reads below also check the actual placement.
    usize::from(u8::from_str_radix(&blob.digest.hash[..2], 16).unwrap() & 1)
}

fn spanning_tree(corpus: &Corpus, label: &str) -> (Blob, Blob) {
    for nonce in 0..128 {
        let leaf = Blob::new(format!("directory cluster fixture {label} {nonce}").into_bytes());
        if initial_group(&leaf) == LEAF_GROUP {
            let tree = corpus.tree(&leaf, |_| {});
            if initial_group(&tree) == DESCRIPTOR_GROUP {
                return (tree, leaf);
            }
        }
    }
    panic!("could not create a cross-shard Tree for {label}");
}

fn start_owner(root: &TestRoot, path: &Path, port: u16, existing: bool) -> Service {
    let mut command = root.owner(path, port);
    if existing {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, OPEN).expect("cluster owner startup")
}

async fn router(
    root: &TestRoot,
    path: &Path,
    port: u16,
    groups: &[[u16; COPIES]; 2],
    existing: bool,
) -> (Service, Client) {
    let mut command = root.router(path, port, groups);
    command
        .env("FORGE_DIRECTORY_OUTPUTS", "1")
        .env("FORGE_MIRROR_ACKS", "3");
    if existing {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    let service = root
        .start(command, OPEN)
        .expect("Tree fixture router startup");
    let client = Client::connect(&service)
        .await
        .expect("Tree fixture router connection");
    (service, client)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_shard_tree_action_reopens_with_one_leaf_owner_down() {
    let root = TestRoot::new().unwrap();
    let action_dir = root.store("tree-authority").unwrap();
    let paths = std::array::from_fn::<_, OWNERS, _>(|slot| {
        root.store(&format!("tree-owner-{slot}")).unwrap()
    });
    let owners = paths
        .each_ref()
        .map(|path| start_owner(&root, path, 0, false));
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let [a, b, c, d, e, f] = ports;
    let groups = [[a, b, c], [d, e, f]];
    let (authority, client) = router(&root, &action_dir, 0, &groups, false).await;
    let router_port = authority.ready.address.port();

    let corpus = Corpus::new();
    let (tree, leaf) = spanning_tree(&corpus, "complete");
    let (incomplete_tree, missing_leaf) = spanning_tree(&corpus, "unseeded");
    let valid = corpus.result(&tree);
    let incomplete = corpus.result(&incomplete_tree);
    let key = digest(b"cross-shard directory action");
    let rejected_key = digest(b"fresh action with a missing cross-shard file");
    // The corpus's default leaf is replaced by the cross-shard fixture leaf.
    let mut blobs = vec![
        &corpus.manifest,
        &corpus.output,
        &corpus.stdout,
        &corpus.stderr,
        &tree,
        &leaf,
        &incomplete_tree,
    ];
    client.put(&blobs).await.unwrap();
    client.verify(&blobs, &[&missing_leaf]).await.unwrap();
    assert_eq!(client.update(&key, &valid).await.unwrap(), valid);
    assert_eq!(client.action(&key).await.unwrap(), valid);

    for rejected in [&rejected_key, &key] {
        expect_code(
            client.update(rejected, &incomplete).await,
            Code::FailedPrecondition,
        )
        .expect("the descriptor exists and all owners are online, but the nested file is absent");
    }
    // Resolve the rejected closure so later reads can expose any hidden row
    // or replacement that was written despite the refusal.
    client.put(&[&missing_leaf]).await.unwrap();
    blobs.push(&missing_leaf);
    expect_code(client.action(&rejected_key).await, Code::NotFound).unwrap();
    assert_eq!(client.action(&key).await.unwrap(), valid);
    stop(authority, client).await;

    for (slot, service) in owners.into_iter().enumerate() {
        let client = Client::connect(&service).await.unwrap();
        let (present, absent): (Vec<_>, Vec<_>) = blobs
            .iter()
            .copied()
            .partition(|blob| initial_group(blob) == slot / COPIES);
        client
            .verify(&present, &absent)
            .await
            .expect("exact group placement on each replica");
        stop(service, client).await;
    }

    // Reopen the same five owner volumes and the same pinned authority.
    // Leave the first member of the leaf triple stopped throughout the read.
    let up: Vec<_> = paths
        .iter()
        .zip(ports)
        .enumerate()
        .filter(|&(slot, _)| slot != LEAF_GROUP * COPIES)
        .map(|(_, (path, port))| start_owner(&root, path, port, true))
        .collect();
    let (reopened, client) = router(&root, &action_dir, router_port, &groups, true).await;
    assert_eq!(client.action(&key).await.unwrap(), valid);
    expect_code(client.action(&rejected_key).await, Code::NotFound).unwrap();
    // FindMissingBlobs uses strict owner acknowledgements. Use payload reads
    // here to assert the bytes served through the degraded read path.
    client.read(&[&tree, &leaf], &[]).await.unwrap();
    stop(reopened, client).await;
    drop(up);
}

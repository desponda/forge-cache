//! Exercise two-copy closure publication and one-copy lookup against a
//! real authority while a pinned replica is down and another is damaged.
use super::*;
use std::{fs, os::unix::fs::FileExt as _};

const OWNER_LIMITS: [u64; 3] = [16 << 20, 1024, 4096];

async fn authority(
    root: &TestRoot,
    path: &Path,
    ports: [u16; 3],
    existing: bool,
) -> (Service, Client) {
    let mut command = root.router(path, 0, &[ports]);
    command
        .env("FORGE_DIRECTORY_OUTPUTS", "1")
        .env("FORGE_MIRROR_ACKS", "2");
    if existing {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    let service = root.start(command, OPEN).unwrap();
    let client = Client::connect(&service).await.unwrap();
    (service, client)
}

fn offline_store(path: &Path) -> Store {
    Store::open_existing(path, OWNER_LIMITS[0], OWNER_LIMITS[1], OWNER_LIMITS[2]).unwrap()
}

fn write_byte(path: &Path, offset: usize, byte: u8) {
    let file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.write_all_at(&[byte], offset as u64).unwrap();
    file.sync_data().unwrap();
}

fn corrupt_leaf(path: &Path, leaf: &Blob) -> (usize, u8) {
    let original = fs::read(path).unwrap();
    let found: Vec<_> = original
        .windows(leaf.bytes.len())
        .enumerate()
        .filter_map(|(offset, span)| (span == leaf.bytes.as_slice()).then_some(offset))
        .collect();
    let &[start] = found.as_slice() else {
        panic!("expected exactly one physical copy of the unique leaf: {found:?}");
    };
    let offset = start + leaf.bytes.len() - 1;
    write_byte(path, offset, original[offset] ^ 1);
    (offset, original[offset])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tree_lookup_and_two_ack_publication_disagree_on_damaged_mirror() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let root = TestRoot::new().unwrap();
        let actions = root.store("tree-actions").unwrap();
        let paths = ["healthy", "damaged", "stopped"].map(|name| root.store(name).unwrap());
        let owners = paths
            .each_ref()
            .map(|path| start_owner(&root, path, 0, false));
        let ports = owners.each_ref().map(|owner| owner.ready.address.port());
        let [healthy, damaged, stopped] = owners;
        let corpus = Corpus::new();
        let leaf = Blob::new(b"unique nested output to corrupt on one pinned mirror".to_vec());
        let tree = corpus.tree(&leaf, |_| {});
        let neighbor_tree = corpus.tree(&corpus.leaf, |_| {});
        let valid = corpus.result(&tree);
        let neighbor = corpus.result(&neighbor_tree);
        let mut replacement = valid.clone();
        replacement.output_directories[0].path = "replacement/tree".into();
        let key = digest(b"acknowledged Tree under replica damage");
        let neighbor_key = digest(b"independent intact Tree");
        let rejected = digest(b"fresh Tree key refused by one corrupt replica");
        let blobs: Vec<_> = corpus
            .blobs()
            .into_iter()
            .chain([&leaf, &tree, &neighbor_tree])
            .collect();

        let (router, client) = authority(&root, &actions, ports, false).await;
        client.put(&blobs).await.unwrap();
        assert_eq!(client.update(&key, &valid).await.unwrap(), valid);
        assert_eq!(client.action(&key).await.unwrap(), valid);
        assert_eq!(
            client.update(&neighbor_key, &neighbor).await.unwrap(),
            neighbor
        );
        stop(router, client).await;

        // Verify every source has the exact payload before introducing loss.
        for owner in [&healthy, &damaged, &stopped] {
            Client::connect(owner)
                .await
                .unwrap()
                .verify(&blobs, &[])
                .await
                .unwrap();
        }
        for owner in [damaged, stopped] {
            let direct = Client::connect(&owner).await.unwrap();
            stop(owner, direct).await;
        }
        let payload = paths[1].join("payload.v1.seg");
        let (offset, byte) = corrupt_leaf(&payload, &leaf);
        assert_eq!(
            offline_store(&paths[1])
                .get(Sha256::digest(&leaf.bytes).into(), leaf.bytes.len() as u64)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidData
        );
        let damaged = start_owner(&root, &paths[1], ports[1], true);
        let direct = Client::connect(&damaged).await.unwrap();
        direct.read(&[&tree], &[]).await.unwrap();
        drop(direct);

        let (router, client) = authority(&root, &actions, ports, true).await;
        assert_eq!(client.action(&key).await.unwrap(), valid);
        client.read(&[&tree, &leaf], &[]).await.unwrap();
        expect_code(client.update(&rejected, &replacement).await, Code::DataLoss).unwrap();
        expect_code(client.update(&key, &replacement).await, Code::DataLoss).unwrap();
        stop(router, client).await;
        assert!(
            offline_store(&actions)
                .pending_repairs(None)
                .unwrap()
                .is_empty()
        );

        let direct = Client::connect(&healthy).await.unwrap();
        stop(healthy, direct).await;
        {
            let mut owner = offline_store(&paths[0]);
            let (removed_actions, _) = owner
                .evict(Sha256::digest(&leaf.bytes).into(), |_| {
                    panic!("CAS owner has no actions")
                })
                .unwrap()
                .expect("remove only the last verified live leaf");
            assert_eq!(removed_actions, 0);
        }
        let healthy = start_owner(&root, &paths[0], ports[0], true);
        let direct = Client::connect(&healthy).await.unwrap();
        direct.verify(&[&tree], &[&leaf]).await.unwrap();
        drop(direct);

        // Use a fresh authority to avoid relying on reconnect timing or on
        // the old authority's preferred replica and cooldown history.
        let (router, client) = authority(&root, &actions, ports, true).await;
        expect_code(client.action(&key).await, Code::DataLoss).unwrap();
        assert_eq!(client.action(&neighbor_key).await.unwrap(), neighbor);
        expect_code(client.action(&rejected).await, Code::NotFound).unwrap();
        stop(router, client).await;

        let direct = Client::connect(&damaged).await.unwrap();
        stop(damaged, direct).await;
        write_byte(&payload, offset, byte);
        let damaged = start_owner(&root, &paths[1], ports[1], true);
        let stopped = start_owner(&root, &paths[2], ports[2], true);
        Client::connect(&healthy)
            .await
            .unwrap()
            .put(&[&leaf])
            .await
            .unwrap();
        for owner in [&healthy, &damaged, &stopped] {
            Client::connect(owner)
                .await
                .unwrap()
                .verify(&blobs, &[])
                .await
                .unwrap();
        }

        let (router, client) = authority(&root, &actions, ports, true).await;
        assert_eq!(
            client.action(&key).await.unwrap(),
            valid,
            "refused replacement must leave the old result"
        );
        assert_eq!(client.action(&neighbor_key).await.unwrap(), neighbor);
        expect_code(client.action(&rejected).await, Code::NotFound).unwrap();
        assert_eq!(
            client.update(&rejected, &replacement).await.unwrap(),
            replacement
        );
        assert_eq!(client.action(&rejected).await.unwrap(), replacement);
        stop(router, client).await;
        assert!(
            offline_store(&actions)
                .pending_repairs(None)
                .unwrap()
                .is_empty()
        );
        for owner in [healthy, damaged, stopped] {
            let direct = Client::connect(&owner).await.unwrap();
            stop(owner, direct).await;
        }
    })
    .await
    .expect("Tree replica damage fixture deadline");
}

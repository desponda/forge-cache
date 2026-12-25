//! Two-copy publication must leave enough durable debt to restore a dual
//! Tree closure, including separately addressable Directory records.
use super::*;
use serde_json::{Value, json};
use std::{
    fs,
    io::{Read as _, pipe},
    process::Command,
};
use tokio::time::{sleep, timeout};

const REPAIR: Duration = Duration::from_secs(25);

struct ClosureFixture {
    leaf: Blob,
    child: Blob,
    root: Blob,
    tree: Blob,
}

impl ClosureFixture {
    fn new() -> Self {
        let leaf = Blob::new(b"fresh nested artifact written during the outage".to_vec());
        let child = Directory {
            files: vec![FileNode {
                name: "artifact.o".into(),
                digest: Some(leaf.digest.clone()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let root = Directory {
            directories: vec![DirectoryNode {
                name: "subdir".into(),
                digest: Some(digest(&child.encode_to_vec())),
            }],
            ..Default::default()
        };
        let child_blob = Blob::new(child.encode_to_vec());
        let root_blob = Blob::new(root.encode_to_vec());
        let tree = Blob::new(
            Tree {
                root: Some(root),
                children: vec![child],
            }
            .encode_to_vec(),
        );
        Self {
            leaf,
            child: child_blob,
            root: root_blob,
            tree,
        }
    }

    fn all(&self) -> [&Blob; 4] {
        [&self.leaf, &self.child, &self.root, &self.tree]
    }

    fn result(&self) -> ActionResult {
        ActionResult {
            output_directories: vec![OutputDirectory {
                path: "outputs".into(),
                tree_digest: Some(self.tree.digest.clone()),
                root_directory_digest: Some(self.root.digest.clone()),
                is_topologically_sorted: true,
            }],
            ..Default::default()
        }
    }
}

async fn start_router(
    root: &TestRoot,
    path: &Path,
    port: u16,
    peers: [u16; 3],
) -> (Service, Client) {
    let mut command = root.router(path, port, &[peers]);
    command
        .env("FORGE_DIRECTORY_OUTPUTS", "1")
        .env("FORGE_MIRROR_ACKS", "2");
    if port != 0 {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    let service = root.start(command, OPEN).unwrap();
    let client = Client::connect(&service).await.unwrap();
    (service, client)
}

async fn report(root: &TestRoot, path: &Path) -> Option<Value> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().arg("repair-status").arg(path);
    let (reader, writer) = pipe().unwrap();
    let receipt = root.start_report(command, writer).unwrap();
    let exit = tokio::task::spawn_blocking(move || receipt.wait(CLOSE))
        .await
        .unwrap()
        .unwrap();
    if !exit.status.success() {
        assert_eq!(exit.status.code(), Some(1), "{exit:?}");
        assert!(
            exit.stderr.contains("repair status busy")
                || exit.stderr.contains("action store busy or unavailable"),
            "unexpected repair-status failure: {exit:?}"
        );
        return None;
    }
    assert!(exit.stderr.is_empty(), "{exit:?}");
    let mut body = Vec::new();
    reader.take(4097).read_to_end(&mut body).unwrap();
    assert!(body.len() <= 4096, "oversized repair-status report");
    Some(serde_json::from_slice(&body).unwrap())
}

async fn expect_debt(root: &TestRoot, path: &Path, count: u64, bytes: u64) {
    timeout(REPAIR, async {
        loop {
            if let Some(report) = report(root, path).await {
                assert_eq!(report["version"], 1);
                assert_eq!(report["generation"], "1");
                let current = report["entries"].as_u64().unwrap();
                assert!(current <= 4, "{report}");
                if current == count {
                    assert_eq!(report["logical_bytes"], bytes, "{report}");
                    assert_eq!(
                        report["groups"],
                        json!([{
                            "group": 0, "entries": count, "logical_bytes": bytes,
                        }])
                    );
                    return;
                }
                // During the outage the single leaf ticket cannot disappear.
                // During recovery only the declining live count is polled.
                assert_eq!(
                    count, 0,
                    "unexpected debt while an owner is stopped: {report}"
                );
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("wait for generation-fenced Tree repair debt");
}

fn offline(path: &Path) -> Store {
    Store::open_existing(path, 16 << 20, 1024, 4096).unwrap()
}

fn durable_debt(path: &Path, members: &[u8], expected: &[&Blob]) {
    assert_eq!(fs::read(path.join("members.v1")).unwrap(), members);
    let store = offline(path);
    assert_eq!(
        store.placement_receipt().unwrap(),
        Some((1, Sha256::digest(members).into()))
    );
    let mut entries: Vec<([u8; 32], u64)> = expected
        .iter()
        .map(|blob| (Sha256::digest(&blob.bytes).into(), blob.bytes.len() as u64))
        .collect();
    entries.sort_unstable();
    assert_eq!(store.pending_repairs(None).unwrap(), entries);
    assert_eq!(store.inventory_summary().unwrap().actions, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn degraded_dual_tree_publication_repairs_a_complete_standalone_closure() {
    timeout(Duration::from_secs(70), async {
        let root = TestRoot::new().unwrap();
        let actions = root.store("tree-repair-actions").unwrap();
        let paths = ["source-a", "source-b", "missing"].map(|name| root.store(name).unwrap());
        let owners = paths
            .each_ref()
            .map(|path| start_owner(&root, path, 0, false));
        let ports = owners.each_ref().map(|owner| owner.ready.address.port());
        let [a, b, missing] = owners;
        let (router, client) = start_router(&root, &actions, 0, ports).await;
        let router_port = router.ready.address.port();
        let members = fs::read(actions.join("members.v1")).unwrap();
        let control = Client::connect(&missing).await.unwrap();
        stop(missing, control).await;
        let fixture = ClosureFixture::new();
        let result = fixture.result();
        let key = digest(b"new dual Tree published on two copies");

        client.put(&[&fixture.leaf]).await.unwrap();
        let sources = [
            Client::connect(&a).await.unwrap(),
            Client::connect(&b).await.unwrap(),
        ];
        // Seed the descriptor and root directly on the two surviving owner
        // stores. This bypasses router CAS debt recording for those keys.
        for direct in &sources {
            direct.put(&[&fixture.tree, &fixture.root]).await.unwrap();
            direct
                .verify(
                    &[&fixture.leaf, &fixture.tree, &fixture.root],
                    &[&fixture.child],
                )
                .await
                .unwrap();
        }
        expect_code(client.update(&key, &result).await, Code::FailedPrecondition)
            .expect("a separately addressable child is required even when embedded in the Tree");
        expect_code(client.action(&key).await, Code::NotFound).unwrap();
        expect_debt(&root, &actions, 1, fixture.leaf.bytes.len() as u64).await;
        for direct in &sources {
            direct.put(&[&fixture.child]).await.unwrap();
            direct.verify(&fixture.all(), &[]).await.unwrap();
        }
        drop(sources);
        assert_eq!(client.update(&key, &result).await.unwrap(), result);
        assert_eq!(client.action(&key).await.unwrap(), result);
        stop(router, client).await;
        // Publication must add the three missing metadata tickets and
        // retain exactly one ticket for the leaf acknowledged earlier.
        durable_debt(&actions, &members, &fixture.all());
        {
            let store = offline(&paths[2]);
            for blob in fixture.all() {
                assert_eq!(
                    store
                        .get(Sha256::digest(&blob.bytes).into(), blob.bytes.len() as u64)
                        .unwrap(),
                    None
                );
            }
        }

        let (router, client) = start_router(&root, &actions, router_port, ports).await;
        assert_eq!(client.action(&key).await.unwrap(), result);
        let repaired = start_owner(&root, &paths[2], ports[2], true);
        expect_debt(&root, &actions, 0, 0).await;
        let direct = Client::connect(&repaired).await.unwrap();
        direct.verify(&fixture.all(), &[]).await.unwrap();
        drop(direct);
        stop(router, client).await;
        durable_debt(&actions, &members, &[]);

        for owner in [a, b, repaired] {
            let direct = Client::connect(&owner).await.unwrap();
            stop(owner, direct).await;
        }
        // Reopen only the repaired owner. The authority must now get every
        // closure member from it, without the sources or a prior RAM hit.
        let repaired = start_owner(&root, &paths[2], ports[2], true);
        let direct = Client::connect(&repaired).await.unwrap();
        direct.verify(&fixture.all(), &[]).await.unwrap();
        let (router, client) = start_router(&root, &actions, router_port, ports).await;
        assert_eq!(client.action(&key).await.unwrap(), result);
        client.read(&fixture.all(), &[]).await.unwrap();
        stop(router, client).await;
        stop(repaired, direct).await;
        durable_debt(&actions, &members, &[]);
    })
    .await
    .expect("two-copy Tree repair lifecycle deadline");
}

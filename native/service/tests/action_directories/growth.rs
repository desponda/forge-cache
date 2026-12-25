//! Follow one directory action through a weighted append and cold restart.

use super::*;
use std::process::Command;

#[allow(dead_code)]
#[path = "../../examples/prefill-load/oracle.rs"]
mod oracle;

const WEIGHT: u16 = 2;
const GROWTH: Duration = Duration::from_secs(30);

fn hash(blob: &Blob) -> [u8; 32] {
    Sha256::digest(&blob.bytes).into()
}

fn fixture(placement: &oracle::Placement) -> (Corpus, Blob) {
    let staying = |label| {
        (0..128)
            .map(|nonce| Blob::new(format!("tree growth {label} {nonce}").into_bytes()))
            .find(|blob| placement.route(&hash(blob)) == 0)
            .expect("fixture object assigned to the original group")
    };
    let mut corpus = Corpus {
        manifest: staying("manifest"),
        output: staying("sidecar"),
        stdout: staying("stdout"),
        stderr: staying("stderr"),
        ..Corpus::new()
    };
    for nonce in 0..128 {
        let leaf = Blob::new(format!("tree growth nested artifact {nonce}").into_bytes());
        let tree = corpus.tree(&leaf, |_| {});
        if [hash(&leaf), hash(&tree)]
            .iter()
            .all(|key| placement.route(key) == 1)
        {
            corpus.leaf = leaf;
            return (corpus, tree);
        }
    }
    panic!("fixture leaf and Tree must both move to the new group");
}

fn start_owner(root: &TestRoot, path: &Path, port: u16) -> Service {
    let mut command = root.owner(path, port);
    command
        .env("FORGE_MAX_BYTES", MAX_BYTES.to_string())
        .env("FORGE_MAX_OBJECTS", MAX_OBJECTS.to_string())
        .env("FORGE_MAX_PARTS", MAX_PARTS.to_string())
        .env("FORGE_PREFILL_SOURCE", "1");
    if port != 0 {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    let service = root.start(command, OPEN).expect("start pinned CAS owner");
    if port != 0 {
        assert_eq!(service.ready.address.port(), port);
    }
    service
}

fn cli(root: &TestRoot, operation: &str, path: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .current_dir(root.path())
        .arg(operation)
        .arg(path);
    command
}

async fn report(root: &TestRoot, command: Command, limit: Duration) -> String {
    use std::io::Read as _;
    let (reader, writer) = std::io::pipe().unwrap();
    let report = root.start_report(command, writer).unwrap();
    tokio::task::spawn_blocking(move || {
        let exit = report.wait(limit).expect("growth fixture CLI deadline");
        assert!(exit.status.success(), "{exit:?}");
        let mut output = String::new();
        reader.take(4097).read_to_string(&mut output).unwrap();
        assert!(output.len() <= 4096);
        output
    })
    .await
    .unwrap()
}

async fn verify_owner(service: &Service, present: &[&Blob], absent: &[&Blob]) {
    Client::connect(service)
        .await
        .unwrap()
        .verify(present, absent)
        .await
        .unwrap_or_else(|error| panic!("owner {}: {error}", service.ready.address));
}

async fn stop_owners(owners: impl IntoIterator<Item = Service> + Send + 'static) {
    tokio::task::spawn_blocking(move || {
        for mut owner in owners {
            let exit = owner.terminate(CLOSE).expect("stop CAS owner");
            assert!(exit.status.success(), "{exit:?}");
        }
    })
    .await
    .unwrap();
}

fn retire_old_copies(path: &Path, moved: &[&Blob]) {
    let mut store = Store::open_existing(path, MAX_BYTES, MAX_OBJECTS, MAX_PARTS)
        .expect("open stopped source store");
    store
        .enable_ownership_with_actions(|_| panic!("source CAS has no action rows"))
        .expect("audit source CAS before removing historical rows");
    for blob in moved {
        let key = hash(blob);
        let size = blob.bytes.len() as u64;
        assert_eq!(
            store.get(key, size).unwrap().as_deref(),
            Some(blob.bytes.as_slice()),
            "source held exactly the historical copy before retirement"
        );
        assert!(store.remove_dedicated_cas(key).unwrap());
        assert!(store.get(key, size).unwrap().is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tree_action_survives_live_growth_and_cold_source_outage() {
    let initial = oracle::Placement::initial(1).unwrap();
    let expanded = initial.append(WEIGHT).unwrap();
    let (corpus, tree) = fixture(&expanded);
    let stayed = [
        &corpus.manifest,
        &corpus.output,
        &corpus.stdout,
        &corpus.stderr,
    ];
    let moved = [&corpus.leaf, &tree];
    let all = [&stayed[..], &moved[..]].concat();
    assert!(all.iter().all(|blob| initial.route(&hash(blob)) == 0));
    let expected = corpus.result(&tree);
    let action = digest(b"weighted append with a nested directory action");

    let root = TestRoot::new().unwrap();
    let action_dir = root.store("tree-growth-authority").unwrap();
    let source_paths = std::array::from_fn::<_, 3, _>(|slot| {
        root.store(&format!("tree-growth-source-{slot}")).unwrap()
    });
    let target_paths = std::array::from_fn::<_, 3, _>(|slot| {
        root.store(&format!("tree-growth-target-{slot}")).unwrap()
    });
    let source = source_paths
        .each_ref()
        .map(|path| start_owner(&root, path, 0));
    let target = target_paths
        .each_ref()
        .map(|path| start_owner(&root, path, 0));
    let source_ports = source.each_ref().map(|owner| owner.ready.address.port());
    let target_ports = target.each_ref().map(|owner| owner.ready.address.port());
    let mut command = root.router(&action_dir, 0, &[source_ports]);
    command
        .env("FORGE_DIRECTORY_OUTPUTS", "1")
        .env("FORGE_MIRROR_ACKS", "3");
    let authority = root
        .start(command, OPEN)
        .expect("start generation 1 authority");
    let router_port = authority.ready.address.port();
    let client = Client::connect(&authority).await.unwrap();

    client.put(&all).await.unwrap();
    client.verify(&all, &[]).await.unwrap();
    assert_eq!(client.update(&action, &expected).await.unwrap(), expected);
    assert_eq!(client.action(&action).await.unwrap(), expected);
    for owner in &target {
        verify_owner(owner, &[], &all).await;
    }

    let [a, b, c] = target_ports;
    let mut grow = cli(&root, "grow-live", &action_dir);
    grow.args(["1", &WEIGHT.to_string(), &format!("{a},{b},{c}")]);
    let bytes = corpus.leaf.bytes.len() + tree.bytes.len();
    assert_eq!(
        report(&root, grow, GROWTH).await,
        format!("generation=2 scanned=6 moved=2 bytes={bytes} writes=6 actions=1\n")
    );
    let [a, b, c] = source_ports;
    let [d, e, f] = target_ports;
    let buckets = expanded.bucket_counts();
    assert_eq!(
        report(&root, cli(&root, "inspect-cluster", &action_dir), OPEN).await,
        format!(
            "generation=2\ngroup=0 ports={a},{b},{c} weight=1 buckets={}\n\
             group=1 ports={d},{e},{f} weight={WEIGHT} buckets={}\n",
            buckets[0], buckets[1]
        )
    );

    // The same channel must continue serving the complete action across publication.
    assert_eq!(client.action(&action).await.unwrap(), expected);
    client.verify(&all, &[]).await.unwrap();
    for owner in &target {
        verify_owner(owner, &moved, &stayed).await;
    }
    stop(authority, client).await;
    stop_owners(source.into_iter().chain(target)).await;

    // A stale route must fail even though two source owners will come back.
    // Retire historical rows on all three disposable source volumes offline.
    for path in &source_paths {
        retire_old_copies(path, &moved);
    }
    let source = [1, 2].map(|slot| start_owner(&root, &source_paths[slot], source_ports[slot]));
    let target = std::array::from_fn::<_, 3, _>(|slot| {
        start_owner(&root, &target_paths[slot], target_ports[slot])
    });
    let mut command = cli(&root, "cluster-current", &action_dir);
    command
        .arg(router_port.to_string())
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1");
    let reopened = root
        .start(command, OPEN)
        .expect("reopen generation 2 authority");
    assert_eq!(reopened.ready.address.port(), router_port);
    let client = Client::connect(&reopened).await.unwrap();
    assert_eq!(client.action(&action).await.unwrap(), expected);
    // Strict FindMissingBlobs can require all original owners during an outage.
    client.read(&all, &[]).await.unwrap();
    stop(reopened, client).await;

    for owner in &source {
        verify_owner(owner, &stayed, &moved).await;
    }
    for owner in &target {
        verify_owner(owner, &moved, &stayed).await;
    }
    stop_owners(source.into_iter().chain(target)).await;
}

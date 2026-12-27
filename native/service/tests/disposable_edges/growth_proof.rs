//! Owner-local action proofs follow the live CAS placement and its one
//! allowed read fallback. All owners and action shards are real processes.
use super::{
    Blob, Client, Code, START, Service, TestRoot, action_result, digest, prepare, restart_ports,
    setup, stop, timeout,
};
use serde_json::Value;
use std::{
    fs::OpenOptions, io::Read, os::unix::fs::FileExt, path::Path, process::Command, time::Duration,
};
fn command(verb: &str, path: &Path) -> Command {
    let mut command = super::command();
    command.arg(verb).arg(path);
    command
}

fn owner(root: &TestRoot, path: &Path, port: u16, verify: bool) -> Service {
    let mut command = root.owner(path, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_PREFILL_SOURCE", "1")
        .env("FORGE_LOCAL_VERIFY", if verify { "1" } else { "0" });
    root.start(command, START).expect("strict CAS owner")
}

fn edge(root: &TestRoot, map: &Path, state: &Path) -> Service {
    let mut command = command("disposable-live-edge", map);
    command.arg(state).arg("0").env("FORGE_LOCAL_VERIFY", "1");
    root.start(command, START)
        .expect("proof-enabled growth edge")
}

fn corrupt(path: &Path, blob: &Blob) {
    let mut segment = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path.join("payload.v1.seg"))
        .expect("stopped candidate segment");
    assert_eq!(segment.metadata().unwrap().len(), blob.data.len() as u64);
    let mut bytes = vec![0; blob.data.len()];
    segment.read_exact(&mut bytes).unwrap();
    assert_eq!(
        bytes, blob.data,
        "one exact candidate payload before corruption"
    );
    segment.write_all_at(&[bytes[0] ^ 1], 0).unwrap();
    segment.sync_all().unwrap();
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let [source_dir, candidate_dir, ac_a_dir, ac_b_dir] =
        ["source", "candidate", "ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let [source_pin, candidate_pin, ac_a_pin, ac_b_pin] =
        [&source_dir, &candidate_dir, &ac_a_dir, &ac_b_dir].map(|dir| prepare(dir));
    let [source_sock, candidate_sock, ac_a_sock, ac_b_sock] = restart_ports::reserve().unwrap();
    let [source_port, candidate_port, ac_a_port, ac_b_port] =
        [&source_sock, &candidate_sock, &ac_a_sock, &ac_b_sock]
            .map(|sock| sock.local_addr().unwrap().port());

    let map = root.path().join("layout");
    let state = root.path().join("growth");
    setup(
        command("disposable-layout", &map)
            .arg(format!("{source_port}={source_pin}"))
            .arg(format!("{ac_a_port}={ac_a_pin},{ac_b_port}={ac_b_pin}")),
    );
    for (port, dir) in [(ac_a_port, &ac_a_dir), (ac_b_port, &ac_b_dir)] {
        setup(
            command("disposable-bind", &map)
                .arg(port.to_string())
                .arg(dir),
        );
    }
    let action_shards = [(ac_a_sock, &ac_a_dir), (ac_b_sock, &ac_b_dir)].map(|(sock, dir)| {
        let mut cmd = command("disposable-actions", &map);
        cmd.arg(restart_ports::release(sock).to_string()).arg(dir);
        root.start(cmd, START).expect("bound action shard")
    });
    let source = owner(
        &root,
        &source_dir,
        restart_ports::release(source_sock),
        true,
    );
    let candidate = owner(
        &root,
        &candidate_dir,
        restart_ports::release(candidate_sock),
        false,
    );
    setup(command("disposable-live-init", &map).arg(&state));

    // Independent placement witnesses already used by the active loss
    // fixture. Buckets 40143 and 1518 both move in an equal 1 -> 2 append.
    let old = Blob::new(b"growth old moved 0");
    let new = Blob::new(b"growth new only 0");
    let old_key = digest(b"owner proof of old placement");
    let new_key = digest(b"owner proof of new placement");
    let old_action = action_result(&[&old], None);
    let new_action = action_result(&[&new], None);
    let serving = edge(&root, &map, &state);
    let client = Client::new(&serving);
    client.put(&[&old]).await;
    assert_eq!(
        client.update(&old_key, &old_action).await.unwrap(),
        old_action
    );

    let prepared: Value = serde_json::from_str(&setup(
        command("disposable-live-prepare", &map)
            .arg(&state)
            .arg(format!("{candidate_port}={candidate_pin}")),
    ))
    .unwrap();
    assert_eq!(prepared["phase"], "prepared");
    assert_eq!(prepared["moved_buckets"], 32768);
    let stage = prepared["stage_sha256"].as_str().unwrap();

    // This file exists only on the candidate. Publication streams it from
    // there, but lookup must use Verify even on the secondary route.
    Client::new(&candidate).put(&[&new]).await;
    Client::new(&source).missing(&[&old, &new], &[&new]).await;
    Client::new(&candidate)
        .missing(&[&old, &new], &[&old])
        .await;
    assert_eq!(
        client.update(&new_key, &new_action).await.unwrap(),
        new_action
    );
    assert_eq!(client.action(&old_key).await.unwrap(), old_action);
    assert_eq!(
        client.action(&new_key).await.unwrap_err().code(),
        Code::Unimplemented
    );

    // The first reservation needs actual bytes from the secondary.
    // Once held, those bytes can satisfy downloads, never an action proof.
    // A peer without Verify makes any accidental second full read observable.
    let mut combined = command("disposable-live-edge", &map);
    combined
        .arg(&state)
        .arg("0")
        .env("FORGE_LOCAL_VERIFY", "1")
        .env("FORGE_DISPOSABLE_HANDOFF", "1");
    let window = root.start(combined, START).expect("combined live edge");
    let downloader = Client::new(&window);
    assert_eq!(downloader.action(&new_key).await.unwrap(), new_action);
    assert_eq!(
        downloader.action(&new_key).await.unwrap_err().code(),
        Code::Unimplemented
    );
    downloader.stream(&new, 0, 0, Code::Ok).await;
    drop(downloader);
    stop(window);

    drop(client);
    stop(serving);
    stop(candidate);
    let candidate = owner(&root, &candidate_dir, candidate_port, true);
    let serving = edge(&root, &map, &state);
    let client = Client::new(&serving);
    assert_eq!(client.action(&old_key).await.unwrap(), old_action);
    assert_eq!(client.action(&new_key).await.unwrap(), new_action);

    let active: Value = serde_json::from_str(&setup(
        command("disposable-live-activate", &map)
            .arg(&state)
            .arg(stage),
    ))
    .unwrap();
    assert_eq!(active["phase"], "active");
    assert_eq!(active["stage_sha256"], stage);
    assert_eq!(client.action(&old_key).await.unwrap(), old_action);
    assert_eq!(client.action(&new_key).await.unwrap(), new_action);

    // With promotion complete, only the old owner can prove old. Passing
    // despite a disabled verifier would mean using ByteStream on fallback.
    drop(client);
    stop(serving);
    stop(source);
    let source = owner(&root, &source_dir, source_port, false);
    let serving = edge(&root, &map, &state);
    let client = Client::new(&serving);
    assert_eq!(
        client.action(&old_key).await.unwrap_err().code(),
        Code::Unimplemented
    );
    assert_eq!(client.action(&new_key).await.unwrap(), new_action);
    drop(client);
    stop(serving);
    stop(source);
    let source = owner(&root, &source_dir, source_port, true);

    // A new edge establishes an opening refusal without reusing a channel
    // that previously reached the candidate. Only the old copy can hit.
    stop(candidate);
    let serving = edge(&root, &map, &state);
    let client = Client::new(&serving);
    assert_eq!(client.action(&old_key).await.unwrap(), old_action);
    assert_eq!(
        client.action(&new_key).await.unwrap_err().code(),
        Code::NotFound
    );
    drop(client);
    stop(serving);

    // Give the old owner an exact fallback copy. Corruption under the
    // current primary pin must invalidate the previously admitted record.
    let source_client = Client::new(&source);
    source_client.put(&[&new]).await;
    source_client.read(&[&new], &[Code::Ok]).await;
    drop(source_client);
    corrupt(&candidate_dir, &new);
    let candidate = owner(&root, &candidate_dir, candidate_port, true);
    Client::new(&candidate)
        .read(&[&new], &[Code::DataLoss])
        .await;

    let serving = edge(&root, &map, &state);
    let client = Client::new(&serving);
    assert_eq!(
        client.action(&new_key).await.unwrap_err().code(),
        Code::DataLoss
    );
    assert_eq!(client.action(&old_key).await.unwrap(), old_action);
    drop(client);
    for service in [serving, source, candidate]
        .into_iter()
        .chain(action_shards)
    {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_live_growth_keeps_fresh_owner_proofs_on_both_routes() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("owner proof growth fixture deadline");
}

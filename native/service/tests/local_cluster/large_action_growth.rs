//! Manual Linux drill. Use disposable TMPDIR with 1.25 GiB free and O_TMPFILE.
//! From native/service run cargo test --locked --offline --test local_cluster
//! supervised_maximum_file_action_survives_live_append -- --ignored --test-threads=1.

use super::{
    Blob, Launch, PORT_FIXTURE, Pin, Process, START, Service, TestRoot, address, cli, closed,
    command, connect_once, inventory, oracle, protocol, ready, reserve, run,
};
use crate::api::{self, action_cache_client::ActionCacheClient};
use sha2::{Sha256, digest::Output};
use std::{fs, path::Path, process::Command, time::Duration};
use tokio::time::timeout;
use tonic::{Request, transport::Channel};

const MAX_FILE: usize = 128 << 20;
const QUOTA: &str = "167772160"; // 160 MiB per owner.
const ACTION_TIMEOUT: Duration = Duration::from_secs(35);
const GROWTH_TIMEOUT: Duration = Duration::from_secs(80);

fn launcher(launch: &Launch, dir: &Path, spool: &Path, ports: [u16; 4], strict: bool) -> Command {
    let mut launcher = command(launch, dir, spool, ports, strict);
    launcher
        .env("FORGE_MAX_BYTES", QUOTA)
        .env("FORGE_MAX_PARTS", "8192");
    launcher
}

fn wire_digest(blob: &Blob) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Output::<Sha256>::from(blob.key)),
        size_bytes: blob.size as i64,
    }
}

fn file_action(file: &Blob, companion: &Blob) -> api::ActionResult {
    api::ActionResult {
        stdout_digest: Some(wire_digest(companion)),
        output_files: [("release.bin", file), ("release.map", companion)]
            .into_iter()
            .map(|(path, blob)| api::OutputFile {
                path: path.into(),
                digest: Some(wire_digest(blob)),
                is_executable: path == "release.bin",
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(ACTION_TIMEOUT);
    request
}

async fn publish(port: u16, key: &api::Digest, expected: &api::ActionResult) {
    let channel = connect_once(port).await;
    let mut client = ActionCacheClient::new(channel).max_decoding_message_size(4096);
    let result = timeout(
        ACTION_TIMEOUT,
        client.update_action_result(request(api::UpdateActionResultRequest {
            action_digest: Some(key.clone()),
            action_result: Some(expected.clone()),
            digest_function: 1,
            ..Default::default()
        })),
    )
    .await
    .expect("publish deadline")
    .expect("all pinned copies must support the 128 MiB file action")
    .into_inner();
    assert_eq!(&result, expected);
}

async fn hit(port: u16, key: &api::Digest, expected: &api::ActionResult) -> Channel {
    let channel = connect_once(port).await;
    let mut client = ActionCacheClient::new(channel.clone()).max_decoding_message_size(4096);
    let result = timeout(
        ACTION_TIMEOUT,
        client.get_action_result(request(api::GetActionResultRequest {
            action_digest: Some(key.clone()),
            digest_function: 1,
            inline_stdout: true,
            inline_output_files: vec!["release.bin".into(), "release.map".into()],
            ..Default::default()
        })),
    )
    .await
    .expect("action hit deadline")
    .expect("fresh untampered action hit")
    .into_inner();
    assert_eq!(
        &result, expected,
        "result must preserve digests without inline files"
    );
    channel
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires six large owners and 1.25 GiB of disposable Linux scratch"]
async fn supervised_maximum_file_action_survives_live_append() {
    let _ports = PORT_FIXTURE.lock().await;
    timeout(Duration::from_secs(175), exercise())
        .await
        .expect("supervised large action growth deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let space = rustix::fs::statvfs(root.path()).expect("measure disposable scratch volume");
    assert!(
        space.f_bavail.saturating_mul(space.f_frsize) >= 1280 << 20,
        "use a disposable TMPDIR with at least 1.25 GiB free"
    );
    let file = Blob::new(75, MAX_FILE);
    assert_eq!(
        wire_digest(&file).hash,
        "544dc04c22c02e0234e33a1bc7ce2c1f9ec793e6dcad8556e575f0590d856d86"
    );
    let companion = Blob::new(1, 97);
    let next = oracle::Placement::initial(1).unwrap().append(1).unwrap();
    assert_eq!(next.route(&file.key), 1, "file must require a real copy");
    assert_eq!(next.route(&companion.key), 0);
    let key = wire_digest(&Blob::new(12, 83));
    let result = file_action(&file, &companion);

    let cache = root.path().join("large action cache");
    let spool = root.store("action-spool").unwrap().canonicalize().unwrap();
    let actions = cache.join("actions");
    let placement = actions.join("placement.v1");
    let members = actions.join("members.v1");
    let (held, ports) = reserve();
    let [port, a, b, c] = ports;
    let extra: [Service; 3] = std::array::from_fn(|i| {
        let dir = root.store(&format!("action-target-{i}")).unwrap();
        let mut owner = root.owner(&dir, 0);
        owner
            .env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_LARGE_INVENTORY", "1")
            .env("FORGE_MAX_BYTES", QUOTA)
            .env("FORGE_MAX_PARTS", "8192")
            .env("TOKIO_WORKER_THREADS", "2");
        root.start(owner, START)
            .expect("start external pinned owner")
    });
    let [d, e, f] = extra.each_ref().map(|owner| owner.ready.address.port());
    let triple = format!("{d},{e},{f}");
    let mut added_pins = Vec::<Pin>::with_capacity(3);
    for owner in &extra {
        let channel = protocol::connect(owner.ready.address).await;
        let pin = protocol::owner_pin(channel.clone(), None).await;
        assert!(!added_pins.contains(&pin), "external owner identity reused");
        inventory(channel, &pin, &[]).await;
        added_pins.push(pin);
    }
    drop(held);

    let mut fresh = Launch::new(&root, "large-action-fresh");
    let running = ready(&root, launcher(&fresh, &cache, &spool, ports, false), ports);
    let base_placement = fs::read(&placement).unwrap();
    let enrolled = fs::read(&members).unwrap();
    let mut original_pins = Vec::<Pin>::with_capacity(3);
    for port in [a, b, c] {
        let channel = protocol::connect(address(port)).await;
        let pin = protocol::owner_pin(channel.clone(), None).await;
        assert!(!original_pins.contains(&pin) && !added_pins.contains(&pin));
        inventory(channel, &pin, &[]).await;
        original_pins.push(pin);
    }
    let mut upload = protocol::client(connect_once(port).await);
    protocol::write(&mut upload, &file).await;
    protocol::write(&mut upload, &companion).await;
    drop(upload);
    publish(port, &key, &result).await;

    let mut grow = cli(&actions, "grow-live");
    grow.args(["1", "1"]).arg(&triple);
    let report = run(&root, grow, GROWTH_TIMEOUT).await;
    assert_eq!(
        report.trim_end(),
        format!("generation=2 scanned=2 moved=1 bytes={MAX_FILE} writes=3 actions=1")
    );
    assert_eq!(fs::read(&placement).unwrap(), base_placement);
    let committed = fs::read(&members).unwrap();
    assert_ne!(committed, enrolled);
    drop(hit(port, &key, &result).await);
    fresh.stop(running).await;
    ports.into_iter().for_each(closed);

    // Prove exact payloads on each chosen destination while the original
    // triple is down. A historical source copy cannot satisfy this check.
    for (owner, pin) in extra.iter().zip(&added_pins) {
        let channel = protocol::connect(owner.ready.address).await;
        protocol::owner_pin(channel.clone(), Some(pin)).await;
        inventory(channel.clone(), pin, &[&file]).await;
        protocol::read(&mut protocol::client(channel), Some(pin), &file).await;
    }

    let mut reopened = Launch::new(&root, "large-action-reopen");
    let running = ready(
        &root,
        launcher(&reopened, &cache, &spool, ports, true),
        ports,
    );
    assert_eq!(fs::read(&placement).unwrap(), base_placement);
    assert_eq!(fs::read(&members).unwrap(), committed);
    let mut stale = cli(&actions, "grow-live");
    stale.args(["1", "1"]).arg(&triple);
    let mut stale = Process::start(&mut stale, root.path()).unwrap();
    let error = timeout(START, stale.wait())
        .await
        .expect("reopened authority generation check deadline")
        .expect_err("reopened authority accepted the retired generation");
    assert!(
        error
            .to_string()
            .contains("expected generation differs from serving generation"),
        "{error}"
    );
    let channel = hit(port, &key, &result).await;
    protocol::read(&mut protocol::client(channel), None, &file).await;
    for (port, pin) in [a, b, c].into_iter().zip(&original_pins) {
        let direct = protocol::connect(address(port)).await;
        protocol::owner_pin(direct.clone(), Some(pin)).await;
        protocol::read(&mut protocol::client(direct), Some(pin), &companion).await;
    }
    reopened.stop(running).await;
    ports.into_iter().for_each(closed);
    assert!(spool.read_dir().unwrap().next().is_none());
}

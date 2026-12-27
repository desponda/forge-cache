//! Lose the last destination after the large copy has crossed its first two owners.

use super::*;
use crate::restart_ports::{release, reserve};
use std::{io::Read as _, process::Command};
use tokio::task::JoinHandle;

struct Blob {
    digest: api::Digest,
    resource: String,
    upload: String,
}

impl Blob {
    fn new(digest: api::Digest) -> Self {
        let resource = format!("blobs/{}/{}", digest.hash, digest.size_bytes);
        let upload = format!("uploads/lost-target/{resource}");
        Self {
            digest,
            resource,
            upload,
        }
    }

    fn size(&self) -> usize {
        usize::try_from(self.digest.size_bytes).unwrap()
    }

    async fn write(&self, client: &mut Streams) {
        let reply = client
            .write(request(
                upload_frames(self.upload.clone(), self.size()),
                None,
            ))
            .await
            .expect("strict foreground acknowledgement");
        assert_eq!(reply.into_inner().committed_size, self.digest.size_bytes);
    }

    async fn verify(&self, channel: Channel, pin: Option<&Pin>) {
        let mut client = Streams::new(channel).max_decoding_message_size(READ_FRAME + 16);
        check_status(&mut client, pin, &self.upload, Some(self.digest.size_bytes)).await;
        read_exact(&mut client, pin, &self.resource, 0, 0, self.size()).await;
    }
}

fn start_owner(root: &TestRoot, path: &Path, port: u16, reopen: bool) -> Service {
    let mut command = root.owner(path, port);
    command
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if reopen { "1" } else { "0" },
        );
    root.start(command, START)
        .expect("start pinned large owner")
}

fn grow(root: &TestRoot, dir: &Path, [a, b, c]: [u16; 3]) -> JoinHandle<(support::Exit, String)> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .arg("grow-live")
        .arg(dir)
        .arg("1")
        .arg(growth::WEIGHT.to_string())
        .arg(format!("{a},{b},{c}"));
    let (reader, writer) = std::io::pipe().unwrap();
    let child = root.start_report(command, writer).expect("start grow-live");
    tokio::task::spawn_blocking(move || {
        let exit = child
            .wait(Duration::from_secs(45))
            .expect("grow-live deadline");
        let mut stdout = String::new();
        reader.take(2048).read_to_string(&mut stdout).unwrap();
        assert!(stdout.len() < 2048, "oversized growth receipt");
        (exit, stdout)
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual Linux scratch drill with six persistent large owners"]
async fn lost_large_growth_target_preserves_bridge_acknowledgement_and_retries() {
    let [router_listener, lost_listener, source_0, source_1, source_2] = reserve::<5>().unwrap();
    let root = TestRoot::new().unwrap();
    let dir = root.store("authority").unwrap();
    let spool = root.store("scratch").unwrap().canonicalize().unwrap();
    let source_0 = start_owner(
        &root,
        &root.store("source-0").unwrap(),
        release(source_0),
        false,
    );
    let source_1 = start_owner(
        &root,
        &root.store("source-1").unwrap(),
        release(source_1),
        false,
    );
    let source_2 = start_owner(
        &root,
        &root.store("source-2").unwrap(),
        release(source_2),
        false,
    );
    let sources = [source_0, source_1, source_2];
    let targets: [_; 3] = std::array::from_fn(|i| root.store(&format!("target-{i}")).unwrap());
    let [a, b] = [
        start_owner(&root, &targets[0], 0, false),
        start_owner(&root, &targets[1], 0, false),
    ];
    let lost_port = release(lost_listener);
    let mut lost = start_owner(&root, &targets[2], lost_port, false);
    let lost_address = lost.ready.address;
    let lost_pin = owner_pin(connect(lost_address).await, None).await;
    let gate = gate::Gate::start(lost_address).await;
    let original = sources.each_ref().map(|source| source.ready.address.port());
    let added = [a.ready.address.port(), b.ready.address.port(), gate.port];
    let router_port = release(router_listener);
    let live = router(&root, &dir, &spool, router_port, original, false);
    let address = live.ready.address;
    let channel = connect(address).await;
    let mut client = Streams::new(channel.clone());
    let membership_path = dir.join("members.v1");
    let old_members = fs::read(&membership_path).unwrap();
    let base_path = dir.join("placement.v1");
    let base = fs::read(&base_path).unwrap();

    let [moving, _, _] = growth::overlap_digests();
    let seed = Blob::new(moving);
    let next = oracle::Placement::initial(1)
        .unwrap()
        .append(growth::WEIGHT)
        .unwrap();
    let foreground = Blob::new(
        (37..128)
            .map(large_digest)
            .find(|digest| {
                let key = std::array::from_fn(|i| {
                    u8::from_str_radix(&digest.hash[2 * i..2 * i + 2], 16).unwrap()
                });
                next.route(&key) == 1
            })
            .expect("fixture requires a distinct moving foreground key"),
    );
    seed.write(&mut client).await;

    let (arrived, release) = gate.arm();
    let mut failed = grow(&root, &dir, added);
    tokio::select! {
        result = &mut failed => panic!("growth finished before copying to the last target: {result:?}"),
        event = timeout(RPC, arrived) => {
            assert_eq!(event.expect("destination dispatch deadline").expect("armed copy"), gate::WriteKind::Stream);
        }
    }
    assert_eq!(fs::read(&membership_path).unwrap(), old_members);
    // This small moving Write can complete on both triples while the larger
    // seed is parked at the last destination. Loss happens after its ACK.
    timeout(Duration::from_secs(2), foreground.write(&mut client))
        .await
        .expect("foreground acknowledgement before releasing the copy gate");
    assert_eq!(fs::read(&membership_path).unwrap(), old_members);
    let exit = lost
        .terminate(Duration::from_secs(2))
        .expect("stop and reap gated owner");
    assert!(exit.status.success(), "{exit:?}");
    drop(lost);
    release
        .send(())
        .expect("deliver the copy to the stopped owner before gate expiry");

    let (exit, stdout) = failed.await.expect("join refused growth");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(
        stdout.is_empty(),
        "refusal emitted a success receipt: {stdout}"
    );
    assert!(
        exit.stderr.contains("live growth refused:")
            && exit.stderr.contains("target owner offline"),
        "{exit:?}"
    );
    assert_eq!(fs::read(&membership_path).unwrap(), old_members);
    assert_eq!(fs::read(&base_path).unwrap(), base);
    for blob in [&seed, &foreground] {
        blob.verify(channel.clone(), None).await;
    }
    for source in &sources {
        let direct = connect(source.ready.address).await;
        let pin = owner_pin(direct.clone(), None).await;
        for blob in [&seed, &foreground] {
            blob.verify(direct.clone(), Some(&pin)).await;
        }
    }

    let restored = start_owner(&root, &targets[2], lost_port, true);
    assert_eq!(restored.ready.address, lost_address);
    let direct = connect(lost_address).await;
    owner_pin(direct.clone(), Some(&lost_pin)).await;
    foreground.verify(direct.clone(), Some(&lost_pin)).await;
    check_presence(direct, Some(&lost_pin), &seed.digest, false).await;

    let (exit, stdout) = grow(&root, &dir, added).await.expect("join retry");
    assert!(exit.status.success(), "{exit:?} {stdout}");
    assert_eq!(stdout.split_ascii_whitespace().next(), Some("generation=2"));
    assert!(
        stdout
            .split_ascii_whitespace()
            .any(|field| field == "moved=2"),
        "{stdout}"
    );
    assert_eq!(fs::read(&base_path).unwrap(), base);
    let committed = fs::read(&membership_path).unwrap();
    assert_ne!(committed, old_members);

    drop(client);
    drop(channel);
    stop(live);
    let mut command = root.router(&dir, router_port, &[original, added]);
    command
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_CLUSTER_SPOOL_DIR", &spool)
        .env("FORGE_REQUIRE_EXISTING_STORE", "1");
    let reopened = root
        .start(command, START)
        .expect("strictly reopen generation two");
    assert_eq!(reopened.ready.address, address);
    assert_eq!(fs::read(&membership_path).unwrap(), committed);
    // Eliminate any fallback to the original copies from the routed oracle.
    sources.into_iter().for_each(stop);
    let channel = connect(address).await;
    for blob in [&seed, &foreground] {
        blob.verify(channel.clone(), None).await;
    }
    for target in [&a, &b, &restored] {
        let direct = connect(target.ready.address).await;
        let pin = owner_pin(direct.clone(), None).await;
        for blob in [&seed, &foreground] {
            blob.verify(direct.clone(), Some(&pin)).await;
        }
    }
    drop(channel);
    stop(reopened);
    assert_empty_spool(&spool);
    [a, b, restored].into_iter().for_each(stop);
}

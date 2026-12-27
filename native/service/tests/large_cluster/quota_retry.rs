//! A reachable destination with a full durable quota refuses a moving spool.

use super::*;
use crate::restart_ports::{release, reserve};
use forge_service::store::Store;
use std::{io::Read as _, process::Command};
use tokio::task::JoinHandle;

const OWNER_BYTES: usize = 64 << 20;
const FILLED_BYTES: usize = 17;

struct Blob {
    digest: api::Digest,
    resource: String,
    upload: String,
}

impl Blob {
    fn new(digest: api::Digest) -> Self {
        let resource = format!("blobs/{}/{}", digest.hash, digest.size_bytes);
        let upload = format!("uploads/quota-retry/{resource}");
        Self {
            digest,
            resource,
            upload,
        }
    }

    fn size(&self) -> usize {
        usize::try_from(self.digest.size_bytes).unwrap()
    }

    async fn write(&self, channel: Channel) {
        let reply = Streams::new(channel)
            .write(request(
                upload_frames(self.upload.clone(), self.size()),
                None,
            ))
            .await
            .expect("acknowledge quota fixture upload");
        assert_eq!(reply.into_inner().committed_size, self.digest.size_bytes);
    }

    async fn verify(&self, channel: Channel, pin: Option<&Pin>) {
        let mut client = Streams::new(channel).max_decoding_message_size(READ_FRAME + 16);
        check_status(&mut client, pin, &self.upload, Some(self.digest.size_bytes)).await;
        read_exact(&mut client, pin, &self.resource, 0, 0, self.size()).await;
    }
}

fn inventory_owner(root: &TestRoot, path: &Path, port: u16, cap: usize, reopen: bool) -> Service {
    let mut command = root.owner(path, port);
    command
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", cap.to_string())
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if reopen { "1" } else { "0" },
        );
    root.start(command, START)
        .expect("start quota fixture owner")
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
        let mut receipt = String::new();
        reader.take(2048).read_to_string(&mut receipt).unwrap();
        assert!(receipt.len() < 2048, "oversized growth receipt");
        (exit, receipt)
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual Linux persistence drill with six dedicated large owners"]
async fn large_growth_retries_same_target_after_quota_refusal() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("authority").unwrap();
    let scratch = root.store("scratch").unwrap().canonicalize().unwrap();
    let [target_listener] = reserve::<1>().unwrap();
    let sources: [_; 3] = std::array::from_fn(|i| {
        inventory_owner(
            &root,
            &root.store(&format!("source-{i}")).unwrap(),
            0,
            OWNER_BYTES,
            false,
        )
    });
    let [first, second] = ["target-first", "target-second"]
        .map(|name| inventory_owner(&root, &root.store(name).unwrap(), 0, OWNER_BYTES, false));
    let target_path = root.store("target-quota").unwrap();
    let constrained = inventory_owner(
        &root,
        &target_path,
        release(target_listener),
        FILLED_BYTES,
        false,
    );
    let address = constrained.ready.address;
    let direct = connect(address).await;
    let old_pin = owner_pin(direct.clone(), None).await;
    let filler = Blob::new(large_digest(FILLED_BYTES));
    filler.write(direct.clone()).await;
    filler.verify(direct.clone(), Some(&old_pin)).await;
    let segment = target_path.join("payload.v1.seg");
    assert_eq!(segment.metadata().unwrap().len(), FILLED_BYTES as u64);

    let [moving, _, _] = growth::overlap_digests();
    let moving = Blob::new(moving);
    assert!(moving.size() > BOUNDARY);
    let expanded = oracle::Placement::initial(1)
        .unwrap()
        .append(growth::WEIGHT)
        .unwrap();
    let stationary = Blob::new(
        (128..256)
            .map(large_digest)
            .find(|digest| {
                let key = std::array::from_fn(|i| {
                    u8::from_str_radix(&digest.hash[2 * i..2 * i + 2], 16).unwrap()
                });
                expanded.route(&key) == 0
            })
            .expect("fixture requires a stationary key"),
    );

    let gate = gate::Gate::start(address).await;
    let added = [
        first.ready.address.port(),
        second.ready.address.port(),
        gate.port,
    ];
    let ports = sources.each_ref().map(|source| source.ready.address.port());
    let router = router(&root, &actions, &scratch, 0, ports, false);
    let routed = connect(router.ready.address).await;
    let membership = actions.join("members.v1");
    let base = actions.join("placement.v1");
    let initial_members = fs::read(&membership).unwrap();
    let initial_base = fs::read(&base).unwrap();
    moving.write(routed.clone()).await;

    let (arrival, release) = gate.arm();
    let mut attempt = grow(&root, &actions, added);
    tokio::select! {
        result = &mut attempt => panic!("append finished before quota-owner dispatch: {result:?}"),
        event = timeout(RPC, arrival) => {
            assert_eq!(event.expect("large copy dispatch deadline").expect("armed copy"), gate::WriteKind::Stream);
        }
    }
    // The large replay is held before the reachable constrained owner. The
    // stationary foreground write needs only the original triple.
    timeout(Duration::from_secs(3), stationary.write(routed.clone()))
        .await
        .expect("stationary acknowledgement while the copy is held");
    assert_eq!(fs::read(&membership).unwrap(), initial_members);
    release
        .send(())
        .expect("forward the copy before the relay gate expires");

    let (exit, receipt) = attempt.await.expect("reap quota refusal");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(receipt.is_empty(), "quota refusal emitted {receipt:?}");
    assert!(
        exit.stderr.contains("live growth refused:") && exit.stderr.contains("cache full"),
        "expected the real owner's durable quota diagnostic: {exit:?}"
    );
    assert_eq!(fs::read(&membership).unwrap(), initial_members);
    assert_eq!(fs::read(&base).unwrap(), initial_base);
    assert_eq!(segment.metadata().unwrap().len(), FILLED_BYTES as u64);
    check_presence(direct.clone(), Some(&old_pin), &moving.digest, false).await;
    filler.verify(direct.clone(), Some(&old_pin)).await;
    drop(direct);

    for item in [&moving, &stationary] {
        item.verify(routed.clone(), None).await;
    }
    for source in &sources {
        let direct = connect(source.ready.address).await;
        let pin = owner_pin(direct.clone(), None).await;
        for item in [&moving, &stationary] {
            item.verify(direct.clone(), Some(&pin)).await;
        }
    }
    for healthy in [&first, &second] {
        let direct = connect(healthy.ready.address).await;
        let pin = owner_pin(direct.clone(), None).await;
        moving.verify(direct.clone(), Some(&pin)).await;
    }

    stop(constrained);
    let restored = inventory_owner(&root, &target_path, address.port(), OWNER_BYTES, true);
    assert_eq!(restored.ready.address, address);
    let direct = connect(address).await;
    owner_pin(direct.clone(), Some(&old_pin)).await;
    filler.verify(direct.clone(), Some(&old_pin)).await;
    check_presence(direct, Some(&old_pin), &moving.digest, false).await;

    let (exit, receipt) = grow(&root, &actions, added)
        .await
        .expect("reap quota retry");
    assert!(exit.status.success(), "{exit:?} {receipt}");
    assert_eq!(
        receipt.trim(),
        format!(
            "generation=2 scanned=2 moved=1 bytes={} writes=1 actions=0",
            moving.size()
        ),
        "retry must reuse the two verified destination copies"
    );
    assert_eq!(fs::read(&base).unwrap(), initial_base);
    let committed = fs::read(&membership).unwrap();
    assert_ne!(committed, initial_members);
    let (exit, receipt) = grow(&root, &actions, added)
        .await
        .expect("reap stale command");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(
        exit.stderr
            .contains("expected generation differs from serving generation"),
        "{exit:?}"
    );
    assert!(receipt.is_empty());
    assert_eq!(fs::read(&membership).unwrap(), committed);

    for item in [&moving, &stationary] {
        item.verify(routed.clone(), None).await;
    }
    for destination in [&first, &second, &restored] {
        let direct = connect(destination.ready.address).await;
        let pin = owner_pin(direct.clone(), None).await;
        moving.verify(direct.clone(), Some(&pin)).await;
        check_presence(direct, Some(&pin), &stationary.digest, false).await;
    }
    drop(routed);
    stop(router);
    let store = Store::open_existing(&actions, 16 << 20, 1024, 4096).unwrap();
    assert_eq!(
        store.placement_receipt().unwrap(),
        Some((2, Sha256::digest(&committed).into()))
    );
    drop(store);
    assert_empty_spool(&scratch);
    sources
        .into_iter()
        .chain([first, second, restored])
        .for_each(stop);
}

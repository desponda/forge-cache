//! Hold real large migration after its inventory page, then admit a late key.

use super::*;
use hyper_util::rt::TokioIo;
use std::{
    io::{self, Read as _},
    process::Command,
};
use tokio::net::TcpStream;
use tower::service_fn;

#[allow(dead_code)]
#[path = "../live_growth/gate.rs"]
mod gate;
#[allow(dead_code, clippy::duplicate_mod)]
#[path = "../../examples/prefill-load/oracle.rs"]
mod oracle;

const WEIGHT: u16 = 2;
const QUOTA: usize = 64 << 20;
const MIGRATION: Duration = Duration::from_secs(60);
const LATE_SIZE: usize = BOUNDARY + 41;

struct Blob {
    digest: api::Digest,
    name: String,
    upload: String,
}

impl Blob {
    fn new(digest: api::Digest) -> Self {
        let name = format!("blobs/{}/{}", digest.hash, digest.size_bytes);
        let upload = format!("uploads/growth-overlap/{name}");
        Self {
            digest,
            name,
            upload,
        }
    }

    fn size(&self) -> usize {
        self.digest.size_bytes as usize
    }

    async fn write(&self, client: &mut Streams) {
        let reply = client
            .write(request(
                upload_frames(self.upload.clone(), self.size()),
                None,
            ))
            .await
            .expect("three-copy foreground acknowledgement");
        assert_eq!(reply.into_inner().committed_size, self.digest.size_bytes);
    }

    async fn read(&self, client: &mut Streams, pin: Option<&Pin>) {
        read_exact(client, pin, &self.name, 0, 0, self.size()).await;
        check_status(client, pin, &self.upload, Some(self.digest.size_bytes)).await;
    }
}

fn candidates() -> [Blob; 3] {
    fn key(digest: &api::Digest) -> [u8; 32] {
        std::array::from_fn(|i| u8::from_str_radix(&digest.hash[2 * i..2 * i + 2], 16).unwrap())
    }
    let before = oracle::Placement::initial(1).unwrap();
    let after = before.append(WEIGHT).unwrap();

    // Fixed synthetic sizes chosen for one moving large seed, a moving
    // insertion before it, and a stationary survivor. Recheck the ordering
    // and placement with the reference model before starting the processes.
    let seed = large_digest(DEFAULT_SIZE);
    let late = large_digest(LATE_SIZE);
    let stationary = large_digest(259);
    let keys = [&seed, &late, &stationary].map(key);
    assert_eq!(keys.map(|key| before.route(&key)), [0, 0, 0]);
    assert_eq!(keys.map(|key| after.route(&key)), [1, 1, 0]);
    assert!(keys[1] < keys[0]);
    [seed, late, stationary].map(Blob::new)
}

fn owners(root: &TestRoot, group: &str) -> [Service; 3] {
    std::array::from_fn(|slot| {
        let path = root.store(&format!("{group}-{slot}")).unwrap();
        let mut command = root.owner(&path, 0);
        command
            .env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_LARGE_INVENTORY", "1")
            .env("FORGE_MAX_BYTES", QUOTA.to_string());
        root.start(command, START)
            .expect("start inventory-capable large owner")
    })
}

async fn original_channel(address: SocketAddrV4) -> Channel {
    let mut socket = Some(
        timeout(START, TcpStream::connect(address))
            .await
            .unwrap()
            .unwrap(),
    );
    let connector = service_fn(move |_| {
        let next = socket.take();
        async move {
            next.map(TokioIo::new)
                .ok_or_else(|| io::Error::other("the original fixture connection was lost"))
        }
    });
    timeout(
        START,
        Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .timeout(RPC)
            .connect_with_connector(connector),
    )
    .await
    .unwrap()
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual Linux scratch drill with six persistent large owners"]
async fn large_append_bridges_late_key_while_copy_is_held() {
    let [seed, late, stationary] = candidates();
    let root = TestRoot::new().unwrap();
    let authority = root.store("authority").unwrap();
    let spool = root.store("scratch").unwrap().canonicalize().unwrap();
    let sources = owners(&root, "source");
    let destinations = owners(&root, "destination");
    let gate = gate::Gate::start(destinations[0].ready.address).await;
    let old_ports = sources.each_ref().map(|owner| owner.ready.address.port());
    let [_, b, c] = destinations
        .each_ref()
        .map(|owner| owner.ready.address.port());
    let live = router(&root, &authority, &spool, 0, old_ports, false);
    let members_path = authority.join("members.v1");
    let old_members = fs::read(&members_path).unwrap();
    let mut client = Streams::new(original_channel(live.ready.address).await)
        .max_decoding_message_size(READ_FRAME + 16);
    seed.write(&mut client).await;
    stationary.write(&mut client).await;
    check_status(&mut client, None, &late.upload, None).await;

    let (arrived, release) = gate.arm();
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .arg("grow-live")
        .arg(&authority)
        .arg("1")
        .arg(WEIGHT.to_string())
        .arg(format!("{},{b},{c}", gate.port));
    let (out, writer) = io::pipe().unwrap();
    let child = root
        .start_report(command, writer)
        .expect("start live append");
    let mut result = tokio::task::spawn_blocking(move || child.wait(MIGRATION));
    tokio::select! {
        exit = &mut result => panic!("grow-live exited before the first destination Write: {exit:?}"),
        event = timeout(RPC, arrived) => {
            assert_eq!(event.expect("copy dispatch deadline").expect("armed destination gate"), gate::WriteKind::Stream);
        }
    }

    // The seeded large key is the only moving row the walker could have
    // seen. Its first destination Write is still suspended. The incoming
    // key sorts before it and was absent when the page was fetched.
    stationary.read(&mut client, None).await;
    let (late_arrived, release_late) = gate.arm();
    {
        let pending = late.write(&mut client);
        tokio::pin!(pending);
        tokio::select! {
            exit = &mut result => panic!("grow-live exited before sealed foreground dispatch: {exit:?}"),
            () = &mut pending => panic!("late Write acknowledged before reaching the destination"),
            event = timeout(RPC, late_arrived) => {
                assert_eq!(event.expect("late dispatch deadline").expect("armed foreground gate"), gate::WriteKind::Stream);
            }
        }
        // The router seals the full foreground upload before it dispatches
        // this RPC. Both Writes have reached the same destination while
        // the original placement is still published. Release the owner
        // promptly so six foreground commits do not run on the gate timer.
        assert_eq!(fs::read(&members_path).unwrap(), old_members);
        release_late
            .send(())
            .expect("release sealed foreground Write");
        release
            .send(())
            .expect("copy must still be held at foreground dispatch");
        pending.await;
    }
    check_status(
        &mut client,
        None,
        &late.upload,
        Some(late.digest.size_bytes),
    )
    .await;

    let exit = result
        .await
        .expect("join grow-live supervisor")
        .expect("grow-live deadline");
    let mut stdout = String::new();
    out.take(2048).read_to_string(&mut stdout).unwrap();
    assert!(exit.status.success(), "{exit:?} {stdout}");
    assert!(stdout.len() < 2048, "oversized grow-live report");
    assert_eq!(
        stdout.split_whitespace().next(),
        Some("generation=2"),
        "{stdout}"
    );
    assert!(
        stdout.split_whitespace().any(|field| field == "moved=1"),
        "{stdout}"
    );
    assert_ne!(fs::read(&members_path).unwrap(), old_members);

    // Remove the old storage group from the data path. An original-source
    // response can no longer make the post-publication checks pass.
    sources.into_iter().for_each(stop);
    seed.read(&mut client, None).await;
    late.read(&mut client, None).await;
    for owner in &destinations {
        let direct = connect(owner.ready.address).await;
        let pin = owner_pin(direct.clone(), None).await;
        let mut direct = Streams::new(direct).max_decoding_message_size(READ_FRAME + 16);
        seed.read(&mut direct, Some(&pin)).await;
        late.read(&mut direct, Some(&pin)).await;
    }

    drop(client);
    stop(live);
    assert_empty_spool(&spool);
    destinations.into_iter().for_each(stop);
}

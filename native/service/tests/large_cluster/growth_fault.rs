//! A refused destination must leave the old large-cluster route serving.
use super::*;
use hyper_util::rt::TokioIo;
use sha2::Digest as _;
use std::io::{self, Read};
use tokio::net::TcpStream;
use tower::service_fn;

#[allow(dead_code)]
#[path = "../../examples/prefill-load/oracle.rs"]
mod oracle;

fn inventory_owner(root: &TestRoot, name: &str, large: bool) -> Service {
    let dir = root.store(name).unwrap();
    let mut command = root.owner(&dir, 0);
    if large {
        command
            .env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_LARGE_INVENTORY", "1");
    } else {
        command.env("FORGE_PREFILL_SOURCE", "1");
    }
    root.start(command, START)
        .unwrap_or_else(|error| panic!("start {name}: {error}"))
}

fn refuse_growth(
    root: &TestRoot,
    authority: &Path,
    generation: u64,
    [a, b, c]: [u16; 3],
    reason: &str,
) {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .arg("grow-live")
        .arg(authority)
        .arg(generation.to_string())
        .arg("1")
        .arg(format!("{a},{b},{c}"));
    let (stdout, writer) = io::pipe().unwrap();
    let exit = root
        .start_report(command, writer)
        .unwrap()
        .wait(START)
        .expect("grow-live must return a bounded operator reply");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(
        exit.stderr.contains("live growth refused:") && exit.stderr.contains(reason),
        "expected an application refusal for {reason:?}: {exit:?}"
    );
    let mut report = Vec::new();
    stdout.take(1).read_to_end(&mut report).unwrap();
    assert!(report.is_empty(), "refused growth emitted a success report");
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
                .ok_or_else(|| io::Error::other("growth fixture must keep its original connection"))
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

fn moving_key(placement: &oracle::Placement, sizes: std::ops::Range<usize>) -> api::Digest {
    sizes
        .map(large_digest)
        .find(|digest| {
            let key = std::array::from_fn(|i| {
                u8::from_str_radix(&digest.hash[2 * i..2 * i + 2], 16).unwrap()
            });
            placement.route(&key) == 1
        })
        .expect("fixture needs a key that an equal-weight append would move")
}

async fn seed_stream(client: &mut Streams, digest: &api::Digest, upload: &str) {
    let reply = timeout(
        START,
        client.write(request(
            upload_frames(upload.to_owned(), digest.size_bytes as usize),
            None,
        )),
    )
    .await
    .expect("strict upload deadline")
    .expect("strict three-copy acknowledgement")
    .into_inner();
    assert_eq!(reply.committed_size, digest.size_bytes);
}

// The synchronous process reap must leave a runtime worker available to
// close the client's HTTP/2 transport during graceful shutdown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_profile_destination_refuses_large_growth_and_keeps_original_channel_live() {
    let root = TestRoot::new().unwrap();
    let authority = root.store("authority").unwrap();
    let spool = root.store("scratch").unwrap().canonicalize().unwrap();
    let sources: [Service; 3] =
        std::array::from_fn(|i| inventory_owner(&root, &format!("source-{i}"), true));
    let targets = [
        inventory_owner(&root, "target-large-a", true),
        inventory_owner(&root, "target-standard", false),
        inventory_owner(&root, "target-large-b", true),
    ];
    let original = sources.each_ref().map(|owner| owner.ready.address.port());
    let proposed = targets.each_ref().map(|owner| owner.ready.address.port());
    let live = router(&root, &authority, &spool, 0, original, false);
    let layout_path = authority.join("placement.v1");
    let members_path = authority.join("members.v1");
    let layout = fs::read(&layout_path).unwrap();
    let members = fs::read(&members_path).unwrap();

    // Use keys that really would move, while keeping this fault case cheap.
    let next = oracle::Placement::initial(1).unwrap().append(1).unwrap();
    let prior = moving_key(&next, 64..96);
    let after = moving_key(&next, 128..160);
    let prior_blob = format!("blobs/{}/{}", prior.hash, prior.size_bytes);
    let after_blob = format!("blobs/{}/{}", after.hash, after.size_bytes);
    let prior_upload = format!("uploads/old-route/{prior_blob}");
    let after_upload = format!("uploads/after-refusal/{after_blob}");
    let mut client = Streams::new(original_channel(live.ready.address).await);
    seed_stream(&mut client, &prior, &prior_upload).await;

    refuse_growth(
        &root,
        &authority,
        1,
        proposed,
        "expected a dedicated large storage member",
    );
    assert_eq!(fs::read(&layout_path).unwrap(), layout);
    assert_eq!(fs::read(&members_path).unwrap(), members);
    refuse_growth(
        &root,
        &authority,
        2,
        proposed,
        "expected generation differs from serving generation",
    );
    assert_eq!(fs::read(&layout_path).unwrap(), layout);
    assert_eq!(fs::read(&members_path).unwrap(), members);

    check_status(&mut client, None, &prior_upload, Some(prior.size_bytes)).await;
    read_exact(
        &mut client,
        None,
        &prior_blob,
        0,
        0,
        prior.size_bytes as usize,
    )
    .await;
    seed_stream(&mut client, &after, &after_upload).await;
    for source in &sources {
        let channel = connect(source.ready.address).await;
        let pin = owner_pin(channel.clone(), None).await;
        let mut direct = Streams::new(channel);
        read_exact(
            &mut direct,
            Some(&pin),
            &after_blob,
            0,
            0,
            after.size_bytes as usize,
        )
        .await;
    }
    for target in &targets {
        let channel = connect(target.ready.address).await;
        check_presence(channel.clone(), None, &prior, false).await;
        check_presence(channel, None, &after, false).await;
    }

    drop(client);
    stop(live);
    let store = forge_service::store::Store::open_existing(&authority, 16 << 20, 1024, 4096)
        .expect("reopen committed authority store after refusal");
    let expected_fingerprint = Sha256::digest(&members).into();
    assert_eq!(
        store.placement_receipt().unwrap(),
        Some((1, expected_fingerprint))
    );
    assert_eq!(fs::read(&layout_path).unwrap(), layout);
    assert_eq!(fs::read(&members_path).unwrap(), members);
    assert_empty_spool(&spool);
    sources.into_iter().chain(targets).for_each(stop);
}

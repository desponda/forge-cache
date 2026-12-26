//! Two unrelated managed clusters race for one dedicated large spool.
use super::{
    Launch, PORT_FIXTURE, START, TestRoot, address, api, closed, ready, refused, request, reserve,
    timeout, wire,
};
use std::{
    fs::{self, File, TryLockError},
    io,
    path::Path,
    process::Command,
    sync::{Arc, Barrier},
    time::Duration,
};

#[path = "../large_two_ack/protocol.rs"]
mod protocol;

fn command(launch: &Launch, dir: &Path, ports: [u16; 4], scratch: &Path, strict: bool) -> Command {
    let mut command = launch.command(dir, ports, strict);
    command
        .env("FORGE_CLUSTER_SPOOL_DIR", scratch)
        .env("FORGE_MIRROR_ACKS", "2");
    if !strict {
        command.env("FORGE_LOCAL_CREATE_NEW", "1");
    }
    command
}

fn assert_empty(scratch: &Path) {
    assert!(fs::read_dir(scratch).unwrap().next().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn competing_large_supervisors_leave_the_losing_root_absent_and_release_the_lease() {
    let _ports = PORT_FIXTURE.lock().await;
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("large supervisor lease fixture deadline");
}

async fn exercise() {
    let root = Arc::new(TestRoot::new().unwrap());
    let scratch = root
        .store("shared scratch")
        .unwrap()
        .canonicalize()
        .unwrap();
    let dirs = ["first cache", "second cache"].map(|name| root.path().join(name));
    let (left_held, left_ports) = reserve();
    let (right_held, right_ports) = reserve();
    let ports = [left_ports, right_ports];
    let mut launches = [
        Launch::new(&root, "spool-left"),
        Launch::new(&root, "spool-right"),
    ];
    let commands = std::array::from_fn::<_, 2, _>(|slot| {
        command(&launches[slot], &dirs[slot], ports[slot], &scratch, false)
    });

    drop((left_held, right_held));
    let barrier = Arc::new(Barrier::new(2));
    let [left, right] = commands.map(|command| {
        let root = Arc::clone(&root);
        let barrier = Arc::clone(&barrier);
        // Start concurrently even though the shared fixture's readiness wait
        // is blocking. Keep any successful process alive across both returns.
        tokio::task::spawn_blocking(move || {
            barrier.wait();
            root.start(command, START)
        })
    });
    let (left, right) = tokio::join!(left, right);
    let (winner, service, loser, error) = match (left.unwrap(), right.unwrap()) {
        (Ok(service), Err(error)) => (0, service, 1, error),
        (Err(error), Ok(service)) => (1, service, 0, error),
        (Ok(left), Ok(right)) => {
            launches[0].stop(left).await;
            launches[1].stop(right).await;
            panic!("both clusters acquired the same serving spool");
        }
        (Err(left), Err(right)) => {
            panic!("neither cluster acquired the spool: left {left}; right {right}");
        }
    };
    let diagnostic = refused(Err(error));
    launches[loser].assert_reaped();
    assert!(
        diagnostic.contains("spool")
            && ["busy", "lock", "in use", "would block"]
                .into_iter()
                .any(|text| diagnostic.contains(text)),
        "expected exclusive spool refusal: {diagnostic}"
    );
    assert_eq!(
        dirs[loser].symlink_metadata().unwrap_err().kind(),
        io::ErrorKind::NotFound,
        "losing supervisor provisioned its cache before claiming the spool"
    );
    ports[loser].into_iter().for_each(closed);
    assert!(matches!(
        File::open(&scratch).unwrap().try_lock(),
        Err(TryLockError::WouldBlock)
    ));
    assert_empty(&scratch);

    assert_eq!(service.ready.address, address(ports[winner][0]));
    let channel = protocol::connect(service.ready.address).await;
    let reply = api::capabilities_client::CapabilitiesClient::new(channel.clone())
        .get_capabilities(request(api::GetCapabilitiesRequest::default()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        reply.cache_capabilities.unwrap().max_cas_blob_size_bytes,
        128 << 20
    );
    let blob = protocol::Blob::new(31, 4097);
    let mut routed = protocol::client(channel);
    protocol::write(&mut routed, &blob).await;
    protocol::status(&mut routed, None, &blob, true).await;
    protocol::read(&mut routed, None, &blob).await;
    let mut pins = Vec::with_capacity(3);
    for &port in &ports[winner][1..] {
        let channel = protocol::connect(address(port)).await;
        let pin = protocol::owner_pin(channel.clone(), None).await;
        assert!(!pins.contains(&pin));
        protocol::read(&mut protocol::client(channel), Some(&pin), &blob).await;
        pins.push(pin);
    }
    drop(routed);
    launches[winner].stop(service).await;
    ports[winner].into_iter().for_each(closed);
    assert_empty(&scratch);

    let mut retry = Launch::new(&root, "spool-loser-retry");
    let service = ready(
        &root,
        command(&retry, &dirs[loser], ports[loser], &scratch, false),
        ports[loser],
    );
    let mut routed = protocol::client(protocol::connect(service.ready.address).await);
    protocol::status(&mut routed, None, &blob, false).await;
    let unrelated = protocol::Blob::new(32, 41);
    protocol::write(&mut routed, &unrelated).await;
    protocol::read(&mut routed, None, &unrelated).await;
    drop(routed);
    retry.stop(service).await;
    ports[loser].into_iter().for_each(closed);
    assert_empty(&scratch);

    let mut reopen = Launch::new(&root, "spool-winner-reopen");
    let service = ready(
        &root,
        command(&reopen, &dirs[winner], ports[winner], &scratch, true),
        ports[winner],
    );
    let mut routed = protocol::client(protocol::connect(service.ready.address).await);
    protocol::status(&mut routed, None, &unrelated, false).await;
    protocol::read(&mut routed, None, &blob).await;
    for (&port, pin) in ports[winner][1..].iter().zip(&pins) {
        let channel = protocol::connect(address(port)).await;
        protocol::owner_pin(channel.clone(), Some(pin)).await;
        protocol::read(&mut protocol::client(channel), Some(pin), &blob).await;
    }
    drop(routed);
    reopen.stop(service).await;
    ports[winner].into_iter().for_each(closed);
    assert_empty(&scratch);
    File::open(&scratch).unwrap().try_lock().unwrap();
}

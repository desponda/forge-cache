use super::*;
use std::{
    io::Write,
    os::{
        linux::net::SocketAddrExt,
        unix::{fs::MetadataExt, net::SocketAddr},
    },
};
use tokio::{
    net::{UnixListener, UnixStream, unix::SocketAddr as TokioAddr},
    task::JoinSet,
};

fn address(path: &Path) -> (TokioAddr, String) {
    let metadata = fs::metadata(path).unwrap();
    let (local, _) = UnixStream::pair().unwrap();
    let uid = local.peer_cred().unwrap().uid();
    let name = format!(
        "forge-repair-status-v1-{uid}-{}-{}",
        metadata.dev(),
        metadata.ino()
    );
    (SocketAddr::from_abstract_name(&name).unwrap().into(), name)
}

async fn write_actions(client: &Client, phase: &str, n: i32) {
    for exit_code in 1..=n {
        let key = Blob::new(format!("repair status {phase} {exit_code}").into_bytes()).digest;
        let result = ActionResult {
            exit_code,
            ..Default::default()
        };
        client.write_action(&key, &result).await;
        client.read_action(&key, &result).await;
    }
}

#[tokio::test]
async fn repair_status_survives_restart_collision_and_concurrent_queries() {
    timeout(Duration::from_secs(75), exercise())
        .await
        .expect("repair status verdict deadline");
}

async fn exercise() {
    let root = Fixture::new(Duration::from_secs(75));
    let actions = root.store("actions");
    let mut owners: Vec<_> = (0..6).map(|slot| Node::owner(&root, slot, false)).collect();
    let mut authority = router(
        &root,
        &actions,
        &owners,
        Ports::Fresh { inventory: false },
        true,
    );
    let client = Client::connect(&authority).await;
    let blobs = [Blob::new(b"alpha"), Blob::new(b"beta"), Blob::new(b"delta")];
    assert_eq!(blobs.each_ref().map(|blob| blob.prefix % 2), [0, 0, 1]);
    let empty = status_report(&[(0, 0), (0, 0)]);
    let entries = status_report(&[(2, 9), (1, 5)]);
    expect_report(&actions, empty.clone(), false, false).await;
    owners[0].crash();
    owners[3].crash();
    for index in [0, 0, 1, 2] {
        client.put(&blobs[index..=index]).await;
    }
    expect_report(&actions, entries.clone(), false, false).await;
    client.verify(&blobs, true).await;

    let (address, marker_name) = address(&actions);
    let old = UnixStream::connect_addr(&address).await.unwrap();
    authority.crash();
    cli::fails(&actions, cli::ABSENT).await;
    let marker = actions.join(marker_name);
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&marker)
        .unwrap()
        .write_all(b"unrelated file")
        .unwrap();
    authority = router(&root, &actions, &owners, Ports::Restart(&authority), true);
    expect_report(&actions, entries.clone(), false, false).await;
    assert_eq!(fs::read(&marker).unwrap(), b"unrelated file");
    drop(old);

    authority.crash();
    cli::fails(&actions, cli::ABSENT).await;
    let collision = UnixListener::bind_addr(&address).unwrap();
    let mut blocked = cli::Call::start(&actions);
    let (accepted, _) = timeout(EXIT, collision.accept()).await.unwrap().unwrap();
    blocked.signal("-STOP");
    authority = router(&root, &actions, &owners, Ports::Restart(&authority), true);
    let client = Client::connect(&authority).await;
    write_actions(&client, "occupied address", 2).await;
    drop((accepted, collision));
    blocked.signal("-CONT");
    assert!(cli::sample(blocked.finish().await).is_err());
    expect_report(&actions, entries.clone(), false, true).await;

    let slow = UnixStream::connect_addr(&address).await.unwrap();
    let mut queries = JoinSet::new();
    for _ in 0..8 {
        let call = cli::Call::start(&actions);
        queries.spawn(call.finish());
    }
    write_actions(&client, "concurrent diagnostics", 8).await;
    while let Some(output) = queries.join_next().await {
        match cli::sample(output.unwrap()) {
            Ok(current) => assert_eq!(current, entries),
            Err(error) => assert!(cli::busy(&error), "{error}"),
        }
    }
    drop(slow);
    expect_report(&actions, entries, false, false).await;

    owners[0].rejoin(&root);
    expect_report(&actions, status_report(&[(0, 0), (1, 5)]), true, false).await;
    Client::connect(&owners[0])
        .await
        .verify(&blobs[..2], true)
        .await;
    owners[3].rejoin(&root);
    expect_report(&actions, empty, true, false).await;
    Client::connect(&owners[3])
        .await
        .verify(&blobs[2..], true)
        .await;
    authority.crash();

    let membership = actions.join("members.v1");
    let mut bytes = fs::read(&membership).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(&membership, &bytes).unwrap();
    cli::fails(&actions, "invalid membership checksum").await;
    assert_eq!(fs::read(&membership).unwrap(), bytes);
}

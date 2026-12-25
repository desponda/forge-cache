//! A source write outage creates new repair debt while a destination copy is held.
use super::*;
use crate::{POLL, Process, cli};
use serde_json::{Value, json};
use std::{
    convert::Infallible,
    net::{Ipv4Addr, SocketAddrV4},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tokio::{
    net::TcpListener,
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Status, body::Body, codegen::http, transport::Server};
use tower::{ServiceExt, service_fn};

struct WriteOutage {
    port: u16,
    offline: Arc<AtomicBool>,
    refused: Arc<AtomicUsize>,
    server: JoinHandle<()>,
}

impl WriteOutage {
    async fn start(owner: SocketAddrV4) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let upstream = channel(owner);
        let offline = Arc::new(AtomicBool::new(false));
        let refused = Arc::new(AtomicUsize::new(0));
        let blocked = offline.clone();
        let count = refused.clone();
        let proxy = service_fn(move |request: http::Request<Body>| {
            let reject = blocked.load(Ordering::SeqCst)
                && matches!(
                    request.uri().path(),
                    "/google.bytestream.ByteStream/Write"
                        | "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs"
                );
            let upstream = upstream.clone();
            if reject {
                count.fetch_add(1, Ordering::SeqCst);
            }
            async move {
                let reply = if reject {
                    Status::unavailable("fixture source owner write outage").into_http()
                } else {
                    upstream.oneshot(request).await.unwrap_or_else(|error| {
                        Status::unavailable(format!("source owner relay failed: {error}"))
                            .into_http()
                    })
                };
                Ok::<_, Infallible>(reply)
            }
        });
        let server = tokio::spawn(async move {
            Server::builder()
                .concurrency_limit_per_connection(4)
                .serve_with_incoming(proxy, TcpListenerStream::new(listener))
                .await
                .expect("serve source owner fault relay");
        });
        Self {
            port,
            offline,
            refused,
            server,
        }
    }
}

impl Drop for WriteOutage {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn durable_debt(actions: &Path, members: &[u8], expected: &BTreeSet<([u8; 32], u64)>) {
    assert_eq!(fs::read(actions.join("members.v1")).unwrap(), members);
    let store = Store::open_existing(actions, 16 << 20, 1024, 4096).unwrap();
    assert_eq!(
        store.placement_receipt().unwrap(),
        Some((1, Sha256::digest(members).into()))
    );
    let debt: BTreeSet<_> = store.pending_repairs(None).unwrap().into_iter().collect();
    assert_eq!(&debt, expected);
}

async fn wait_for_debt(actions: &Path, generation: u64, expected: &[u64]) {
    timeout(Duration::from_secs(15), async {
        loop {
            let mut command = Process::start(&mut cli(actions, "repair-status"), actions).unwrap();
            let report = match timeout(START, command.wait())
                .await
                .expect("repair status command deadline")
            {
                Ok(report) => report,
                Err(error)
                    if error.to_string().contains("repair status busy")
                        || error
                            .to_string()
                            .contains("action store busy or unavailable") =>
                {
                    sleep(POLL).await;
                    continue;
                }
                Err(error) => panic!("query repair status: {error}"),
            };
            let report: Value = serde_json::from_str(&report).unwrap();
            assert_eq!(report["generation"], generation.to_string(), "{report}");
            let groups = report["groups"].as_array().unwrap();
            assert_eq!(groups.len(), expected.len());
            let exact = groups
                .iter()
                .zip(expected)
                .enumerate()
                .all(|(group, (row, &entries))| {
                    *row == json!({
                        "group": group,
                        "entries": entries,
                        "logical_bytes": entries * BLOB_BYTES as u64,
                    })
                });
            if exact {
                assert_eq!(report["entries"], expected.iter().sum::<u64>());
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .expect("expected repair debt did not converge");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreground_quorums_leave_exact_debt_during_a_held_copy_and_restart() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("authority").unwrap();
    let initial = Placement::initial(1).unwrap();
    let expanded = initial.append(WEIGHT).unwrap();
    let (seed, [[moving, stationary], ..], _) = corpus(&expanded);
    assert!(moving.moves && !stationary.moves && moving.digest.hash < seed[0].digest.hash);
    let sources = std::array::from_fn::<_, 3, _>(|i| {
        owner(&root, &root.store(&format!("source-{i}")).unwrap(), 0)
    });
    let targets = std::array::from_fn::<_, 3, _>(|i| {
        owner(&root, &root.store(&format!("target-{i}")).unwrap(), 0)
    });
    let outage = WriteOutage::start(sources[2].ready.address).await;
    let gate = Gate::start(targets[2].ready.address).await;
    let source_ports = [
        sources[0].ready.address.port(),
        sources[1].ready.address.port(),
        outage.port,
    ];
    let target_ports = [
        targets[0].ready.address.port(),
        targets[1].ready.address.port(),
        gate.port,
    ];
    let mut router = authority(&root, &actions, source_ports, false);
    let client = channel(router.ready.address);
    let ledger_path = root.path().join("acknowledgements");
    let mut ledger = File::create_new(&ledger_path).unwrap();
    File::open(root.path()).unwrap().sync_all().unwrap();
    write(&client, &seed).await;
    record(&mut ledger, &seed);

    let original = fs::read(actions.join("members.v1")).unwrap();
    let (arrived, release) = gate.arm();
    let mut interrupted = grow(&actions, 1, target_ports);
    tokio::select! {
        exit = interrupted.wait() => panic!("growth exited before holding the copy: {exit:?}"),
        kind = timeout(START, arrived) => assert_eq!(kind.unwrap().unwrap(), WriteKind::Stream),
    }
    outage.offline.store(true, Ordering::SeqCst);
    timeout(RPC, async {
        let prior = [(&seed[1], true)];
        tokio::join!(
            write(&client, std::slice::from_ref(&moving)),
            write_stream(&client, &stationary),
            read(&client, &prior),
        );
        record(&mut ledger, &[moving, stationary]);
    })
    .await
    .expect("moving write, unrelated stationary write and read must finish within the RPC budget");
    assert!(outage.refused.load(Ordering::SeqCst) >= 2);
    assert!(
        !release.is_closed(),
        "copy must still be held after foreground acknowledgements"
    );
    assert!(interrupted.poll().unwrap().is_none());
    assert_eq!(fs::read(actions.join("members.v1")).unwrap(), original);

    let exit = router
        .crash(Duration::from_secs(2))
        .expect("kill and reap the authority before releasing the held copy");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    drop((release, ledger, client));
    refusal(interrupted).await;

    let acknowledged = receipts(&ledger_path, 10, &expanded);
    let [moving, stationary] = &acknowledged[8..] else {
        unreachable!("expected two foreground acknowledgements");
    };
    let expected_foreground = [(moving, true), (stationary, true)];
    for source in &sources[..2] {
        read(&channel(source.ready.address), &expected_foreground).await;
    }
    read(
        &channel(sources[2].ready.address),
        &[(moving, false), (stationary, false)],
    )
    .await;
    for target in &targets {
        read(
            &channel(target.ready.address),
            &[(moving, true), (stationary, false)],
        )
        .await;
    }
    let owed = [moving, stationary]
        .into_iter()
        .map(|blob| (Sha256::digest(&blob.bytes).into(), blob.bytes.len() as u64))
        .collect();
    durable_debt(&actions, &original, &owed);

    let reopened = authority(&root, &actions, source_ports, true);
    let client = channel(reopened.ready.address);
    inspect(&actions, 1, &[source_ports], &initial).await;
    let all: Vec<_> = acknowledged.iter().map(|blob| (blob, true)).collect();
    read(&client, &all).await;
    wait_for_debt(&actions, 1, &[2]).await;
    let mut retry = grow(&actions, 1, target_ports);
    timeout(MIGRATION, retry.wait())
        .await
        .expect("retry append deadline")
        .expect("publish with all source inventories and all destination owners available");
    inspect(&actions, 2, &[source_ports, target_ports], &expanded).await;

    // Moving debt is satisfied on the new triple while the stationary debt
    // still waits for the original owner to accept writes again.
    wait_for_debt(&actions, 2, &[1, 0]).await;
    outage.offline.store(false, Ordering::SeqCst);
    wait_for_debt(&actions, 2, &[0, 0]).await;
    read(&client, &all).await;
    let destination_rows: Vec<_> = acknowledged.iter().map(|blob| (blob, blob.moves)).collect();
    let stationary_rows: Vec<_> = acknowledged
        .iter()
        .filter(|blob| !blob.moves)
        .map(|blob| (blob, true))
        .collect();
    for target in &targets {
        read(&channel(target.ready.address), &destination_rows).await;
    }
    for source in &sources {
        read(&channel(source.ready.address), &stationary_rows).await;
    }
    drop(client);
    stop(reopened);
    let store = Store::open_existing(&actions, 16 << 20, 1024, 4096).unwrap();
    assert!(store.pending_repairs(None).unwrap().is_empty());
    sources.into_iter().chain(targets).for_each(stop);
}

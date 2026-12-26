//! Exercise one connected large owner that accepts the complete RPC body but
//! never answers. Both routers can race to repair that same pinned endpoint.
use super::*;
use http_body_util::{BodyExt, Limited};
use std::{
    convert::Infallible,
    net::{Ipv4Addr, SocketAddrV4},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    body::Body,
    codegen::http,
    transport::{Endpoint, Server},
};
use tower::{ServiceExt, service_fn};

const MAX_REQUEST: usize = 32 << 20;

/// A transparent owner endpoint whose first large write drains the body and
/// then remains silent. Hold every repair write so the test can inspect the
/// durable receipt and exact repair ticket before the actual owner stores it.
struct SilentOwner {
    port: u16,
    first_drained: Option<oneshot::Receiver<usize>>,
    repair_arrived: Option<oneshot::Receiver<()>>,
    release_repair: tokio::sync::watch::Sender<bool>,
    server: JoinHandle<()>,
}

impl SilentOwner {
    async fn start(owner: SocketAddrV4) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let endpoint = Endpoint::from_shared(format!("http://{owner}"))
            .unwrap()
            .connect_timeout(Duration::from_secs(1));
        let write_number = Arc::new(AtomicUsize::new(0));
        let (drained_tx, first_drained) = oneshot::channel();
        let (repair_tx, repair_arrived) = oneshot::channel();
        let (release_repair, permit) = tokio::sync::watch::channel(false);
        let drained_signal = Arc::new(Mutex::new(Some(drained_tx)));
        let repair_signal = Arc::new(Mutex::new(Some(repair_tx)));
        let proxy = service_fn(move |request: http::Request<Body>| {
            let is_write = request.uri().path() == "/google.bytestream.ByteStream/Write";
            let index = is_write.then(|| write_number.fetch_add(1, Ordering::SeqCst));
            let endpoint = endpoint.clone();
            let drained_tx = Arc::clone(&drained_signal);
            let repair_tx = Arc::clone(&repair_signal);
            let mut permit = permit.clone();
            async move {
                if index == Some(0) {
                    let mut body = Limited::new(request.into_body(), MAX_REQUEST);
                    let mut total = 0usize;
                    while let Some(frame) = body.frame().await {
                        let frame = match frame {
                            Ok(frame) => frame,
                            Err(_) => {
                                return Ok::<_, Infallible>(
                                    Status::resource_exhausted("fixture upload exceeded bound")
                                        .into_http(),
                                );
                            }
                        };
                        if let Ok(data) = frame.into_data() {
                            total = match total.checked_add(data.len()) {
                                Some(total) if total <= MAX_REQUEST => total,
                                _ => {
                                    return Ok::<_, Infallible>(
                                        Status::resource_exhausted("fixture upload exceeded bound")
                                            .into_http(),
                                    );
                                }
                            };
                        }
                    }
                    if let Some(sender) = drained_tx.lock().unwrap().take() {
                        let _ = sender.send(total);
                    }
                    // The router's normal large-peer deadline cancels this
                    // connected HTTP/2 request. Do not change the client RPC.
                    std::future::pending::<()>().await;
                    unreachable!("a timed out routed request must be dropped")
                }
                // A repair attempt from either router can time out and
                // retry. None may reach the owner before the snapshot.
                if index.is_some() {
                    if let Some(sender) = repair_tx.lock().unwrap().take() {
                        let _ = sender.send(());
                    }
                    if permit.wait_for(|open| *open).await.is_err() {
                        return Ok::<_, Infallible>(
                            Status::unavailable("fixture repair gate closed").into_http(),
                        );
                    }
                }
                let response = endpoint
                    .connect_lazy()
                    .oneshot(request)
                    .await
                    .unwrap_or_else(|_| Status::unavailable("real owner unavailable").into_http());
                Ok(response)
            }
        });
        let server = tokio::spawn(async move {
            Server::builder()
                .concurrency_limit_per_connection(4)
                .serve_with_incoming(proxy, TcpListenerStream::new(listener))
                .await
                .expect("serve silent-owner fixture");
        });
        Self {
            port,
            first_drained: Some(first_drained),
            repair_arrived: Some(repair_arrived),
            release_repair,
            server,
        }
    }

    async fn first_drained(&mut self) -> usize {
        timeout(RPC, self.first_drained.take().unwrap())
            .await
            .expect("silent owner did not receive complete RPC body")
            .expect("silent owner fixture stopped")
    }

    async fn hold_repair(&mut self) {
        timeout(REPAIR, self.repair_arrived.take().unwrap())
            .await
            .expect("repair did not reach the same pinned owner")
            .expect("silent owner fixture stopped");
    }

    fn release_repair(&self) {
        self.release_repair.send(true).expect("repair gate closed");
    }
}

impl Drop for SilentOwner {
    fn drop(&mut self) {
        self.server.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires three local voters, three dedicated owners and FORGE_TEST_QUORUM_LARGE_LOSS=1"]
async fn connected_silent_large_owner_gets_ticket_then_repairs_same_pin() -> Result<()> {
    assert!(matches!(
        std::env::var("FORGE_TEST_QUORUM_LARGE_LOSS").as_deref(),
        Ok("1")
    ));
    timeout(TRIAL, exercise_silent_owner()).await?
}

async fn exercise_silent_owner() -> Result<()> {
    let root = TestRoot::new()?;
    let voters = Voters::start(&root).await?;
    let dirs = [
        root.store("silent-owner-0")?,
        root.store("silent-owner-1")?,
        root.store("silent-owner-2")?,
    ];
    let owners = [
        owner(&root, &dirs[0], 0, false)?,
        owner(&root, &dirs[1], 0, false)?,
        owner(&root, &dirs[2], 0, false)?,
    ];
    let actual_ports = owners
        .each_ref()
        .map(|service| service.ready.address.port());
    let pins = [
        owner_pin(connect(owners[0].ready.address).await, None).await,
        owner_pin(connect(owners[1].ready.address).await, None).await,
        owner_pin(connect(owners[2].ready.address).await, None).await,
    ];
    assert!(pins[0] != pins[1] && pins[0] != pins[2] && pins[1] != pins[2]);
    let mut silent = SilentOwner::start(owners[2].ready.address).await;
    let ports = [actual_ports[0], actual_ports[1], silent.port];

    let config = root.path().join("quorum.conf");
    assert!(
        run(command("quorum-init-large")
            .arg(&config)
            .arg(voters.ports())
            .arg(triple(ports)))?
        .is_empty()
    );
    let bootstrap = fs::read(&config)?;
    let spool_a = root.store("silent-spool-a")?.canonicalize()?;
    let spool_b = root.store("silent-spool-b")?.canonicalize()?;
    let first = router(&root, &config, &spool_a, 0)?;
    let second = router(&root, &config, &spool_b, 0)?;
    let a = connect(first.ready.address).await;
    let b = connect(second.ready.address).await;

    // The proxy is a real owner endpoint for the entire lifetime. Its typed
    // large-owner capability advertises the same pinned identity as owner 2.
    owner_pin(
        connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, silent.port)).await,
        Some(&pins[2]),
    )
    .await;
    let blob = Blob::new(79, SIZE);
    let mut uploader = client(a.clone());
    let (received, committed) = tokio::join!(
        silent.first_drained(),
        protocol::write_result(&mut uploader, &blob)
    );
    assert!(
        received >= SIZE,
        "incomplete encoded upload body: {received}"
    );
    let committed = committed?;
    assert_eq!(committed, SIZE as i64, "exact two-owner acknowledgement");
    silent.hold_repair().await;

    assert_eq!(report(&config, ports, 1, 0)?["repairs"], 1);
    let pending = Cut::read(&voters)?;
    pending.check(&[&blob], Some(&blob), &[], &bootstrap)?;

    // Read both acknowledged copies directly and through a second router
    // while every repair to the third owner is still held.
    let mut first_copy = client(connect(owners[0].ready.address).await);
    let mut second_copy = client(connect(owners[1].ready.address).await);
    read(&mut first_copy, Some(&pins[0]), &blob).await;
    read(&mut second_copy, Some(&pins[1]), &blob).await;
    let mut held_owner = client(connect(owners[2].ready.address).await);
    status(&mut held_owner, Some(&pins[2]), &blob, false).await;
    read(&mut client(b.clone()), None, &blob).await;

    silent.release_repair();
    let deadline = Instant::now() + REPAIR;
    loop {
        let current = report(&config, ports, 1, 0)?;
        match current["repairs"].as_u64() {
            Some(0) => break,
            Some(1) => {}
            _ => panic!("unexpected repair state: {current}"),
        }
        assert!(
            Instant::now() < deadline,
            "same-pin large repair did not converge"
        );
        sleep(Duration::from_millis(200)).await;
    }
    let repaired = Cut::read(&voters)?;
    repaired.check(&[&blob], None, &[], &bootstrap)?;
    assert_eq!(repaired.receipt(&blob), pending.receipt(&blob));
    let mut repaired_owner = client(connect(owners[2].ready.address).await);
    owner_pin(connect(owners[2].ready.address).await, Some(&pins[2])).await;
    read(&mut repaired_owner, Some(&pins[2]), &blob).await;

    let action_key = Blob::new(80, 41);
    let result = action(&blob);
    assert_eq!(publish(&a, &action_key, &result).await?, result);
    assert_eq!(lookup(&b, &action_key).await?, result);
    let complete = Cut::read(&voters)?;
    complete.check(&[&blob], None, &[&action_key], &bootstrap)?;
    assert_eq!(complete.receipt(&blob), pending.receipt(&blob));

    drop((a, b));
    stop(second)?;
    stop(first)?;
    for service in owners {
        stop(service)?;
    }
    voters.stop().await;
    Ok(())
}

//! A moving digest owes a copy before the first expansion attempt. Keep its
//! third source inventory readable while preventing that owner from healing.
use super::*;
use std::{
    convert::Infallible,
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Status, body::Body, codegen::http, transport::Server};
use tower::{ServiceExt, service_fn};

const BLOCKED_WRITE: &str = "fixture owner write refused";

// The real owners still answer discovery, inventory and read requests with
// their own pins. Only write RPCs are refused, before any body is forwarded.
struct WriteGate {
    port: u16,
    writable: Arc<AtomicBool>,
    refusals: Arc<AtomicUsize>,
    server: JoinHandle<()>,
}

impl WriteGate {
    async fn start(owner: SocketAddrV4) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let upstream = channel(owner);
        let writable = Arc::new(AtomicBool::new(false));
        let refusals = Arc::new(AtomicUsize::new(0));
        let enabled = Arc::clone(&writable);
        let count = Arc::clone(&refusals);
        let proxy = service_fn(move |request: http::Request<Body>| {
            let blocks = matches!(
                request.uri().path(),
                "/google.bytestream.ByteStream/Write"
                    | "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs"
            ) && !enabled.load(Ordering::SeqCst);
            if blocks {
                count.fetch_add(1, Ordering::SeqCst);
            }
            let upstream = upstream.clone();
            async move {
                let reply = if blocks {
                    Status::unavailable(BLOCKED_WRITE).into_http()
                } else {
                    upstream.oneshot(request).await.unwrap_or_else(|error| {
                        Status::unavailable(format!("fixture relay failed: {error}")).into_http()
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
                .expect("serve fixture write gate");
        });
        Self {
            port,
            writable,
            refusals,
            server,
        }
    }
}

impl Drop for WriteGate {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn repair_snapshot(actions: &Path, generation: u64, group: usize, bytes: u64) -> u64 {
    loop {
        let output = match cli("repair-status", actions, &[], STOP).await {
            Ok(output) => output,
            Err(error)
                if error.to_string().contains("repair status busy")
                    || error
                        .to_string()
                        .contains("action store busy or unavailable") =>
            {
                sleep(POLL).await;
                continue;
            }
            Err(error) => panic!("read repair status: {error}"),
        };
        let report: Value = serde_json::from_str(&output).unwrap();
        assert_eq!(report["version"], 1, "{report}");
        assert_eq!(report["generation"], generation.to_string(), "{report}");
        let entries = report["entries"].as_u64().expect("repair count");
        assert!(entries <= 1, "{report}");
        assert_eq!(report["logical_bytes"], entries * bytes, "{report}");
        let groups: Vec<_> = (0..generation as usize)
            .map(|i| {
                let count = if i == group { entries } else { 0 };
                json!({ "group": i, "entries": count, "logical_bytes": count * bytes })
            })
            .collect();
        assert_eq!(report["groups"], json!(groups), "{report}");
        return entries;
    }
}

fn assert_durable(actions: &Path, generation: u64, members: &[u8], expected: &[([u8; 32], u64)]) {
    assert_eq!(fs::read(actions.join("members.v1")).unwrap(), members);
    let store =
        Store::open_existing(actions, 16 << 20, 1024, 4096).expect("reopen the stopped authority");
    assert_eq!(
        store.placement_receipt().unwrap(),
        Some((generation, Sha256::digest(members).into()))
    );
    assert_eq!(store.pending_repairs(None).unwrap(), expected);
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("actions").unwrap();
    let initial = Placement::initial(1).unwrap();
    let expanded = initial.append(WEIGHT).unwrap();
    let (_, blob, _, _) = corpus(&expanded);
    assert_eq!(initial.route(&blob.key), 0);
    assert_eq!(expanded.route(&blob.key), 1);
    let size = blob.bytes.len() as u64;

    let sources = Group::start(&root, 0);
    let targets = Group::start(&root, 1);
    let missing = WriteGate::start(sources.owners[2].ready.address).await;
    let fault = WriteGate::start(targets.owners[0].ready.address).await;
    let mut old_ports = sources.ports();
    old_ports[2] = missing.port;
    let mut new_ports = targets.ports();
    new_ports[0] = fault.port;
    let groups = [old_ports, new_ports];
    let [a, b, c] = new_ports;
    let args = ["1".to_owned(), WEIGHT.to_string(), format!("{a},{b},{c}")];

    let mut authority = start_authority(&root, &actions, 0, &groups[..1]);
    let address = authority.ready.address;
    let routed = channel(address);
    let previous = fs::read(actions.join("members.v1")).unwrap();
    inspect(&actions, 1, &groups[..1], &initial).await;
    upload(&routed, &blob).await;
    assert!(missing.refusals.load(Ordering::SeqCst) > 0);
    sources.verify(2, &[(&blob, true)]).await;
    let third_source = channel(sources.owners[2].ready.address);
    read(&third_source, &[(&blob, false)]).await;
    assert_eq!(repair_snapshot(&actions, 1, 0, size).await, 1);

    let failed = cli("grow-live", &actions, &args, GROW).await.unwrap_err();
    assert!(
        failed.to_string().contains("live growth refused")
            && failed.to_string().contains(BLOCKED_WRITE),
        "{failed}"
    );
    assert!(fault.refusals.load(Ordering::SeqCst) > 0);
    inspect(&actions, 1, &groups[..1], &initial).await;
    read(&routed, &[(&blob, true)]).await;
    assert_eq!(repair_snapshot(&actions, 1, 0, size).await, 1);
    crash(&mut authority);
    assert_durable(&actions, 1, &previous, &[(blob.key, size)]);

    authority = start_authority(&root, &actions, address.port(), &groups[..1]);
    assert_eq!(authority.ready.address, address);
    assert_eq!(repair_snapshot(&actions, 1, 0, size).await, 1);
    read(&third_source, &[(&blob, false)]).await;

    // Remove only the destination fault. The old worker cannot satisfy
    // the preexisting obligation on its own map, even after restart.
    fault.writable.store(true, Ordering::SeqCst);
    let report = cli("grow-live", &actions, &args, GROW)
        .await
        .expect("retry with all three destination writers available");
    assert!(
        report
            .split_ascii_whitespace()
            .any(|item| item == "moved=1")
    );
    inspect(&actions, 2, &groups, &expanded).await;
    let committed = fs::read(actions.join("members.v1")).unwrap();
    assert_ne!(previous, committed);
    targets.verify(3, &[(&blob, true)]).await;
    read(&third_source, &[(&blob, false)]).await;
    read(&channel(address), &[(&blob, true)]).await;

    timeout(REPAIR, async {
        while repair_snapshot(&actions, 2, 1, size).await != 0 {
            sleep(POLL).await;
        }
    })
    .await
    .expect("new placement must drain the preexisting repair debt");
    crash(&mut authority);
    assert_durable(&actions, 2, &committed, &[]);
    sources.stop();
    targets.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preexisting_moving_debt_survives_abort_and_retires_on_the_new_triple() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("preexisting debt handoff fixture deadline");
}

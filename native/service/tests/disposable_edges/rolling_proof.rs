//! Adoption invalidates action proofs that crossed the lost CAS slot.
use super::*;
use serde_json::Value;
use std::{
    convert::Infallible,
    fs,
    sync::{Arc, Mutex},
};
use tokio::{net::TcpListener as AsyncListener, sync::oneshot, task::JoinHandle};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Status,
    body::Body,
    codegen::http,
    transport::{Endpoint, Server},
};
use tower::{ServiceExt, service_fn};

type Hold = (oneshot::Sender<()>, oneshot::Receiver<()>);

struct ReadGate {
    holds: Arc<Mutex<Vec<Hold>>>,
    proxy: JoinHandle<()>,
}

impl ReadGate {
    async fn start(port: u16, upstream: &Service) -> Self {
        let listener = AsyncListener::bind(("127.0.0.1", port)).await.unwrap();
        let upstream = Endpoint::from_shared(format!("http://{}", upstream.ready.address))
            .unwrap()
            .connect_lazy();
        let holds = Arc::new(Mutex::new(Vec::<Hold>::new()));
        let queued = holds.clone();
        let proxy = service_fn(move |request: http::Request<Body>| {
            let hold = (request.uri().path() == "/google.bytestream.ByteStream/Read")
                .then(|| queued.lock().unwrap().pop())
                .flatten();
            let upstream = upstream.clone();
            async move {
                if let Some((arrived, release)) = hold {
                    let _ = arrived.send(());
                    if !matches!(timeout(RPC, release).await, Ok(Ok(()))) {
                        return Ok::<_, Infallible>(
                            Status::unavailable("fixture read gate closed").into_http(),
                        );
                    }
                }
                let reply = upstream
                    .oneshot(request)
                    .await
                    .unwrap_or_else(|_| Status::unavailable("fixture upstream closed").into_http());
                Ok(reply)
            }
        });
        let proxy = tokio::spawn(async move {
            Server::builder()
                .serve_with_incoming(proxy, TcpListenerStream::new(listener))
                .await
                .expect("serve survivor read gate");
        });
        Self { holds, proxy }
    }

    fn arm(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (arrived, arrival) = oneshot::channel();
        let (release, held) = oneshot::channel();
        self.holds.lock().unwrap().push((arrived, held));
        (arrival, release)
    }
}

impl Drop for ReadGate {
    fn drop(&mut self) {
        self.proxy.abort();
    }
}

async fn exercise() {
    let Shards {
        root,
        layout,
        cas_pins,
        cas_ports,
        cas_dirs,
        cas: [lost, survivor],
        actions,
        ..
    } = start_shards();

    // Retain the real survivor's store, pin and public port. Only its
    // test-side endpoint is relayed. No service policy is mocked.
    let [upstream, replacement] = restart_ports::reserve().unwrap();
    stop(survivor);
    let survivor = owner(&root, &cas_dirs[1], restart_ports::release(upstream));
    let gate = ReadGate::start(cas_ports[1], &survivor).await;
    let candidate_dir = root.store("proof-replacement").unwrap();
    let candidate_pin = prepare(&candidate_dir);
    let candidate_port = restart_ports::release(replacement);
    let replacement = owner(&root, &candidate_dir, candidate_port);
    let candidate = format!("{candidate_port}={candidate_pin}");

    let mut roots = ["proof-a", "proof-b"].map(|name| root.path().join(name));
    let mut ids = roots.each_ref().map(|path| {
        setup(fleet_command("init", &layout, path).args(["--rolling", "2"]))
            .trim_end()
            .to_owned()
    });
    assert_ne!(ids[0], ids[1]);
    if ids[1] < ids[0] {
        ids.swap(0, 1);
        roots.swap(0, 1);
    }
    let members = ids.join(",");
    let [fleet, other] = roots.each_ref().map(|path| {
        setup(fleet_command("bind", &layout, path).arg(&members))
            .trim_end()
            .to_owned()
    });
    assert_eq!(fleet, other);
    let cli = |i: usize, verb| fleet_command(verb, &layout, &roots[i]);
    let edges = [0, 1].map(|i| {
        let mut cmd = cli(i, "edge");
        cmd.args(["0", "--fleet", &fleet])
            .env("FORGE_DIRECTORY_OUTPUTS", "1");
        root.start(cmd, START).expect("rolling edge ready")
    });
    let [a, b] = edges.each_ref().map(Client::new);
    let save = |i, label, text: String| {
        let path = root.path().join(format!("{label}-{i}.json"));
        fs::write(&path, &text).unwrap();
        (path, serde_json::from_str::<Value>(&text).unwrap())
    };
    let [(left, genesis), (right, peer)] =
        [0, 1].map(|i| save(i, "active", setup(&mut cli(i, "status"))));
    assert_eq!(genesis["generation"], 0);
    assert_eq!(genesis["phase"], "active");
    assert_eq!(genesis["head_sha256"], peer["head_sha256"]);
    let head = genesis["head_sha256"].as_str().unwrap();

    // Descriptors are always proved before leaves. Arrival at the gated
    // survivor therefore proves the now-lost descriptor already verified.
    let leaf = Blob::new(&on_slot(1, |n| {
        format!("rolling proof leaf {n}").into_bytes()
    }));
    let descriptor = tree(&leaf);
    let hit_key = digest(b"rolling stale lookup");
    let new_key = digest(b"rolling stale update");
    let healthy_key = digest(b"rolling unaffected lookup");
    let healthy = action_result(&[&leaf], None);
    let affected = api::ActionResult {
        output_directories: vec![api::OutputDirectory {
            path: "out".into(),
            tree_digest: Some(digest(&descriptor.data)),
            is_topologically_sorted: true,
            ..Default::default()
        }],
        ..Default::default()
    };
    a.put(&[&descriptor, &leaf]).await;
    assert_eq!(a.update(&hit_key, &affected).await.unwrap(), affected);
    assert_eq!(a.update(&healthy_key, &healthy).await.unwrap(), healthy);
    assert_eq!(b.action(&hit_key).await.unwrap(), affected);
    miss(&b, &new_key).await;

    let (get_arrived, get_release) = gate.arm();
    let (put_arrived, put_release) = gate.arm();
    let replace = async {
        timeout(RPC, async {
            get_arrived.await.expect("first proof reached the survivor");
            put_arrived
                .await
                .expect("second proof reached the survivor");
        })
        .await
        .expect("both proofs acquired old-route evidence");
        lose(lost).await;
        let propose = |i| {
            let mut cmd = cli(i, "replace");
            cmd.args([head, "0", &cas_pins[0], &candidate])
                .args([&left, &right]);
            cmd
        };
        let (proposal, first) = save(0, "prepared", setup(&mut propose(0)));
        let (_, second) = save(1, "prepared", setup(propose(1).arg(&proposal)));
        assert_eq!(first["generation"], 1);
        assert_eq!(first["phase"], "prepared");
        assert_eq!(second["head_sha256"], first["head_sha256"]);
        assert_eq!(second["phase"], "prepared");
        assert_ne!(first["head_sha256"], head);
        get_release.send(()).expect("first proof still held");
        put_release.send(()).expect("second proof still held");
        (proposal, first["head_sha256"].as_str().unwrap().to_owned())
    };
    let (get, update, (proposal, prepared_head)) =
        tokio::join!(a.action(&hit_key), a.update(&new_key, &affected), replace);

    // Restore the exact missing content so a hidden stale publication
    // would become readable. The old record must become readable again.
    let second = root.path().join("prepared-1.json");
    let (active, _) = save(
        0,
        "activated",
        setup(
            cli(0, "activate")
                .arg(&prepared_head)
                .args([&proposal, &second]),
        ),
    );
    setup(
        cli(1, "activate")
            .arg(&prepared_head)
            .args([&active, &second]),
    );
    Client::new(&replacement)
        .read(&[&descriptor], &[Code::NotFound])
        .await;
    b.put(&[&descriptor]).await;
    assert_eq!(b.action(&hit_key).await.unwrap(), affected);
    assert_eq!(a.action(&healthy_key).await.unwrap(), healthy);
    assert_eq!(b.action(&healthy_key).await.unwrap(), healthy);
    let published = b.action(&new_key).await;

    assert!(
        matches!(&get, Err(status) if status.code() == Code::NotFound)
            && matches!(&update, Err(status) if status.code() == Code::FailedPrecondition)
            && matches!(&published, Err(status) if status.code() == Code::NotFound),
        "stale lookup: {get:?}; stale update: {update:?}; record after refill: {published:?}"
    );

    drop((a, b, gate));
    for service in edges
        .into_iter()
        .chain(actions)
        .chain([survivor, replacement])
    {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_replacement_invalidates_held_action_proofs() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("rolling proof fixture deadline");
}

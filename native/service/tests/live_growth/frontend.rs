//! Two consecutive live appends through a persistent frontend connection.

#[allow(dead_code)]
#[path = "../support/growth_process.rs"]
mod bounded_child;

use super::{
    Blob, Gate, MIGRATION, Placement, RPC, START, Service, TestRoot, WEIGHT, action_at, channel,
    cli, copy_dispatched, grow, inspect, owner, read, router, stop, write, write_stream,
};
use crate::{
    cas_dir::Dir,
    restart_ports::{release, reserve},
    wire::{
        build::bazel::remote::execution::v2::{
            ActionResult, Digest, UpdateActionResultRequest, action_cache_client::ActionCacheClient,
        },
        google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient},
    },
};
use hyper_util::rt::TokioIo;
use sha2::{Digest as _, Sha256};
use std::{
    fs, io,
    net::{SocketAddrV4, TcpListener},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};
use tonic::transport::{Channel, Endpoint};
use tower::service_fn;

const BLOB_BYTES: usize = 4096;

struct Frontend {
    child: bounded_child::Process,
    rpc: SocketAddrV4,
    metrics: SocketAddrV4,
}

impl Frontend {
    async fn start(authority_port: u16) -> Self {
        let root = Arc::new(Dir::new());
        fs::set_permissions(&root.0, fs::Permissions::from_mode(0o700)).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command
            .env_clear()
            .env("FORGE_FRONTEND_RAM_BYTES", BLOB_BYTES.to_string())
            .env("FORGE_FRONTEND_METRICS_PORT", "0")
            .current_dir(&root.0)
            .stdin(Stdio::null())
            .args(["frontend", &authority_port.to_string(), "0"]);
        let child = bounded_child::Process::start(&root, "RAM frontend", command);
        let (rpc, metrics) = timeout(START, async {
            loop {
                if let Some(exit) = child.try_output() {
                    panic!("frontend exited before readiness: {exit:?}");
                }
                let stdout = child.stdout();
                if let Some(line) = stdout.split_inclusive(|byte| *byte == b'\n').next()
                    && line.ends_with(b"\n")
                {
                    let (rpc, metrics) = std::str::from_utf8(line)
                        .unwrap()
                        .trim_end()
                        .split_once(" metrics=")
                        .expect("frontend must announce its metrics listener");
                    let parse = |value: &str| {
                        let address: SocketAddrV4 = value.parse().unwrap();
                        assert!(address.ip().is_loopback() && address.port() != 0);
                        address
                    };
                    return (parse(rpc), parse(metrics));
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("frontend readiness deadline");
        Self {
            child,
            rpc,
            metrics,
        }
    }

    async fn connect_once(&self) -> Channel {
        let address = self.rpc;
        let mut socket = Some(
            timeout(RPC, TcpStream::connect(address))
                .await
                .expect("frontend socket deadline")
                .expect("connect to frontend"),
        );
        Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .timeout(RPC)
            .connect_timeout(RPC)
            .connect_with_connector(service_fn(move |_| {
                let next = socket.take();
                async move {
                    next.map(TokioIo::new)
                        .ok_or_else(|| io::Error::other("unexpected frontend reconnect"))
                }
            }))
            .await
            .expect("establish non-reconnecting frontend channel")
    }

    async fn assert_cache(&self, hits: u64) {
        let response = timeout(RPC, async {
            let address = self.metrics;
            let mut socket = TcpStream::connect(address).await.unwrap();
            socket
                .write_all(format!("GET /metrics HTTP/1.0\r\nHost: {address}\r\n\r\n").as_bytes())
                .await
                .unwrap();
            let mut response = String::new();
            socket
                .take(4097)
                .read_to_string(&mut response)
                .await
                .unwrap();
            assert!(response.len() <= 4096, "oversized frontend metrics");
            response
        })
        .await
        .expect("frontend metrics deadline");
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        assert_eq!(headers.split_whitespace().nth(1), Some("200"), "{headers}");
        let metric = |name: &str| -> u64 {
            body.lines()
                .find_map(|line| {
                    let (label, value) = line.split_once(' ')?;
                    (label == name).then(|| value.parse().unwrap())
                })
                .unwrap_or_else(|| panic!("missing frontend metric {name}"))
        };
        assert_eq!(metric("forge_cache_frontend_ram_hits_total"), hits);
        assert_eq!(metric("forge_cache_frontend_ram_verified_fills_total"), 1);
        assert_eq!(
            metric("forge_cache_frontend_ram_resident_bytes"),
            BLOB_BYTES as u64
        );
    }
}

struct Group {
    dirs: [PathBuf; 3],
    services: [Service; 3],
    gate: Option<Gate>,
}

impl Group {
    async fn start(
        root: &TestRoot,
        name: &str,
        gate_last: bool,
        listeners: [TcpListener; 3],
    ) -> Self {
        let dirs = std::array::from_fn(|i| root.store(&format!("{name}-{i}")).unwrap());
        let mut listeners = listeners.into_iter();
        let services = dirs
            .each_ref()
            .map(|dir| owner(root, dir, release(listeners.next().unwrap())));
        let gate = if gate_last {
            Some(Gate::start(services[2].ready.address).await)
        } else {
            None
        };
        Self {
            dirs,
            services,
            gate,
        }
    }

    fn ports(&self) -> [u16; 3] {
        let mut ports = self
            .services
            .each_ref()
            .map(|service| service.ready.address.port());
        if let Some(gate) = &self.gate {
            ports[2] = gate.port;
        }
        ports
    }

    fn strict_reopen(self, root: &TestRoot) -> Self {
        let existing = self
            .services
            .each_ref()
            .map(|service| service.ready.address.port());
        self.services.into_iter().for_each(stop);
        let services = std::array::from_fn(|i| {
            let mut command = root.owner(&self.dirs[i], existing[i]);
            command
                .env("FORGE_PREFILL_SOURCE", "1")
                .env("FORGE_REQUIRE_EXISTING_STORE", "1");
            let service = root.start(command, START).expect("strictly reopen owner");
            assert_eq!(service.ready.address.port(), existing[i]);
            service
        });
        Self { services, ..self }
    }
}

fn choose(tag: u8, plans: [&Placement; 2], routes: [usize; 2]) -> Blob {
    for nonce in 0..1024_u32 {
        let mut bytes = vec![tag; BLOB_BYTES];
        bytes[..4].copy_from_slice(&nonce.to_le_bytes());
        let key: [u8; 32] = Sha256::digest(&bytes).into();
        if plans.map(|model| model.route(&key)) == routes {
            return Blob {
                digest: Digest {
                    hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
                    size_bytes: BLOB_BYTES as i64,
                },
                bytes,
                moves: routes[0] != 0,
            };
        }
    }
    panic!("no synthetic object for placement history {routes:?}");
}

async fn stream_exact(channel: &Channel, blob: &Blob) {
    timeout(RPC, async {
        let mut frames = ByteStreamClient::new(channel.clone())
            .read(ReadRequest {
                resource_name: format!("blobs/{}/{}", blob.digest.hash, blob.digest.size_bytes),
                ..Default::default()
            })
            .await
            .expect("frontend ByteStream read")
            .into_inner();
        let mut remaining = blob.bytes.as_slice();
        while let Some(frame) = frames.message().await.expect("read frontend frame") {
            let payload: &[u8] = frame.data.as_ref();
            remaining = remaining
                .strip_prefix(payload)
                .expect("frontend returned wrong or excess bytes");
        }
        assert!(
            remaining.is_empty(),
            "frontend returned an incomplete payload"
        );
    })
    .await
    .expect("frontend ByteStream read deadline");
}

async fn publish_action(client: &Channel, name: &[u8], output: &Blob) -> (Digest, ActionResult) {
    let key = Digest {
        hash: format!("{:x}", Sha256::digest(name)),
        size_bytes: name.len() as i64,
    };
    let action = ActionResult {
        stdout_digest: Some(output.digest.clone()),
        exit_code: 4,
        ..Default::default()
    };
    let actual = ActionCacheClient::new(client.clone())
        .update_action_result(UpdateActionResultRequest {
            action_digest: Some(key.clone()),
            action_result: Some(action.clone()),
            digest_function: 1,
            ..Default::default()
        })
        .await
        .expect("publish new action through persistent frontend channel")
        .into_inner();
    assert_eq!(actual, action);
    (key, action)
}

async fn append_through_frontend(
    authority: &Path,
    generation: u64,
    target: &Group,
    client: &Channel,
    hot: &Blob,
    moving: &Blob,
) {
    let (arrived, release) = target.gate.as_ref().unwrap().arm();
    let mut growth = grow(authority, generation, target.ports());
    copy_dispatched(&mut growth, arrived).await;
    tokio::join!(stream_exact(client, hot), write_stream(client, moving));
    release
        .send(())
        .expect("release copy after frontend read and write");
    timeout(MIGRATION, growth.wait())
        .await
        .expect("live append deadline")
        .expect("publish live append");
}

async fn read_from_new_edge(
    root: &TestRoot,
    authority: &Path,
    port: u16,
    action: &(Digest, ActionResult),
) {
    let mut command = cli(authority, "cluster-edge");
    command.arg("0").arg(port.to_string());
    let edge = root
        .start(command, START)
        .expect("attach to expanded authority");
    action_at(&channel(edge.ready.address), &action.0, &action.1).await;
    stop(edge);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persistent_ram_frontend_and_fresh_edges_survive_two_live_appends() {
    let root = TestRoot::new().unwrap();
    let [router_listener, owner_listeners @ ..] =
        reserve::<10>().expect("reserve ports for the restarted authority and owners");
    let mut owner_listeners = owner_listeners.into_iter();
    let mut next_group = || std::array::from_fn(|_| owner_listeners.next().unwrap());
    let authority = root.store("frontend-authority").unwrap();
    let one = Placement::initial(1).unwrap();
    let two = one.append(WEIGHT).unwrap();
    let three = two.append(WEIGHT).unwrap();
    let plans = [&two, &three];
    let seed = [
        choose(1, plans, [0, 0]),
        choose(2, plans, [1, 2]),
        choose(3, plans, [0, 2]),
        choose(4, plans, [1, 1]),
    ];
    let hot = &seed[0];
    let first_live = choose(5, plans, [1, 2]);
    let second_live = choose(6, plans, [1, 2]);
    let post_cutover = choose(7, plans, [0, 2]);

    let source = Group::start(&root, "source", false, next_group()).await;
    let original = router(
        &root,
        &authority,
        release(router_listener),
        &[source.ports()],
    );
    let port = original.ready.address.port();
    let frontend = Frontend::start(port).await;
    let client = frontend.connect_once().await;
    write(&client, &seed).await;
    stream_exact(&client, hot).await;
    frontend.assert_cache(0).await;

    let first = Group::start(&root, "append-one", true, next_group()).await;
    append_through_frontend(&authority, 1, &first, &client, hot, &first_live).await;
    inspect(&authority, 2, &[source.ports(), first.ports()], &two).await;
    stream_exact(&client, hot).await;
    frontend.assert_cache(2).await;
    for owner in &first.services {
        read(
            &channel(owner.ready.address),
            &[(&seed[1], true), (&first_live, true)],
        )
        .await;
    }
    let first_action = publish_action(&client, b"gen2 frontend action", &first_live).await;
    read_from_new_edge(&root, &authority, port, &first_action).await;

    let second = Group::start(&root, "append-two", true, next_group()).await;
    let layout = [source.ports(), first.ports(), second.ports()];
    append_through_frontend(&authority, 2, &second, &client, hot, &second_live).await;
    inspect(&authority, 3, &layout, &three).await;
    stream_exact(&client, hot).await;
    frontend.assert_cache(4).await;
    write_stream(&client, &post_cutover).await;
    let second_action = publish_action(&client, b"gen3 frontend action", &post_cutover).await;
    action_at(&client, &first_action.0, &first_action.1).await;
    read_from_new_edge(&root, &authority, port, &second_action).await;

    drop(client);
    frontend.child.crash(START);
    stop(original);
    let groups = [source, first, second].map(|group| group.strict_reopen(&root));
    let mut command = root.router(&authority, port, &layout);
    command
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_MIRROR_ACKS", "3");
    let reopened = root
        .start(command, START)
        .expect("strictly reopen generation 3");
    assert_eq!(reopened.ready.address.port(), port);
    inspect(&authority, 3, &layout, &three).await;
    let reopened_channel = channel(reopened.ready.address);
    let all = seed
        .iter()
        .chain([&first_live, &second_live, &post_cutover]);
    let acknowledged = all.clone().map(|blob| (blob, true)).collect::<Vec<_>>();
    read(&reopened_channel, &acknowledged).await;
    for (key, action) in [&first_action, &second_action] {
        action_at(&reopened_channel, key, action).await;
    }
    for (group_index, group) in groups.iter().enumerate() {
        let mut expected = all
            .clone()
            .filter_map(|blob| {
                let digest = Sha256::digest(&blob.bytes).into();
                (three.route(&digest) == group_index).then_some((blob, true))
            })
            .collect::<Vec<_>>();
        if group_index != 2 {
            expected.push((&post_cutover, false));
        }
        for owner in &group.services {
            read(&channel(owner.ready.address), &expected).await;
        }
    }
    stop(reopened);

    // A supervisor can keep the same command for future generations.
    let mut restart = cli(&authority, "cluster-current");
    restart.arg(port.to_string());
    let current = root
        .start(restart, START)
        .expect("follow committed placement without static arguments");
    let channel = channel(current.ready.address);
    read(&channel, &acknowledged).await;
    action_at(&channel, &second_action.0, &second_action.1).await;
    stop(current);
    for group in groups {
        group.services.into_iter().for_each(stop);
    }
}

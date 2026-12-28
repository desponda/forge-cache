//! Public rolling CLI with mixed-size CAS data, independent roots and fixed edge sessions.
#[path = "large_rolling/cycle.rs"]
mod cycle;
#[path = "large_rolling/repeated.rs"]
mod repeated;

use super::{
    large_fixture::{
        assert_empty, edge_command, inventory_owner, large_owner, prepare_large, refused,
    },
    large_held::{wait_for_prefix, watched_edge},
    rolling_support::Fleet,
    *,
};
use hyper_util::rt::TokioIo;
use placement_oracle::Placement;
use sha2::{Digest as _, Sha256};
use std::{fs, io, sync::Mutex};
use tonic::{
    Request,
    transport::{Channel, Endpoint},
};
use wire::google::bytestream::{ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient};

const FRAME: usize = 64 << 10;
const SIZE: usize = (16 << 20) + 1;
const MAX_SIZE: usize = 128 << 20;
const TRANSFER: Duration = Duration::from_secs(35);

fn payload(size: usize, tail: u8, before: &Placement, after: &Placement) -> api::Digest {
    let mut hash = Sha256::new();
    let zeros = [0; FRAME];
    for offset in (0..size - 1).step_by(FRAME) {
        hash.update(&zeros[..FRAME.min(size - 1 - offset)]);
    }
    hash.update([tail]);
    let key: [u8; 32] = hash.finalize().into();
    assert_eq!((before.route(&key), after.route(&key)), (1, 2));
    api::Digest {
        hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
        size_bytes: size as i64,
    }
}

struct Stream {
    rpc: ByteStreamClient<Channel>,
    pin: Option<String>,
}

impl Stream {
    async fn single(service: &Service, pin: Option<&str>) -> Self {
        let addr = service.ready.address;
        let socket = timeout(START, TcpStream::connect(addr))
            .await
            .unwrap()
            .unwrap();
        let socket = Mutex::new(Some(socket));
        let dial = tower::service_fn(move |_| {
            let socket = socket.lock().unwrap().take();
            async move {
                socket
                    .map(TokioIo::new)
                    .ok_or_else(|| io::Error::other("unexpected second TCP connection"))
            }
        });
        let channel = timeout(
            START,
            Endpoint::from_shared(format!("http://{addr}"))
                .unwrap()
                .connect_with_connector(dial),
        )
        .await
        .expect("HTTP/2 connection deadline")
        .expect("exactly one connection to fixture");
        Self {
            rpc: ByteStreamClient::new(channel),
            pin: pin.map(|value| format!("large-v1.{value}")),
        }
    }

    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request.set_timeout(TRANSFER);
        if let Some(pin) = &self.pin {
            request
                .metadata_mut()
                .insert("x-forge-static-replica-v1", pin.parse().unwrap());
        }
        request
    }

    async fn upload(&mut self, key: &api::Digest, tail: u8) {
        let size = usize::try_from(key.size_bytes).unwrap();
        let resource = format!("uploads/rolling/blobs/{}/{size}", key.hash);
        let frames = (0..size)
            .step_by(FRAME)
            .map(move |offset| upload_frame(&resource, offset, size, tail));
        let request = self.request(tokio_stream::iter(frames));
        let response = timeout(TRANSFER, self.rpc.write(request))
            .await
            .expect("streaming upload deadline")
            .expect("exact upload acknowledgement")
            .into_inner();
        assert_eq!(response.committed_size, key.size_bytes);
    }

    async fn refuse_after_prepare<T>(
        &mut self,
        key: &api::Digest,
        tail: u8,
        pid: u32,
        spool: &Path,
        prepare: impl FnOnce() -> T,
    ) -> T {
        let size = usize::try_from(key.size_bytes).unwrap();
        let resource = format!("uploads/held-replacement/blobs/{}/{size}", key.hash);
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        tx.try_send(upload_frame(&resource, 0, size, tail)).unwrap();
        let request = self.request(tokio_stream::wrappers::ReceiverStream::new(rx));
        let write = timeout(TRANSFER, self.rpc.write(request));
        tokio::pin!(write);
        tokio::select! {
            early = &mut write => panic!("upload ended before staging its prefix: {early:?}"),
            () = wait_for_prefix(pid, spool) => {}
        }
        let prepared = prepare();
        let send_tail = async {
            for offset in (FRAME..size).step_by(FRAME) {
                tx.send(upload_frame(&resource, offset, size, tail))
                    .await
                    .expect("complete the held upload");
            }
            drop(tx);
        };
        let (reply, ()) = tokio::join!(&mut write, send_tail);
        let failure = reply.expect("held upload deadline").unwrap_err();
        assert_eq!(failure.code(), Code::Unavailable);
        assert_eq!(failure.message(), "replacement CAS slot pending adoption");
        prepared
    }

    async fn refuse_first_frame(&mut self, key: &api::Digest) {
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        tx.try_send(WriteRequest {
            resource_name: format!("uploads/prepared/blobs/{}/{}", key.hash, key.size_bytes),
            data: vec![0; FRAME],
            ..Default::default()
        })
        .unwrap();
        let request = self.request(tokio_stream::wrappers::ReceiverStream::new(rx));
        let error = timeout(RPC, self.rpc.write(request))
            .await
            .expect("prepared slot must refuse while the body is still open")
            .unwrap_err();
        assert_eq!(error.code(), Code::Unavailable);
        assert_eq!(error.message(), "replacement CAS slot pending adoption");
        drop(tx);
    }

    async fn read(&mut self, key: &api::Digest, code: Code) {
        let request = self.request(ReadRequest {
            resource_name: format!("blobs/{}/{}", key.hash, key.size_bytes),
            ..Default::default()
        });
        timeout(TRANSFER, async {
            let response = self.rpc.read(request).await;
            if code != Code::Ok {
                assert_eq!(response.unwrap_err().code(), code, "{key:?}");
                return;
            }
            let mut stream = response.expect("exact object readable").into_inner();
            let mut bytes = 0;
            let mut hash = Sha256::new();
            while let Some(frame) = stream.message().await.expect("clean stream completion") {
                assert!(!frame.data.is_empty());
                bytes += frame.data.len() as i64;
                assert!(bytes <= key.size_bytes);
                hash.update(frame.data);
            }
            assert_eq!(bytes, key.size_bytes);
            assert_eq!(format!("{:x}", hash.finalize()), key.hash);
        })
        .await
        .expect("stream read deadline");
    }
}

fn upload_frame(resource: &str, offset: usize, size: usize, tail: u8) -> WriteRequest {
    let len = FRAME.min(size - offset);
    let last = offset + len == size;
    let mut data = vec![0; len];
    if last {
        data[len - 1] = tail;
    }
    WriteRequest {
        resource_name: if offset == 0 {
            resource.to_owned()
        } else {
            String::new()
        },
        write_offset: offset as i64,
        finish_write: last,
        data,
    }
}

struct Reports {
    paths: [PathBuf; 2],
    head: String,
}

fn receipts(
    fleet: &Fleet<'_>,
    generation: u64,
    phase: &str,
    cas: &[String],
    call: impl Fn(usize, &[PathBuf; 2]) -> Command,
) -> Reports {
    let paths = [0, 1].map(|i| {
        fleet
            .map
            .with_file_name(format!("{generation}-{phase}-{i}.json"))
    });
    let heads = [0, 1].map(|i| {
        let output = setup(&mut call(i, &paths));
        let row = fleet.save(i, &output, phase, generation, &paths[i]);
        assert_eq!(row["cas"], serde_json::json!(cas));
        assert_eq!(setup(&mut fleet.command(i, "status")), output);
        row["head_sha256"].as_str().unwrap().to_owned()
    });
    assert_eq!(heads[0], heads[1]);
    Reports {
        paths,
        head: heads[0].clone(),
    }
}

fn promote(
    fleet: &Fleet<'_>,
    generation: u64,
    cas: &[String],
    prepared: &Reports,
    fenced: bool,
) -> Reports {
    let active = receipts(fleet, generation, "active", cas, |i, active| {
        let mut cmd = fleet.command(i, "activate");
        let leader = if i == 0 {
            &prepared.paths[0]
        } else {
            &active[0]
        };
        cmd.arg(&prepared.head).arg(leader).arg(&prepared.paths[1]);
        if fenced {
            cmd.args(["--finish-fenced", &prepared.head]);
        }
        cmd
    });
    assert_eq!(active.head, prepared.head);
    for i in 0..2 {
        verify(fleet, i, &active);
    }
    active
}

fn verify(fleet: &Fleet<'_>, i: usize, active: &Reports) {
    assert_eq!(
        setup(
            fleet
                .command(i, "verify")
                .arg(&active.head)
                .args(&active.paths)
        ),
        fs::read_to_string(&active.paths[i]).unwrap()
    );
}

async fn exercise(size: usize, tail: u8) {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("rolling.layout");
    let [
        survivor_dir,
        lost_dir,
        spare_dir,
        added_dir,
        wrong_dir,
        ac_a,
        ac_b,
    ] = [
        "survivor",
        "lost",
        "spare",
        "added",
        "wrong-profile",
        "ac-a",
        "ac-b",
    ]
    .map(|role| root.store(role).unwrap());
    let [survivor_pin, lost_pin, spare_pin, added_pin] =
        [&survivor_dir, &lost_dir, &spare_dir, &added_dir].map(|dir| prepare_large(dir));
    let [
        survivor_sock,
        lost_sock,
        spare_sock,
        added_sock,
        wrong_sock,
        ac_l,
        ac_r,
    ] = restart_ports::reserve().unwrap();
    let survivor_port = restart_ports::release(survivor_sock);
    let survivor = inventory_owner(&root, &survivor_dir, survivor_port);
    let lost = inventory_owner(&root, &lost_dir, restart_ports::release(lost_sock));
    let initial_cas = [
        format!("{survivor_port}={survivor_pin}"),
        format!("{}={lost_pin}", lost.ready.address.port()),
    ];
    let ac_ports = [&ac_l, &ac_r].map(|sock| sock.local_addr().unwrap().port());
    let action_pins = [&ac_a, &ac_b].map(|dir| prepare(dir));
    setup(
        command()
            .arg("disposable-large-layout")
            .arg(&map)
            .arg(initial_cas.join(","))
            .arg(member_list(ac_ports, &action_pins)),
    );
    let layout_bytes = fs::read(&map).unwrap();
    for (port, dir) in ac_ports.into_iter().zip([&ac_a, &ac_b]) {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&map)
                .arg(port.to_string())
                .arg(dir),
        );
    }
    let authorities = [
        authority(&root, &map, restart_ports::release(ac_l), &ac_a),
        authority(&root, &map, restart_ports::release(ac_r), &ac_b),
    ];
    let spools =
        ["spool-a", "spool-b"].map(|name| root.store(name).unwrap().canonicalize().unwrap());
    let fleet = Fleet::enroll(
        &map,
        ["left-state", "right-state"].map(|name| root.path().join(name)),
    );
    let genesis = receipts(&fleet, 0, "active", &initial_cas, |i, _| {
        fleet.command(i, "status")
    });

    let before = Placement::initial(2).unwrap();
    let after = before.append(1).unwrap();
    let large = payload(size, tail, &before, &after);
    let fresh = payload(SIZE, 5, &before, &after);
    let sidecar = Blob::new(b"large rolling sidecar 1");
    let sidecar_hash: [u8; 32] = Sha256::digest(&sidecar.data).into();
    assert_eq!(
        (before.route(&sidecar_hash), after.route(&sidecar_hash)),
        (1, 2)
    );
    let sidecar_key = digest(&sidecar.data);
    let healthy = (0..128)
        .map(|n| format!("large rolling healthy {n}"))
        .find(|data| {
            let hash: [u8; 32] = Sha256::digest(data.as_bytes()).into();
            before.route(&hash) == 0 && after.route(&hash) == 0
        })
        .map(|data| Blob::new(data.as_bytes()))
        .expect("unchanged healthy slot witness");
    let healthy_key = digest(&healthy.data);
    let key = digest(b"large rolling mixed output action");
    let action = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "output.bin".into(),
            digest: Some(large.clone()),
            ..Default::default()
        }],
        stdout_digest: Some(sidecar_key.clone()),
        ..Default::default()
    };
    // Seed and prove a hit on a separate edge so the later loss checks start
    // with a fresh peer dial on both rolling edges.
    let seeder = root
        .start(edge_command(&map, Some(&spools[0])), START)
        .unwrap();
    let seed = Client::new(&seeder);
    seed.put(&[&healthy, &sidecar]).await;
    Stream::single(&seeder, None)
        .await
        .upload(&large, tail)
        .await;
    assert_eq!(seed.update(&key, &action).await.unwrap(), action);
    assert_eq!(seed.action(&key).await.unwrap(), action);
    drop(seed);
    stop(seeder);
    assert_empty(&spools[0]);

    let edge_command = |i: usize| {
        let mut command = fleet.edge_command(i, 0);
        command.arg("--spool").arg(&spools[i]);
        command
    };
    let start_edge = |i: usize| {
        root.start(edge_command(i), START)
            .expect("large rolling edge")
    };
    let (first_edge, first_pid) = watched_edge(&root, &edge_command(0));
    let edges = [first_edge, start_edge(1)];
    let clients = edges.each_ref().map(Client::new);
    let mut sessions = [
        Stream::single(&edges[0], None).await,
        Stream::single(&edges[1], None).await,
    ];
    sessions[0].read(&healthy_key, Code::Ok).await;
    sessions[1].read(&healthy_key, Code::Ok).await;
    lose(lost).await;
    for (client, session) in clients.iter().zip(&mut sessions) {
        miss(client, &key).await;
        session.read(&healthy_key, Code::Ok).await;
        session.read(&large, Code::NotFound).await;
        session.read(&sidecar_key, Code::NotFound).await;
    }

    let spare_port = restart_ports::release(spare_sock);
    let spare = large_owner(&root, &spare_dir, spare_port);
    let wrong_pin = prepare(&wrong_dir);
    let wrong = start_owner(&root, &wrong_dir, restart_ports::release(wrong_sock), true);
    let entry = format!("{spare_port}={spare_pin}");
    let replace = |i: usize, entry: &str| {
        let mut cmd = fleet.command(i, "replace");
        cmd.args([genesis.head.as_str(), "1", lost_pin.as_str(), entry])
            .args(&genesis.paths);
        cmd
    };
    refused(&mut replace(
        0,
        &format!("{}={wrong_pin}", wrong.ready.address.port()),
    ));
    // The running large owner has the spare pin. The added pin is fresh
    // and cannot be refused merely as an already enrolled identity.
    refused(&mut replace(0, &format!("{spare_port}={added_pin}")));
    refused(&mut replace(0, &entry)); // Right typed pin, but inventory is disabled.
    for i in 0..2 {
        verify(&fleet, i, &genesis);
    }
    stop(wrong);
    stop(spare);
    let spare = inventory_owner(&root, &spare_dir, spare_port);
    let replaced_cas = [initial_cas[0].clone(), entry.clone()];
    let replacement = sessions[0]
        .refuse_after_prepare(&fresh, 5, first_pid, &spools[0], || {
            receipts(&fleet, 1, "prepared", &replaced_cas, |i, paths| {
                let mut cmd = replace(i, &entry);
                if i == 1 {
                    cmd.arg(&paths[0]);
                }
                cmd
            })
        })
        .await;
    Stream::single(&spare, Some(&spare_pin))
        .await
        .read(&fresh, Code::NotFound)
        .await;
    assert_ne!(replacement.head, genesis.head);
    assert_eq!(
        clients[1].upload(&sidecar).await.unwrap_err().code(),
        Code::Unavailable
    );
    sessions[0].refuse_first_frame(&large).await;
    let activate = || {
        let mut cmd = fleet.command(0, "activate");
        cmd.arg(&replacement.head).args(&replacement.paths);
        cmd
    };
    refused(activate().args(["--finish-fenced", replacement.head.as_str()]));
    stop(spare);
    let spare = large_owner(&root, &spare_dir, spare_port);
    refused(&mut activate()); // Activation must recheck inventory.
    for (i, path) in replacement.paths.iter().enumerate() {
        assert_eq!(
            setup(&mut fleet.command(i, "status")),
            fs::read_to_string(path).unwrap()
        );
    }
    stop(spare);
    let spare = inventory_owner(&root, &spare_dir, spare_port);
    let replaced = promote(&fleet, 1, &replaced_cas, &replacement, false);
    let mut spare_read = Stream::single(&spare, Some(&spare_pin)).await;
    spare_read.read(&large, Code::NotFound).await;
    spare_read.read(&sidecar_key, Code::NotFound).await;

    // Refill the same digests without updating the action again.
    clients[1].put(&[&sidecar]).await;
    miss(&clients[0], &key).await;
    sessions[1].upload(&large, tail).await;
    for (client, session) in clients.iter().zip(&mut sessions) {
        assert_eq!(client.action(&key).await.unwrap(), action);
        session.read(&sidecar_key, Code::Ok).await;
        session.read(&large, Code::Ok).await;
    }
    spare_read.read(&large, Code::Ok).await;
    spare_read.read(&sidecar_key, Code::Ok).await;

    let added_port = restart_ports::release(added_sock);
    let added = inventory_owner(&root, &added_dir, added_port);
    let addition = format!("{added_port}={added_pin}");
    let expanded_cas = [
        replaced_cas[0].clone(),
        replaced_cas[1].clone(),
        addition.clone(),
    ];
    let append = receipts(&fleet, 2, "prepared", &expanded_cas, |i, paths| {
        let mut cmd = fleet.command(i, "prepare");
        cmd.arg(&replaced.head).arg(&addition).args(&replaced.paths);
        if i == 1 {
            cmd.arg(&paths[0]);
        }
        cmd
    });
    assert_ne!(append.head, replaced.head);
    sessions[0].read(&large, Code::Ok).await;
    let active = promote(&fleet, 2, &expanded_cas, &append, false);
    // Reuse the original no-redial links. The old output now needs
    // fallback from an empty primary; the new output goes to that primary.
    sessions[0].read(&large, Code::Ok).await;
    sessions[1].upload(&fresh, 5).await;
    sessions[0].read(&fresh, Code::Ok).await;
    sessions[1].read(&sidecar_key, Code::Ok).await;
    for client in &clients {
        assert_eq!(client.action(&key).await.unwrap(), action);
    }
    let mut added_read = Stream::single(&added, Some(&added_pin)).await;
    added_read.read(&fresh, Code::Ok).await;
    added_read.read(&large, Code::NotFound).await;
    added_read.read(&sidecar_key, Code::NotFound).await;
    spare_read.read(&fresh, Code::NotFound).await;

    drop((clients, sessions, spare_read, added_read));
    edges
        .into_iter()
        .chain(authorities)
        .chain([survivor, spare, added])
        .for_each(stop);
    for spool in &spools {
        assert_empty(spool);
    }
    let reopened_owners = [
        inventory_owner(&root, &survivor_dir, survivor_port),
        inventory_owner(&root, &spare_dir, spare_port),
        inventory_owner(&root, &added_dir, added_port),
    ];
    let reopened_ac = [
        authority(&root, &map, ac_ports[0], &ac_a),
        authority(&root, &map, ac_ports[1], &ac_b),
    ];
    let reopened_edges = [0, 1].map(start_edge);
    for (i, edge) in reopened_edges.iter().enumerate() {
        verify(&fleet, i, &active);
        let capacity =
            large_fixture::live_report(fleet.command(i, "capacity").arg("--require-writable"));
        assert_eq!(capacity["placement"]["head_sha256"], active.head);
        assert_eq!(capacity["read_owners"]["complete"], true);
        assert_eq!(capacity["read_owners"]["observed_owners"], 3);
        assert_eq!(Client::new(edge).action(&key).await.unwrap(), action);
        let mut stream = Stream::single(edge, None).await;
        stream.read(&sidecar_key, Code::Ok).await;
        stream.read([&large, &fresh][i], Code::Ok).await;
    }
    assert_eq!(fs::read(&map).unwrap(), layout_bytes);
    let [left, right] = reopened_edges;
    let [survivor, spare, added] = reopened_owners;
    if size == SIZE {
        let client = Client::new(&left);
        let mut stream = Stream::single(&left, None).await;
        // A previous report remains usable for this exact root while its
        // listener is offline. The other edge stays on one connection.
        lose(right).await;
        assert_empty(&spools[1]);
        lose(survivor).await;
        let dir = root.store("fenced-candidate").unwrap();
        let pin = prepare_large(&dir);
        let [socket] = restart_ports::reserve().unwrap();
        let port = restart_ports::release(socket);
        let selected = inventory_owner(&root, &dir, port);
        let mut next_cas = expanded_cas;
        next_cas[0] = format!("{port}={pin}");
        let propose = |i: usize| {
            let mut cmd = fleet.command(i, "replace");
            cmd.args([active.head.as_str(), "0", &survivor_pin, &next_cas[0]])
                .args(&active.paths);
            cmd
        };
        let paths = [0, 1].map(|i| root.path().join(format!("3-prepared-{i}.json")));
        let row = fleet.save(0, &setup(&mut propose(0)), "prepared", 3, &paths[0]);
        assert_eq!(row["cas"], serde_json::json!(next_cas));
        let head = row["head_sha256"].as_str().unwrap().to_owned();
        let observe = async |stream: &mut Stream| {
            assert_eq!(client.action(&key).await.unwrap(), action);
            stream.read(&large, Code::Ok).await;
            stream.read(&sidecar_key, Code::Ok).await;
            stream.read(&healthy_key, Code::NotFound).await;
        };
        observe(&mut stream).await;
        lose(selected).await;
        let follower = || {
            let mut cmd = propose(1);
            cmd.arg(&paths[0]);
            cmd
        };
        refused(&mut follower());
        let output = setup(follower().args(["--finish-fenced", &head]));
        let row = fleet.save(1, &output, "prepared", 3, &paths[1]);
        assert_eq!(row["head_sha256"], head);
        assert_eq!(row["cas"], serde_json::json!(next_cas));
        observe(&mut stream).await;
        let plan = Reports { paths, head };
        let fenced = promote(&fleet, 3, &next_cas, &plan, true);
        observe(&mut stream).await;
        let right = start_edge(1);
        verify(&fleet, 1, &fenced);
        assert_eq!(Client::new(&right).action(&key).await.unwrap(), action);
        Stream::single(&right, None)
            .await
            .read(&sidecar_key, Code::Ok)
            .await;
        stop(right);
    } else {
        stop(right);
        stop(survivor);
    }
    [left, spare, added]
        .into_iter()
        .chain(reopened_ac)
        .for_each(stop);
    for spool in &spools {
        assert_empty(spool);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_rolling_replaces_then_appends_with_live_mixed_outputs() {
    timeout(Duration::from_secs(180), exercise(SIZE, 2))
        .await
        .expect("bounded large rolling fixture");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "full 128 MiB rolling transfer, replacement and cold reopen"]
async fn large_rolling_at_128_mib() {
    timeout(Duration::from_secs(240), exercise(MAX_SIZE, 7))
        .await
        .expect("bounded maximum-size rolling fixture");
}

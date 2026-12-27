//! Repeated rolling appends retain one-copy objects across older placements.
use super::{rolling_support::Fleet, *};
use placement_oracle::Placement;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::{
    convert::Infallible,
    fs,
    sync::{Arc, Mutex},
};
use tokio::{sync::oneshot, task::JoinHandle};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Status,
    body::Body,
    codegen::http,
    transport::{Endpoint, Server},
};
use tower::{ServiceExt, service_fn};

type Hold = (oneshot::Sender<()>, oneshot::Receiver<()>);

struct FallbackGate {
    next: Arc<Mutex<Option<Hold>>>,
    relay: JoinHandle<()>,
}

impl FallbackGate {
    fn start(socket: TcpListener, service: &Service) -> Self {
        socket.set_nonblocking(true).unwrap();
        let socket = tokio::net::TcpListener::from_std(socket).unwrap();
        let next = Arc::new(Mutex::new(None::<Hold>));
        let pending = next.clone();
        let upstream = Endpoint::from_shared(format!("http://{}", service.ready.address))
            .unwrap()
            .connect_lazy();
        let relay = service_fn(move |request: http::Request<Body>| {
            let hold = if request.uri().path()
                == "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs"
            {
                pending.lock().unwrap().take()
            } else {
                None
            };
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
                Ok(upstream
                    .oneshot(request)
                    .await
                    .unwrap_or_else(|_| Status::unavailable("fixture owner closed").into_http()))
            }
        });
        Self {
            next,
            relay: tokio::spawn(async move {
                Server::builder()
                    .serve_with_incoming(relay, TcpListenerStream::new(socket))
                    .await
                    .expect("serve pinned origin relay");
            }),
        }
    }

    fn arm(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (arrive, arrival) = oneshot::channel();
        let (release, held) = oneshot::channel();
        assert!(self.next.lock().unwrap().replace((arrive, held)).is_none());
        (arrival, release)
    }
}

impl Drop for FallbackGate {
    fn drop(&mut self) {
        self.relay.abort();
    }
}

fn placement_steps() -> [Placement; 4] {
    let one = Placement::initial(1).unwrap();
    let two = one.append(1).unwrap();
    let four = two.append(1).unwrap().append(1).unwrap();
    let five = four.append(1).unwrap();
    [one, two, four, five]
}

fn witness(label: &str, maps: &[Placement; 4], slots: [usize; 4]) -> Blob {
    for nonce in 0..4096 {
        let bytes = format!("rolling expand {label} {nonce}");
        let key = Sha256::digest(bytes.as_bytes()).into();
        if maps.each_ref().map(|map| map.route(&key)) == slots {
            return Blob::new(bytes.as_bytes());
        }
    }
    panic!("no digest witness for {label} on {slots:?}");
}

struct Row {
    path: PathBuf,
    head: String,
}

fn receipt(
    fleet: &Fleet<'_>,
    root: usize,
    generation: u64,
    phase: &str,
    roster: &[String],
    command: &mut Command,
) -> Row {
    let output = setup(command);
    let path = fleet
        .map
        .with_file_name(format!("g{generation}-{phase}-{root}.json"));
    let value = fleet.save(root, &output, phase, generation, &path);
    assert_eq!(value["cas"], serde_json::to_value(roster).unwrap());
    let head = fleet.check(root, &value, phase, generation).to_owned();
    Row { path, head }
}

async fn prepare_pair(
    fleet: &Fleet<'_>,
    generation: u64,
    prior: &[Row; 2],
    roster: &[String],
    change: &str,
    arguments: &[&str],
    between: impl std::future::Future<Output = ()>,
) -> [Row; 2] {
    let verb = match change {
        "append" => "prepare",
        "replace" => "replace",
        _ => panic!("unexpected change {change}"),
    };
    let command = |i| {
        let mut cmd = fleet.command(i, verb);
        cmd.arg(&prior[0].head)
            .args(arguments)
            .args(prior.each_ref().map(|row| &row.path));
        cmd
    };
    let leader = receipt(fleet, 0, generation, "prepared", roster, &mut command(0));
    between.await;
    let follower = receipt(
        fleet,
        1,
        generation,
        "prepared",
        roster,
        command(1).arg(&leader.path),
    );
    assert_eq!(leader.head, follower.head);
    assert_ne!(leader.head, prior[0].head);
    let row: Value = serde_json::from_slice(&fs::read(&leader.path).unwrap()).unwrap();
    assert_eq!(row["parent_sha256"], prior[0].head);
    assert_eq!(row["change"], change);
    [leader, follower]
}

fn activate(
    fleet: &Fleet<'_>,
    root: usize,
    generation: u64,
    roster: &[String],
    prepared_head: &str,
    reports: [&Path; 2],
) -> Row {
    let row = receipt(
        fleet,
        root,
        generation,
        "active",
        roster,
        fleet
            .command(root, "activate")
            .arg(prepared_head)
            .args(reports),
    );
    assert_eq!(row.head, prepared_head);
    row
}

fn verify(fleet: &Fleet<'_>, active: &[Row; 2]) {
    assert_eq!(active[0].head, active[1].head);
    for (i, row) in active.iter().enumerate() {
        let expected = fs::read_to_string(&row.path).unwrap();
        assert_eq!(setup(&mut fleet.command(i, "status")), expected);
        assert_eq!(
            setup(
                fleet
                    .command(i, "verify")
                    .arg(&row.head)
                    .args(active.each_ref().map(|other| &other.path))
            ),
            expected
        );
    }
}

async fn direct(owners: &[Client], blob: &Blob, slot: Option<usize>) {
    for (i, owner) in owners.iter().enumerate() {
        let code = if slot == Some(i) {
            Code::Ok
        } else {
            Code::NotFound
        };
        owner.read(&[blob], &[code]).await;
    }
}

async fn mixed(
    edge: &Client,
    residents: &[(&Blob, usize)],
    absent: [&Blob; 2],
    lost: Option<usize>,
) {
    let mut items = vec![absent[0]];
    let mut codes = vec![Code::NotFound];
    let mut missing = vec![absent[0]];
    for &(blob, slot) in residents {
        items.push(blob);
        if Some(slot) == lost {
            codes.push(Code::NotFound);
            missing.push(blob);
        } else {
            codes.push(Code::Ok);
        }
    }
    items.push(absent[1]);
    codes.push(Code::NotFound);
    missing.push(absent[1]);
    edge.read(&items, &codes).await;
    edge.missing(&items, &missing).await;
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("layout");
    let [
        origin,
        backend,
        ac_left,
        ac_right,
        edge_left,
        edge_right,
        s1,
        s2,
        s3,
        s4,
        replacement,
    ] = restart_ports::reserve().unwrap();
    let port = |socket: &TcpListener| socket.local_addr().unwrap().port();
    let [ac_a, ac_b] = ["ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let action_ports = [&ac_left, &ac_right].map(port);
    let action_pins = [&ac_a, &ac_b].map(|dir| prepare(dir));
    let dirs = ["cas-0", "cas-1", "cas-2", "cas-3", "cas-4"].map(|name| root.store(name).unwrap());
    let pins = dirs.each_ref().map(|dir| prepare(dir));
    let mut roster: Vec<_> = [&origin, &s1, &s2, &s3, &s4]
        .map(port)
        .into_iter()
        .zip(&pins)
        .map(|(port, pin)| format!("{port}={pin}"))
        .collect();
    setup(
        command()
            .arg("disposable-layout")
            .arg(&map)
            .arg(&roster[0])
            .arg(member_list(action_ports, &action_pins)),
    );
    let original_map = fs::read(&map).unwrap();
    for (port, dir) in action_ports.into_iter().zip([&ac_a, &ac_b]) {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&map)
                .arg(port.to_string())
                .arg(dir),
        );
    }
    let actions = [
        authority(&root, &map, restart_ports::release(ac_left), &ac_a),
        authority(&root, &map, restart_ports::release(ac_right), &ac_b),
    ];
    let mut owners: Vec<_> = [backend, s1, s2, s3, s4]
        .into_iter()
        .zip(&dirs)
        .map(|(socket, dir)| owner(&root, dir, restart_ports::release(socket)))
        .collect();
    let gate = FallbackGate::start(origin, &owners[0]);

    let fleet = Fleet::enroll(
        &map,
        ["expand-a", "expand-b"].map(|name| root.path().join(name)),
    );
    let mut active = [0, 1].map(|i| {
        receipt(
            &fleet,
            i,
            0,
            "active",
            &roster[..1],
            &mut fleet.command(i, "status"),
        )
    });
    verify(&fleet, &active);
    let launch = |i, port| {
        let mut cmd = fleet.edge_command(i, port);
        if i == 1 {
            cmd.env("FORGE_FRONTEND_RAM_BYTES", "65536")
                .env("FORGE_FRONTEND_RAM_COALESCE", "1");
        }
        root.start(cmd, START).expect("rolling edge ready")
    };
    let edge_ports = [&edge_left, &edge_right].map(port);
    let live = [edge_left, edge_right]
        .into_iter()
        .enumerate()
        .map(|(i, socket)| launch(i, restart_ports::release(socket)))
        .collect::<Vec<_>>();
    let edges = [&live[0], &live[1]].map(Client::new);
    let mut direct_reads: Vec<_> = owners.iter().map(Client::new).collect();

    let maps = placement_steps();
    let moved = [0, 1, 3, 4];
    let old = witness("oldest", &maps, moved);
    let stable = witness("unmoved action", &maps, [0; 4]);
    let middle = witness("retire middle slot", &maps, [0, 1, 1, 1]);
    let missing = [
        witness("absent moved", &maps, moved),
        witness("absent still", &maps, [0; 4]),
    ];
    let absent = missing.each_ref();
    let before = [1, 2, 3].map(|i| witness(&format!("prepared {i}"), &maps, moved));
    let after = [1, 2, 3].map(|i| witness(&format!("activated {i}"), &maps, moved));
    let action_key = digest(b"rolling expansion unaffected action");
    let action = action_result(&[&stable], None);
    let old_key = digest(b"rolling expansion historic action");
    let old_action = action_result(&[&old], None);
    // During the second prepare this output is written only to slot 1.
    // After expansion its current write destination is slot 4.
    let historic_hot = witness("hot stream from the first added owner", &maps, moved);
    let lost_key = digest(b"rolling expansion action on the retired slot");
    let lost_action = action_result(&[&before[1]], None);
    edges[0].put(&[&old, &stable]).await;
    assert_eq!(edges[0].update(&action_key, &action).await.unwrap(), action);
    assert_eq!(
        edges[0].update(&old_key, &old_action).await.unwrap(),
        old_action
    );
    direct(&direct_reads, &old, Some(0)).await;
    let mut residents = vec![(&old, 0), (&stable, 0)];

    for (step, (previous, total)) in [(1, 2), (2, 4), (4, 5)].into_iter().enumerate() {
        let generation = step as u64 + 1;
        let additions = roster[previous..total].join(",");
        let roster_now = &roster[..total];
        let pending = prepare_pair(
            &fleet,
            generation,
            &active,
            roster_now,
            "append",
            &[&additions],
            async {
                // Only the leader is prepared. Its write must use the
                // previous active primary and be visible on the follower.
                edges[0].put(&[&before[step]]).await;
                edges[1].read(&[&before[step]], &[Code::Ok]).await;
            },
        )
        .await;
        let old_slot = moved[step];
        direct(&direct_reads, &before[step], Some(old_slot)).await;
        residents.push((&before[step], old_slot));
        if generation == 2 {
            assert_eq!(
                edges[1].update(&lost_key, &lost_action).await.unwrap(),
                lost_action
            );
        }
        mixed(&edges[0], &residents, absent, None).await;

        let activate_leader = || {
            activate(
                &fleet,
                0,
                generation,
                roster_now,
                &pending[0].head,
                [&pending[0].path, &pending[1].path],
            )
        };
        let leader = if generation == 3 {
            let (arrival, release) = gate.arm();
            let held = async {
                edges[0].read(&[&old], &[Code::Ok]).await;
            };
            let promote = async {
                timeout(RPC, arrival)
                    .await
                    .expect("historic fallback dispatched")
                    .expect("origin relay saw the fallback");
                let row = activate_leader();
                release
                    .send(())
                    .expect("fallback remains in flight across activation");
                row
            };
            let ((), leader) = tokio::join!(held, promote);
            leader
        } else {
            activate_leader()
        };

        edges[0].put(&[&after[step]]).await;
        let new_slot = moved[step + 1];
        direct(&direct_reads, &after[step], Some(new_slot)).await;
        residents.push((&after[step], new_slot));
        // Root 1 is still prepared and must read from this activated primary.
        mixed(&edges[1], &residents, absent, None).await;
        let follower = activate(
            &fleet,
            1,
            generation,
            roster_now,
            &pending[1].head,
            [&leader.path, &pending[1].path],
        );
        active = [leader, follower];
        verify(&fleet, &active);
        if generation == 1 {
            edges[1].put(&[&middle, &historic_hot]).await;
            direct(&direct_reads, &middle, Some(1)).await;
            residents.push((&middle, 1));
        }
        mixed(&edges[0], &residents, absent, None).await;
        assert_eq!(edges[0].action(&action_key).await.unwrap(), action);
        assert_eq!(edges[1].action(&old_key).await.unwrap(), old_action);
    }

    for &(blob, slot) in &residents {
        direct(&direct_reads, blob, Some(slot)).await;
    }

    for edge in &edges {
        assert_eq!(edge.action(&lost_key).await.unwrap(), lost_action);
    }

    direct(&direct_reads, &historic_hot, Some(1)).await;
    edges[1].stream(&historic_hot, 0, 0, Code::Ok).await;

    // Replace a destination introduced by the first append. Historical
    // fallback can still use slot zero and slot three after losing slot one.
    lose(owners.remove(1)).await;
    edges[1].stream(&historic_hot, 1, 4, Code::Ok).await;
    edges[1]
        .read(&[&historic_hot, &before[1]], &[Code::Ok; 2])
        .await;
    edges[0].stream(&historic_hot, 0, 0, Code::NotFound).await;
    let replacement_dir = root.store("cas-replacement").unwrap();
    let replacement_pin = prepare(&replacement_dir);
    assert!(!pins.contains(&replacement_pin));
    let replacement = owner(&root, &replacement_dir, restart_ports::release(replacement));
    let entry = format!("{}={replacement_pin}", replacement.ready.address.port());
    owners.insert(1, replacement);
    roster[1] = entry.clone();
    direct_reads = owners.iter().map(Client::new).collect();
    let pending = prepare_pair(
        &fleet,
        4,
        &active,
        &roster,
        "replace",
        &["1", &pins[1], &entry],
        std::future::ready(()),
    )
    .await;
    mixed(&edges[0], &residents, absent, Some(1)).await;
    for edge in &edges {
        assert_eq!(
            edge.action(&lost_key).await.unwrap_err().code(),
            Code::NotFound
        );
    }
    let leader = activate(
        &fleet,
        0,
        4,
        &roster,
        &pending[0].head,
        [&pending[0].path, &pending[1].path],
    );
    let follower = activate(
        &fleet,
        1,
        4,
        &roster,
        &pending[1].head,
        [&leader.path, &pending[1].path],
    );
    active = [leader, follower];
    verify(&fleet, &active);
    direct(&direct_reads, &old, Some(0)).await;
    direct(&direct_reads, &middle, None).await;
    let refill = witness("new pin on middle slot", &maps, [0, 1, 1, 1]);
    edges[0].put(&[&refill]).await;
    direct(&direct_reads, &refill, Some(1)).await;

    drop(edges);
    for edge in live {
        stop(edge);
    }
    let reopened = [0, 1].map(|i| launch(i, edge_ports[i]));
    for edge in &reopened {
        let client = Client::new(edge);
        mixed(&client, &residents, absent, Some(1)).await;
        client.read(&[&refill], &[Code::Ok]).await;
        client.stream(&historic_hot, 0, 0, Code::NotFound).await;
        assert_eq!(client.action(&action_key).await.unwrap(), action);
        assert_eq!(client.action(&old_key).await.unwrap(), old_action);
        assert_eq!(
            client.action(&lost_key).await.unwrap_err().code(),
            Code::NotFound
        );
    }
    // Refill only CAS through the current placement. The unchanged action
    // record must become a hit, and the replacement must stay empty for it.
    Client::new(&reopened[0]).put(&[&before[1]]).await;
    direct(&direct_reads, &before[1], Some(4)).await;
    for edge in &reopened {
        assert_eq!(
            Client::new(edge).action(&lost_key).await.unwrap(),
            lost_action
        );
    }
    verify(&fleet, &active);
    assert_eq!(fs::read(&map).unwrap(), original_map);
    drop((direct_reads, gate));
    for service in reopened.into_iter().chain(actions).chain(owners) {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_fleet_repeated_appends_preserve_historical_placements() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("bounded repeated rolling append fixture");
}

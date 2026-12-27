//! Distinguish old and intermediate large homes from the final primary.
use super::*;

#[path = "repeated/proofs.rs"]
mod proofs;
use proofs::Trace;

fn moved_files() -> [(api::Digest, u8); 3] {
    let genesis = Placement::initial(2).unwrap();
    let first = genesis.append(1).unwrap();
    let second = first.append(1).unwrap();
    let mut prefix = Sha256::new();
    let zeros = [0; FRAME];
    for _ in 0..(SIZE - 1) / FRAME {
        prefix.update(zeros);
    }
    let files: Vec<_> = (0..=u8::MAX)
        .filter_map(|tail| {
            let mut hash = prefix.clone();
            hash.update([tail]);
            let key: [u8; 32] = hash.finalize().into();
            ([genesis.route(&key), first.route(&key), second.route(&key)] == [1, 2, 3])
                .then(|| (payload(SIZE, tail, &genesis, &first), tail))
        })
        .take(3)
        .collect();
    files
        .try_into()
        .expect("three files with two distinct moves")
}

fn append(fleet: &Fleet<'_>, old: &Reports, roster: &[String], generation: u64) -> Reports {
    receipts(fleet, generation, "prepared", roster, |i, paths| {
        let mut cmd = fleet.command(i, "prepare");
        cmd.arg(&old.head)
            .arg(roster.last().unwrap())
            .args(&old.paths);
        if i == 1 {
            cmd.arg(&paths[0]);
        }
        cmd
    })
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("repeated.layout");
    let dirs = ["cas0", "cas1", "cas2", "cas3"].map(|name| root.store(name).unwrap());
    let pins = dirs.each_ref().map(|dir| prepare_large(dir));
    let action_dirs = ["action-a", "action-b"].map(|name| root.store(name).unwrap());
    let action_pins = action_dirs.each_ref().map(|dir| prepare(dir));
    let [cas0, cas1, cas2, cas3, r0, r1, r2, r3, ac0, ac1] = restart_ports::reserve().unwrap();
    let port = |listener: &TcpListener| listener.local_addr().unwrap().port();
    let cas_ports = [&cas0, &cas1, &cas2, &cas3].map(port);
    let relay_ports = [&r0, &r1, &r2, &r3].map(port);
    let action_ports = [&ac0, &ac1].map(port);
    let roster: [String; 4] = std::array::from_fn(|i| format!("{}={}", relay_ports[i], pins[i]));
    let start_owner = |i: usize, port: u16| {
        let mut cmd = command();
        cmd.arg(&dirs[i])
            .arg(port.to_string())
            .env("FORGE_REQUIRE_EXISTING_STORE", "1")
            .env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_LARGE_INVENTORY", "1")
            .env("FORGE_MAX_BYTES", (129 << 20).to_string())
            .env("FORGE_LOCAL_VERIFY", "1");
        root.start(cmd, START)
            .expect("strict large CAS owner with Verify")
    };
    let mut owners = [cas0, cas1, cas2, cas3]
        .map(restart_ports::release)
        .into_iter()
        .enumerate()
        .map(|(i, port)| Some(start_owner(i, port)))
        .collect::<Vec<_>>();
    let trace = Trace::default();
    let mut relays = [r0, r1, r2, r3]
        .into_iter()
        .enumerate()
        .map(|(i, socket)| {
            proofs::relay(
                socket,
                owners[i].as_ref().unwrap().ready.address,
                &pins[i],
                i,
                &trace,
            )
        })
        .collect::<Vec<_>>();
    setup(
        command()
            .arg("disposable-large-layout")
            .arg(&map)
            .arg(roster[..2].join(","))
            .arg(member_list(action_ports, &action_pins)),
    );
    let original_map = fs::read(&map).unwrap();
    let authorities = [ac0, ac1]
        .into_iter()
        .enumerate()
        .map(|(i, socket)| {
            setup(
                command()
                    .arg("disposable-bind")
                    .arg(&map)
                    .arg(action_ports[i].to_string())
                    .arg(&action_dirs[i]),
            );
            authority(&root, &map, restart_ports::release(socket), &action_dirs[i])
        })
        .collect::<Vec<_>>();
    let spools =
        ["spool-a", "spool-b"].map(|name| root.store(name).unwrap().canonicalize().unwrap());
    let fleet = Fleet::enroll(
        &map,
        ["roll-a", "roll-b"].map(|name| root.path().join(name)),
    );
    let launch = |i| {
        let mut cmd = fleet.edge_command(i, 0);
        cmd.arg("--spool").arg(&spools[i]);
        if i == 1 {
            cmd.env("FORGE_LOCAL_VERIFY", "1");
        }
        root.start(cmd, START).unwrap()
    };
    let edges = [0, 1].map(launch);
    let clients = edges.each_ref().map(Client::new);
    let mut writer = Stream::single(&edges[0], None).await;
    let mut reader = Stream::single(&edges[1], None).await;
    let files = moved_files();
    let base = Placement::initial(2).unwrap();
    let three = base.append(1).unwrap();
    let four = three.append(1).unwrap();
    let sidecar = (0..128)
        .map(|n| format!("stable sidecar {n}"))
        .find(|text| {
            let hash = Sha256::digest(text.as_bytes()).into();
            [base.route(&hash), three.route(&hash), four.route(&hash)] == [0; 3]
        })
        .expect("sidecar always on slot zero");
    let sidecar = Blob::new(sidecar.as_bytes());
    clients[0].put(&[&sidecar]).await;
    let action_keys = [0, 1, 2].map(|i| digest(format!("repeated large action {i}").as_bytes()));
    let actions = files.each_ref().map(|(file, _)| api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "output.bin".into(),
            digest: Some(file.clone()),
            ..Default::default()
        }],
        stdout_digest: Some(digest(&sidecar.data)),
        ..Default::default()
    });
    let genesis = receipts(&fleet, 0, "active", &roster[..2], |i, _| {
        fleet.command(i, "status")
    });
    writer.upload(&files[0].0, files[0].1).await;
    assert_eq!(
        clients[0]
            .update(&action_keys[0], &actions[0])
            .await
            .unwrap(),
        actions[0]
    );
    trace.begin(None);
    assert_eq!(
        clients[1].action(&action_keys[0]).await.unwrap(),
        actions[0]
    );
    trace.expect(&[1], Some(1));
    let first = append(&fleet, &genesis, &roster[..3], 1);
    let first = promote(&fleet, 1, &roster[..3], &first, false);
    reader.read(&files[0].0, Code::Ok).await;
    writer.upload(&files[1].0, files[1].1).await;
    assert_eq!(
        clients[0]
            .update(&action_keys[1], &actions[1])
            .await
            .unwrap(),
        actions[1]
    );

    trace.begin(None);
    assert_eq!(
        clients[1].action(&action_keys[0]).await.unwrap(),
        actions[0]
    );
    trace.expect(&[2, 1], Some(1));
    trace.begin(None);
    assert_eq!(
        clients[1].action(&action_keys[1]).await.unwrap(),
        actions[1]
    );
    trace.expect(&[2], Some(1));

    let second = append(&fleet, &first, &roster, 2);
    reader.read(&files[0].0, Code::Ok).await;
    let leader_path = root.path().join("leader-active.json");
    let leader_row = setup(
        fleet
            .command(0, "activate")
            .arg(&second.head)
            .args(&second.paths),
    );
    let leader = fleet.save(0, &leader_row, "active", 2, &leader_path);
    assert_eq!(leader["head_sha256"], second.head);
    writer.upload(&files[2].0, files[2].1).await;
    assert_eq!(
        clients[0]
            .update(&action_keys[2], &actions[2])
            .await
            .unwrap(),
        actions[2]
    );
    reader.read(&files[2].0, Code::Ok).await; // Root 1 is still prepared.
    trace.begin(None);
    assert_eq!(
        clients[1].action(&action_keys[2]).await.unwrap(),
        actions[2]
    );
    trace.expect(&[2, 3], Some(1));
    let active = receipts(&fleet, 2, "active", &roster, |i, _| {
        let mut cmd = fleet.command(i, if i == 0 { "status" } else { "activate" });
        if i == 1 {
            cmd.arg(&second.head)
                .arg(&leader_path)
                .arg(&second.paths[1]);
        }
        cmd
    });
    let expected = [&[3, 2, 1][..], &[3, 2], &[3]];
    for (i, (file, _)) in files.iter().enumerate() {
        trace.begin(None);
        assert_eq!(
            clients[1].action(&action_keys[i]).await.unwrap(),
            actions[i]
        );
        trace.expect(expected[i], Some(1));
        reader.read(file, Code::Ok).await;
    }
    for (slot, owner) in owners.iter().enumerate() {
        let mut direct = Stream::single(owner.as_ref().unwrap(), Some(&pins[slot])).await;
        for (i, (file, _)) in files.iter().enumerate() {
            direct
                .read(
                    file,
                    if slot == i + 1 {
                        Code::Ok
                    } else {
                        Code::NotFound
                    },
                )
                .await;
        }
    }

    // The real slot-2 owner returns a valid receipt, then the relay
    // changes only its terminal status. Slot 1 must not be consulted.
    trace.begin(Some(2));
    assert_eq!(
        clients[1].action(&action_keys[1]).await.unwrap_err().code(),
        Code::DataLoss
    );
    trace.expect(&[3, 2], None);

    drop((clients, writer, reader));
    edges.into_iter().for_each(stop);
    lose(owners[2].take().unwrap()).await;
    relays[2].shutdown().await;
    let address = (std::net::Ipv4Addr::LOCALHOST, relay_ports[2]);
    let error = timeout(RPC, TcpStream::connect(address))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ConnectionRefused);
    // The dead intermediate slot cannot provide proof. Only the action
    // whose payload is wholly lost may miss.
    let edge = launch(1);
    let client = Client::new(&edge);
    trace.begin(None);
    assert_eq!(client.action(&action_keys[0]).await.unwrap(), actions[0]);
    trace.expect(&[3, 1], Some(1));
    trace.begin(None);
    miss(&client, &action_keys[1]).await;
    trace.expect(&[3, 1], Some(1));
    trace.begin(None);
    assert_eq!(client.action(&action_keys[2]).await.unwrap(), actions[2]);
    trace.expect(&[3], Some(1));
    drop(client);
    stop(edge);

    for relay in &mut relays {
        relay.shutdown().await;
    }
    authorities
        .into_iter()
        .chain(owners.into_iter().flatten())
        .for_each(stop);
    spools.iter().for_each(|spool| assert_empty(spool));
    let owners = cas_ports
        .into_iter()
        .enumerate()
        .map(|(i, port)| start_owner(i, port))
        .collect::<Vec<_>>();
    let _relays = relay_ports
        .into_iter()
        .enumerate()
        .map(|(i, port)| {
            let socket = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port)).unwrap();
            proofs::relay(socket, owners[i].ready.address, &pins[i], i, &trace)
        })
        .collect::<Vec<_>>();
    let authorities = [0, 1].map(|i| authority(&root, &map, action_ports[i], &action_dirs[i]));
    let edges = [0, 1].map(launch);
    for (i, edge) in edges.iter().enumerate() {
        verify(&fleet, i, &active);
        let client = Client::new(edge);
        let mut stream = Stream::single(edge, None).await;
        for (k, (file, _)) in files.iter().enumerate() {
            if i == 1 {
                trace.begin(None);
            }
            assert_eq!(client.action(&action_keys[k]).await.unwrap(), actions[k]);
            if i == 1 {
                trace.expect(expected[k], Some(1));
            }
            stream.read(file, Code::Ok).await;
        }
    }
    assert_eq!(fs::read(&map).unwrap(), original_map);
    edges
        .into_iter()
        .chain(authorities)
        .chain(owners)
        .for_each(stop);
    spools.iter().for_each(|spool| assert_empty(spool));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_rolling_second_append_retains_distinct_historical_homes() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("bounded repeated large append");
}
